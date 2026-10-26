// Renders a SporeMachine growth.csv (from `chronicle export-csv`) as an
// animated top-down tree: root at top, children spread below, colored by
// generation. Layout comes from d3-hierarchy (a real tree layout, not the
// hand-rolled force simulation in internal/chronicle/video.go); frames are
// drawn with @napi-rs/canvas and assembled into a GIF via ffmpeg.
//
// Usage: node render.js <input.csv> <output.gif> [speedup]
//
// [speedup] compresses the real created_at_utc timeline by that factor (real
// seconds / speedup = gif seconds) — e.g. `10` means "this is the real
// recorded growth, just played back 10x faster", not an arbitrary re-pacing.
// Different input CSVs can have wildly different real durations, so pick a
// speedup per file rather than assuming one value fits all of them.

import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { execFileSync } from "node:child_process";
import { createCanvas } from "@napi-rs/canvas";
import { stratify, tree as d3tree } from "d3-hierarchy";

const [, , inPath, outPath, speedupArg] = process.argv;
if (!inPath || !outPath) {
  console.error("usage: node render.js <input.csv> <output.gif> [speedup]");
  process.exit(1);
}
const SPEEDUP = Number(speedupArg) || 1;

const WIDTH = 1200;
const HEIGHT = 900;
const MARGIN = { top: 90, right: 60, bottom: 60, left: 60 };
const NODE_RADIUS = 13;
const HOLD_LAST_FRAMES = 10; // extra copies of the final frame so it doesn't just flash by
const FRAME_DELAY_CS = 15; // gif delay units, 1/100s (0.15s/frame, ~6.7fps) — this is the sampling rate along the (compressed) real timeline, not tied to node count
const FRAME_DURATION_SEC = FRAME_DELAY_CS / 100;

// Birth animation durations are fixed in *output* seconds, independent of
// SPEEDUP — they're about staying legible on screen, not part of the real
// timeline being compressed. Split into two parts: the node's own flash
// (short and punchy) and the link growing in behind it (slower, reads as a
// mycelium thread extending rather than a line snapping into place).
const PULSE_SECONDS = 0.45;
const LINK_GROW_SECONDS = 1.8; // within the ~10-32 frame range that read well at FRAME_DELAY_CS=15
const PULSE_FRAMES = Math.max(2, Math.round(PULSE_SECONDS / FRAME_DURATION_SEC));
const LINK_GROW_FRAMES = Math.max(3, Math.round(LINK_GROW_SECONDS / FRAME_DURATION_SEC));

// Ongoing ambient animation on already-settled nodes/links, independent of
// birth — a small traveling glow per link (gossip packets), and a slow,
// gentle brightness "breathe" on nodes (never changes radius, so it never
// reads as a birth event).
const PULSE_TRAVEL_SECONDS = 3.2; // how long one glow takes to cross a link, before looping
const PULSE_TRAVEL_FRAMES = Math.max(6, Math.round(PULSE_TRAVEL_SECONDS / FRAME_DURATION_SEC));
const BREATHE_SECONDS = 6; // full breathing cycle
const BREATHE_FRAMES = Math.max(4, Math.round(BREATHE_SECONDS / FRAME_DURATION_SEC));
const BREATHE_AMPLITUDE = 0.35; // fraction of glow blur that breathes in/out
const PULSE_MAX_SCALE = 1.9; // newborn node radius multiplier at the moment it appears

const JITTER_X_FACTOR = 0.18; // fraction of local same-depth sibling gap
const JITTER_Y_FACTOR = 0.32; // fraction of the vertical gap between generations (kept < 0.5 so generations never visually cross)
const JITTER_INHERIT = 0.35; // fraction of the *parent's* horizontal drift a child carries forward — makes a bent branch stay bent through its descendants instead of every node snapping back to the grid independently (only applied to x; y inheritance would risk stacking past the half-gap bound above)
const LANE_SAFETY = 0.42; // clamp on total x drift, as a fraction of this node's own same-depth sibling gap — keeps a node inside its own "lane" so it (and its links) can never cross into a neighbor's lane

const LINK_SEGMENTS = 4; // jagged mid-points per link — a broken thread, not a smooth curve
const LINK_JAG_FACTOR = 0.14; // perpendicular jaggedness as a fraction of link length, further clamped per-link below to the tightest lane it passes through

function parseCSV(text) {
  const lines = text.trim().split("\n");
  const header = lines[0].split(",");
  return lines.slice(1).map((line) => {
    const cols = line.split(",");
    const row = {};
    header.forEach((h, i) => (row[h.trim()] = (cols[i] ?? "").trim()));
    return row;
  });
}

const raw = parseCSV(fs.readFileSync(inPath, "utf8"));
raw.sort((a, b) => a.created_at_utc.localeCompare(b.created_at_utc));

const stratified = stratify()
  .id((d) => d.node_id)
  .parentId((d) => d.parent_id || null);

const root = stratified(raw);
const layout = d3tree().size([WIDTH - MARGIN.left - MARGIN.right, HEIGHT - MARGIN.top - MARGIN.bottom]);
layout(root);

const order = raw.map((r) => r.node_id); // creation order, already sorted above

// Real elapsed seconds since the first node, per node in creation order,
// compressed by SPEEDUP — this is the actual recorded timeline, just played
// back faster, not an artificial even re-pacing.
const t0 = Date.parse(raw[0].created_at_utc);
const compressedSec = raw.map((r) => (Date.parse(r.created_at_utc) - t0) / 1000 / SPEEDUP);
const totalCompressedSec = compressedSec[compressedSec.length - 1] ?? 0;
const rawSteps = Math.max(1, Math.ceil(totalCompressedSec / FRAME_DURATION_SEC));

// Sample that compressed timeline at a fixed output frame rate: at each
// output frame, a node's real timestamp has "arrived" (its raw birth step).
// This is only when its link is allowed to *start* growing — see the
// cascaded nodeTiming pass below, which additionally requires the parent to
// have actually finished arriving first (a fast-spawning child's real
// timestamp can otherwise land before its own parent has visually appeared).
const bornAtStep = new Map();
const revealedCountAtStep = [];
let ptr = 0;
// Epsilon guards against FRAME_DURATION_SEC (0.15) not being exactly
// representable in binary floating point: without it, a node landing right
// on the last step's boundary can fail "<=" by a sliver and never get a
// bornAtStep, leaving it (and its whole subtree) with a NaN timing below.
const EPS = 1e-9;
for (let step = 1; step <= rawSteps; step++) {
  const frameTime = step * FRAME_DURATION_SEC;
  while (ptr < order.length && compressedSec[ptr] <= frameTime + EPS) {
    bornAtStep.set(order[ptr], step);
    ptr++;
  }
  revealedCountAtStep.push(ptr);
}

// Deterministic per-node pseudo-random in [-1, 1] (FNV-1a hash) — stable
// across all frames of the same render, unlike Math.random(), so a node
// doesn't jitter to a new spot every frame.
function hashUnit(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return ((h >>> 0) / 4294967295) * 2 - 1;
}

// Same-depth sibling gaps in the final tree: sizes both the organic jitter
// (shallow rows have room for bigger jitter than packed leaf rows) and the
// per-depth radius shrink below, so only the actually-crowded rows shrink.
const xsByDepth = new Map();
root.each((n) => {
  if (!xsByDepth.has(n.depth)) xsByDepth.set(n.depth, []);
  xsByDepth.get(n.depth).push(n.x);
});
const minGapByDepth = new Map();
for (const [depth, xs] of xsByDepth) {
  xs.sort((a, b) => a - b);
  let gap = Infinity;
  for (let i = 1; i < xs.length; i++) gap = Math.min(gap, xs[i] - xs[i - 1]);
  if (!Number.isFinite(gap)) gap = WIDTH - MARGIN.left - MARGIN.right; // only one node at this depth
  minGapByDepth.set(depth, gap);
}

const maxDepth = root.height || 1;
const depthGapY = (HEIGHT - MARGIN.top - MARGIN.bottom) / maxDepth;

// Organic (x, y) per node, computed root-first (root.each visits parents
// before children) so a child can inherit a fraction of its parent's own
// horizontal drift — see JITTER_INHERIT above. Total dx is clamped to a
// fraction of this node's own lane width (its real gap to the nearest
// same-depth sibling) so a node can never drift far enough to cross into a
// neighboring lane — this is what keeps links from crossing each other
// below, not just a cosmetic cap.
const jitter = new Map();

// Cascaded visibility timing, built in the same parent-first pass: a link
// can only *start* growing once its own source has fully arrived — not just
// whenever the child's raw timestamp says so — otherwise a child born
// (in real time) before its parent finishes appearing draws a thread with
// no visible node at its base. Root has no incoming link, so it's visible
// as soon as it's born.
const nodeTiming = new Map();

root.each((n) => {
  const id = n.data.node_id;
  if (n.depth === 0) {
    jitter.set(id, { jx: n.x, jy: n.y, dx: 0, depth: 0 });
    nodeTiming.set(id, { growStart: bornAtStep.get(id), visibleAt: bornAtStep.get(id) });
    return;
  }
  const gapX = minGapByDepth.get(n.depth);
  const maxDx = gapX * LANE_SAFETY;
  const ownDx = hashUnit(id + ":x") * gapX * JITTER_X_FACTOR;
  const parentDx = jitter.get(n.parent.data.node_id).dx;
  const dx = Math.max(-maxDx, Math.min(maxDx, ownDx + parentDx * JITTER_INHERIT));
  const dy = hashUnit(id + ":y") * depthGapY * JITTER_Y_FACTOR;
  jitter.set(id, { jx: n.x + dx, jy: n.y + dy, dx, depth: n.depth });

  const parentTiming = nodeTiming.get(n.parent.data.node_id);
  const growStart = Math.max(bornAtStep.get(id), parentTiming.visibleAt);
  nodeTiming.set(id, { growStart, visibleAt: growStart + LINK_GROW_FRAMES });
});

// Now that every node's actual visible-at step is known, size the animation
// so the last node to (cascaded-)arrive still gets its full pulse before the
// hold frames start repeating the final frame.
let maxVisibleAt = 0;
for (const t of nodeTiming.values()) maxVisibleAt = Math.max(maxVisibleAt, t.visibleAt);
const totalSteps = maxVisibleAt + PULSE_FRAMES;
for (let s = revealedCountAtStep.length; s < totalSteps; s++) revealedCountAtStep.push(order.length);

// Per-depth radius: a sparse generation (few siblings) keeps the full
// NODE_RADIUS, a packed one (many siblings, small gap) shrinks just enough
// to not overlap its neighbors — instead of zooming out the whole scene
// (which would waste canvas on the sparse early generations too), only the
// crowded rows get visibly smaller, which is also what "the graph looks
// finer as it grows" should mean in practice.
const radiusByDepth = new Map();
for (const [depth, gap] of minGapByDepth) {
  radiusByDepth.set(depth, Math.max(2, Math.min(NODE_RADIUS, (gap / 2) * 0.8)));
}
function radiusForDepth(depth) {
  return radiusByDepth.get(depth) ?? NODE_RADIUS;
}

// Jagged mid-points between parent and child, deterministic per link, drawn
// as straight segments instead of a smooth bezier — reads as a broken
// mycelium thread rather than a plotted curve.
const linkPolylines = new Map();
root.links().forEach(({ source, target }) => {
  const sid = source.data.node_id, tid = target.data.node_id;
  const sj = jitter.get(sid), tj = jitter.get(tid);
  const px = MARGIN.left + sj.jx, py = MARGIN.top + sj.jy;
  const cx = MARGIN.left + tj.jx, cy = MARGIN.top + tj.jy;
  const dx = cx - px, dy = cy - py;
  const len = Math.hypot(dx, dy) || 1;
  const nx = -dy / len, ny = dx / len; // unit perpendicular
  // Clamp jag amplitude to the tighter of the two lanes this link passes
  // through (not just a fraction of its own, possibly long, length) — a
  // link between widely-spaced nodes still can't swing wide enough to cross
  // into a neighboring lane it has no business touching.
  const laneClamp = Math.min(minGapByDepth.get(source.depth), minGapByDepth.get(target.depth)) * LANE_SAFETY;
  const pts = [{ x: px, y: py }];
  for (let i = 1; i < LINK_SEGMENTS; i++) {
    const t = i / LINK_SEGMENTS;
    const off = Math.max(-laneClamp, Math.min(laneClamp, hashUnit(`${sid}:${tid}:${i}`) * len * LINK_JAG_FACTOR));
    pts.push({ x: px + dx * t + nx * off, y: py + dy * t + ny * off });
  }
  pts.push({ x: cx, y: cy });
  linkPolylines.set(`${sid}->${tid}`, pts);
});

function drawGrowingPolyline(ctx, pts, growT) {
  const segCount = pts.length - 1;
  const exact = growT * segCount;
  const fullSegs = Math.floor(exact);
  const frac = exact - fullSegs;
  ctx.beginPath();
  ctx.moveTo(pts[0].x, pts[0].y);
  for (let i = 1; i <= fullSegs; i++) ctx.lineTo(pts[i].x, pts[i].y);
  if (fullSegs < segCount) {
    const a = pts[fullSegs], b = pts[fullSegs + 1];
    ctx.lineTo(a.x + (b.x - a.x) * frac, a.y + (b.y - a.y) * frac);
  }
  ctx.stroke();
}

// Point at fraction t (0-1) along the polyline, using the same
// segment-count-based parameterization as drawGrowingPolyline (not true arc
// length) so a traveling pulse stays consistent with how the line itself
// grows in.
function pointAlongPolyline(pts, t) {
  const segCount = pts.length - 1;
  const exact = Math.max(0, Math.min(1, t)) * segCount;
  const i = Math.min(segCount - 1, Math.floor(exact));
  const frac = exact - i;
  const a = pts[i], b = pts[i + 1];
  return { x: a.x + (b.x - a.x) * frac, y: a.y + (b.y - a.y) * frac };
}

function lerpColor(hexA, hexB, t) {
  const a = parseInt(hexA.slice(1), 16), b = parseInt(hexB.slice(1), 16);
  const ar = (a >> 16) & 0xff, ag = (a >> 8) & 0xff, ab = a & 0xff;
  const br = (b >> 16) & 0xff, bg = (b >> 8) & 0xff, bb = b & 0xff;
  const r = Math.round(ar + (br - ar) * t), g = Math.round(ag + (bg - ag) * t), bl = Math.round(ab + (bb - ab) * t);
  return `rgb(${r}, ${g}, ${bl})`;
}

function hslToHex(h, s, l) {
  s /= 100;
  l /= 100;
  const k = (n) => (n + h / 30) % 12;
  const a = s * Math.min(l, 1 - l);
  const f = (n) => l - a * Math.max(-1, Math.min(k(n) - 3, Math.min(9 - k(n), 1)));
  const toHex = (x) => Math.round(x * 255).toString(16).padStart(2, "0");
  return `#${toHex(f(0))}${toHex(f(8))}${toHex(f(4))}`;
}

// Palette lifted from the project logo (Knowledge/spore_machine_logo.png):
// near-black background, warm amber/gold glowing nodes, brighter towards the
// tips (later generations). Kept at constant high saturation (90%) across
// the whole depth range — the previous palette faded to near-white cream at
// the tips, which reads as washed out rather than glowing.
const BG = "#0b0906";
const LINK_COLOR = "rgba(255, 140, 40, 0.45)";
const GLOW_COLOR = "rgba(255, 125, 25, 0.9)";
const TEXT_MAIN = "#f3e6d0";
const TEXT_DIM = "rgba(243, 230, 208, 0.6)";
const NODE_COLORS = Array.from({ length: maxDepth + 1 }, (_, d) => {
  const t = maxDepth > 0 ? d / maxDepth : 0;
  return hslToHex(24 + t * 24, 90, 34 + t * 24); // deep saturated amber -> vivid saturated gold
});
const color = (depth) => NODE_COLORS[Math.min(depth, NODE_COLORS.length - 1)];

function drawFrame(ctx, revealedIds, frameStep, revealedCount) {
  ctx.fillStyle = BG;
  ctx.fillRect(0, 0, WIDTH, HEIGHT);

  ctx.font = "600 26px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_MAIN;
  ctx.fillText("SporeMachine — network growth", MARGIN.left, 50);

  const revealed = (id) => revealedIds.has(id);

  // Counts nodes actually drawn this frame, not just "logically" revealed —
  // a node whose incoming link is still growing in isn't drawn yet (below),
  // so the counter would otherwise read ahead of what's visibly on screen.
  let visibleCount = 0;
  for (const id of revealedIds) {
    if (frameStep >= nodeTiming.get(id).visibleAt) visibleCount++;
  }

  ctx.font = "400 16px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_DIM;
  ctx.fillText(`nodes: ${visibleCount} / ${order.length}`, WIDTH - MARGIN.right - 130, 50);

  // Links first, under the nodes — thin warm glowing mycelium threads. A
  // link only starts growing once its *source* has actually arrived
  // (nodeTiming.growStart, cascaded from the parent — see above), not the
  // instant the target's raw timestamp says so, so a thread never appears
  // to sprout from a node that isn't there yet.
  root.links().forEach(({ source, target }) => {
    const sid = source.data.node_id, tid = target.data.node_id;
    if (!revealed(sid) || !revealed(tid)) return;
    const pts = linkPolylines.get(`${sid}->${tid}`);

    const age = frameStep - nodeTiming.get(tid).growStart;
    if (age < 0) return; // source hasn't arrived yet — nothing to grow from
    const growT = age < LINK_GROW_FRAMES ? Math.min(1, (age + 1) / LINK_GROW_FRAMES) : 1;

    // Two-pass stroke — a soft wide halo, then a bright thin core — is the
    // lightning-photo trick for a glowing thread instead of a flat scribbled
    // line, without switching the path itself away from the mycelium jag.
    ctx.save();
    ctx.shadowColor = "rgba(255, 140, 40, 0.55)";
    ctx.shadowBlur = 10;
    ctx.strokeStyle = "rgba(255, 150, 60, 0.25)";
    ctx.lineWidth = 5;
    drawGrowingPolyline(ctx, pts, growT);
    ctx.shadowBlur = 3;
    ctx.strokeStyle = "rgba(255, 214, 150, 0.85)";
    ctx.lineWidth = 1.2;
    drawGrowingPolyline(ctx, pts, growT);
    ctx.restore();

    // A small traveling glow along fully-grown links — a "gossip packet"
    // crawling the thread — staggered per-link (hashed phase offset) so the
    // whole network doesn't pulse in obvious lockstep.
    if (growT >= 1) {
      const offset = Math.round(((hashUnit(`${sid}:${tid}:phase`) + 1) / 2) * PULSE_TRAVEL_FRAMES);
      const phase = ((frameStep + offset) % PULSE_TRAVEL_FRAMES) / PULSE_TRAVEL_FRAMES;
      const p = pointAlongPolyline(pts, phase);
      ctx.save();
      ctx.shadowColor = "rgba(255, 235, 190, 0.95)";
      ctx.shadowBlur = 8;
      ctx.beginPath();
      ctx.arc(p.x, p.y, 2.2, 0, Math.PI * 2);
      ctx.fillStyle = "#fff6de";
      ctx.fill();
      ctx.restore();
    }
  });

  // Nodes on top — warm glowing spores, brighter towards later generations.
  // A freshly-born node pulses: bigger and whiter at birth, easing down to
  // its normal generation size/color over PULSE_FRAMES.
  root.each((n) => {
    const id = n.data.node_id;
    if (!revealed(id)) return;

    // A non-root node only starts its own pulse once nodeTiming says it's
    // visible (its incoming link, cascaded from the parent, has fully grown
    // in) — kept in lockstep with the link loop above via the same map.
    const timing = nodeTiming.get(id);
    if (frameStep < timing.visibleAt) return;
    const age = frameStep - timing.visibleAt;

    const j = jitter.get(id);
    const x = MARGIN.left + j.jx, y = MARGIN.top + j.jy;

    const newborn = age < PULSE_FRAMES;
    const settle = newborn ? age / PULSE_FRAMES : 1; // 0 at birth -> 1 once settled
    const baseRadius = radiusForDepth(n.depth);
    // Pulse peaks at the *same* absolute size for every depth (based on the
    // unshrunk NODE_RADIUS, not this node's own crowded-lane baseRadius) —
    // otherwise a deep, already-tiny node's birth flash shrinks along with
    // it and becomes nearly invisible. It still eases down to its own
    // depth-appropriate resting size by the time settle reaches 1.
    const peakRadius = NODE_RADIUS * PULSE_MAX_SCALE;
    const r = newborn ? peakRadius * (1 - settle) + baseRadius * settle : baseRadius;
    const fill = newborn ? lerpColor(color(n.depth), "#ffffff", 0.6 * (1 - settle)) : color(n.depth);

    // Slow ambient "breathing" glow on settled nodes, staggered per node —
    // keeps the network feeling alive after growth stalls. Only the glow
    // blur breathes, never the radius, so it's never confused with a birth.
    const breathePhase = ((frameStep + Math.round(((hashUnit(id + ":breathe") + 1) / 2) * BREATHE_FRAMES)) % BREATHE_FRAMES) / BREATHE_FRAMES;
    const breathe = newborn ? 1 : 1 + BREATHE_AMPLITUDE * Math.sin(breathePhase * Math.PI * 2);

    ctx.save();
    ctx.shadowColor = newborn ? "rgba(255, 245, 220, 0.9)" : GLOW_COLOR;
    ctx.shadowBlur = newborn ? 16 + 20 * (1 - settle) : 16 * breathe;
    ctx.beginPath();
    ctx.arc(x, y, r, 0, Math.PI * 2);
    ctx.fillStyle = fill;
    ctx.fill();
    ctx.restore();

    ctx.beginPath();
    ctx.arc(x, y, r * 0.45, 0, Math.PI * 2);
    ctx.fillStyle = "rgba(255, 245, 220, 0.9)";
    ctx.fill();
  });
}

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "growth-viz-"));
const frameFiles = [];

for (let step = 1; step <= totalSteps; step++) {
  const revealedCount = revealedCountAtStep[step - 1];
  const canvas = createCanvas(WIDTH, HEIGHT);
  const ctx = canvas.getContext("2d");
  const revealedIds = new Set(order.slice(0, revealedCount));
  drawFrame(ctx, revealedIds, step, revealedCount);
  const framePath = path.join(tmpDir, `frame-${String(step).padStart(4, "0")}.png`);
  fs.writeFileSync(framePath, canvas.toBuffer("image/png"));
  frameFiles.push(framePath);
  const holdCount = step === totalSteps ? HOLD_LAST_FRAMES : 1;
  for (let h = 1; h < holdCount; h++) {
    const holdPath = path.join(tmpDir, `frame-${String(step).padStart(4, "0")}-hold${h}.png`);
    fs.copyFileSync(framePath, holdPath);
    frameFiles.push(holdPath);
  }
}

// ffmpeg wants a plain sequential glob; write a concat list instead so the
// hold-frame duplicates (different filenames) are picked up in order.
const listPath = path.join(tmpDir, "frames.txt");
const listContent = frameFiles.map((f) => `file '${f}'\nduration ${FRAME_DURATION_SEC}`).join("\n") + `\nfile '${frameFiles[frameFiles.length - 1]}'\n`;
fs.writeFileSync(listPath, listContent);

execFileSync("ffmpeg", [
  "-y",
  "-f", "concat", "-safe", "0",
  "-i", listPath,
  "-vsync", "vfr",
  "-vf", "split[s0][s1];[s0]palettegen[p];[s1][p]paletteuse",
  outPath,
], { stdio: "inherit" });

fs.rmSync(tmpDir, { recursive: true, force: true });
const realTotalSec = (compressedSec[compressedSec.length - 1] ?? 0) * SPEEDUP;
console.log(
  `wrote ${outPath} (${order.length} nodes, ${root.height} generations, ${totalSteps} frames, ` +
    `real timeline ${realTotalSec.toFixed(1)}s, speedup ${SPEEDUP}x, gif ${(totalSteps * FRAME_DURATION_SEC).toFixed(1)}s)`
);
