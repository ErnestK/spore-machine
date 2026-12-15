// jelly.js: renders a SporeMachine run from its sporeprint.csv as a "jelly"
// graph in the spirit of World of Goo. Nodes are soft bodies on springs. Each
// event (born / link_up / link_down / died) kicks the graph, and the graph then
// wobbles back to rest. Run time is compressed linearly into the video length.
//
// Usage: node jelly.js <sporeprint.csv> <outDir> [--video-seconds 60] [--seed 7] [--gif]
//   --video-seconds N  video length for the run span (compression = span / N), default 60
//   --seed N           layout seed; same seed + same file = same picture, default 7
//   --gif              also write jelly.gif (800 px, 20 fps) next to jelly.mp4, default off
// Writes <outDir>/jelly.mp4 (1280x720, 60 fps). Details: README.md.
// Planned, not drawn: machine classes and pressure (see README.md).

import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { execFileSync } from "node:child_process";
import { createCanvas } from "@napi-rs/canvas";

const USAGE = "usage: node jelly.js <sporeprint.csv> <outDir> [--video-seconds 60] [--seed 7] [--gif]";

function fail(msg, code = 1) {
  console.error(`jelly: ${msg}`);
  process.exit(code);
}
const warn = (msg) => console.error(`jelly: warning: ${msg}`);

function parseArgs(argv) {
  const pos = [];
  const opt = { videoSeconds: 60, seed: 7, gif: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--gif") opt.gif = true;
    else if (a === "--video-seconds" || a === "--seed") {
      const v = Number(argv[++i]);
      if (!Number.isFinite(v)) fail(`${a} needs a number\n${USAGE}`, 2);
      if (a === "--seed") opt.seed = v;
      else if (v <= 0) fail(`--video-seconds must be > 0\n${USAGE}`, 2);
      else opt.videoSeconds = v;
    } else if (a.startsWith("--")) fail(`unknown flag ${a}\n${USAGE}`, 2);
    else pos.push(a);
  }
  if (pos.length !== 2) fail(USAGE, 2);
  return { input: pos[0], outDir: pos[1], ...opt };
}

const ARGS = parseArgs(process.argv.slice(2));
const OUT_DIR = ARGS.outDir;
const SEED = ARGS.seed;

const W = 1280;
const H = 720;
const FPS = 60;
const SUBSTEPS = 4;
const DT = 1 / (FPS * SUBSTEPS);
const CENTER = { x: W / 2, y: H / 2 + 20 };
const TAIL = 3; // video seconds after the last event, so the last kick settles

// ---------------------------------------------------------------- input

// Minimal RFC 4180 reader (Go's encoding/csv quotes a field only when needed).
function parseCSV(text) {
  const rows = [];
  let row = [], field = "", q = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) {
      if (ch === '"') {
        if (text[i + 1] === '"') { field += '"'; i++; } else q = false;
      } else field += ch;
    } else if (ch === '"') q = true;
    else if (ch === ",") { row.push(field); field = ""; }
    else if (ch === "\n" || ch === "\r") {
      if (ch === "\r" && text[i + 1] === "\n") i++;
      row.push(field); field = "";
      if (row.length > 1 || row[0] !== "") rows.push(row);
      row = [];
    } else field += ch;
  }
  row.push(field);
  if (row.length > 1 || row[0] !== "") rows.push(row);
  return rows;
}

const KNOWN_EVENTS = new Set(["born", "link_up", "link_down", "died"]);

function readSporeprint(file) {
  let text;
  try { text = fs.readFileSync(file, "utf8"); } catch (e) { fail(`cannot read ${file}: ${e.message}`); }
  const rows = parseCSV(text);
  if (!rows.length) fail(`${file} is empty, nothing to render`);
  const header = rows[0].map((h) => h.trim());
  const col = {};
  for (const name of ["time_utc", "event", "node_id", "peer_id", "detail"]) {
    col[name] = header.indexOf(name);
    if (col[name] < 0) fail(`${file}: header has no "${name}" column (got: ${header.join(",")})`);
  }
  const events = [];
  rows.slice(1).forEach((r, i) => {
    const line = i + 2;
    const get = (name) => (r[col[name]] ?? "").trim();
    const ms = Date.parse(get("time_utc"));
    const type = get("event");
    if (!Number.isFinite(ms)) return warn(`line ${line}: bad time_utc "${get("time_utc")}", skipped`);
    if (!KNOWN_EVENTS.has(type)) return warn(`line ${line}: unknown event "${type}", skipped`);
    if (!get("node_id")) return warn(`line ${line}: empty node_id, skipped`);
    events.push({ ms, type, node: get("node_id"), peer: get("peer_id"), line });
  });
  if (!events.some((e) => e.type === "born")) fail(`${file} has no "born" event, nothing to render`);
  // by time; at equal time born goes first (a child's born and its birth
  // link_up usually share one second). Array.sort is stable: file order otherwise.
  const rank = (e) => (e.type === "born" ? 0 : 1);
  events.sort((a, b) => a.ms - b.ms || rank(a) - rank(b));
  return events;
}

const EVENTS = readSporeprint(ARGS.input);
const T0 = EVENTS[0].ms;
const SPAN = (EVENTS[EVENTS.length - 1].ms - T0) / 1000; // run seconds
const COMPRESSION = SPAN > 0 ? SPAN / ARGS.videoSeconds : 1; // run seconds per video second
for (const e of EVENTS) e.t = (e.ms - T0) / 1000 / COMPRESSION;
const DURATION = (SPAN > 0 ? ARGS.videoSeconds : 0) + TAIL;

// Largest number of nodes alive at once (a rough count: born adds, died removes).
function maxAliveCount(events) {
  const live = new Set();
  let max = 0;
  for (const e of events) {
    if (e.type === "born") live.add(e.node);
    else if (e.type === "died") live.delete(e.node);
    max = Math.max(max, live.size);
  }
  return max;
}

// One node size for everyone, picked so the largest crowd fits the frame:
// each node gets ~1/N of the free area inside the soft walls and its radius is
// 0.18 of that cell's side, capped at 41 px (the size the spacing constants
// below were tuned for) and floored at 8 px.
const FREE_W = W - 140, FREE_H = H - 200;
const MAX_ALIVE = maxAliveCount(EVENTS);
const NODE_R = Math.max(8, Math.min(41, Math.round(0.18 * Math.sqrt((FREE_W * FREE_H) / MAX_ALIVE))));
// Spacing distances were tuned for 41 px nodes; they shrink with the node so
// a crowd keeps the same proportions.
const SCALE = NODE_R / 41;

// Physics constants (forces in px-mass units, mass = r^2 / 400).
const LINK_K = 140;
const LINK_DAMP = 6;
const LINK_SLACK = 120 * SCALE; // rest length = ra + rb + this
const COLLIDE_K = 300;
const COLLIDE_GAP = 30 * SCALE;
const REPEL = 8e6 * SCALE * SCALE; // long-range 1/d^2 push so the graph spreads out
const DRAG = 2.0;
const CENTER_PULL = 30; // acceleration per px of centroid offset
const MAX_SPEED = 1500;
const WALL = { left: 70, right: 70, top: 110, bottom: 90 }; // px margin kept free around the scene
const WALL_K = 400;

// Per-node size oscillator (the "jelly" radius): underdamped spring toward 1.
const SIZE_K = 260;
const SIZE_DAMP = 9;

function mulberry32(seed) {
  let a = seed | 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const rand = mulberry32(SEED);
const rr = (a, b) => a + (b - a) * rand();

function hslToHex(h, s, l) {
  s /= 100;
  l /= 100;
  const k = (n) => (n + h / 30) % 12;
  const a = s * Math.min(l, 1 - l);
  const f = (n) => l - a * Math.max(-1, Math.min(k(n) - 3, Math.min(9 - k(n), 1)));
  const toHex = (x) => Math.round(x * 255).toString(16).padStart(2, "0");
  return `#${toHex(f(0))}${toHex(f(8))}${toHex(f(4))}`;
}
function mix(hexA, hexB, t) {
  const a = parseInt(hexA.slice(1), 16), b = parseInt(hexB.slice(1), 16);
  const c = (sh) => Math.round(((a >> sh) & 255) + (((b >> sh) & 255) - ((a >> sh) & 255)) * t);
  return `rgb(${c(16)}, ${c(8)}, ${c(0)})`;
}

const BG = "#0b0906";
const TEXT_MAIN = "#f3e6d0";
const TEXT_DIM = "rgba(243, 230, 208, 0.6)";
const NODE_COLOR = hslToHex(30, 88, 50); // one colour for every node, so colour stays free to show node state later

// ---------------------------------------------------------------- state

const bodies = []; // every node body ever created, incl. popped ones
const nodes = new Map(); // node_id -> its latest body (a resurrected node gets a new body)
const links = [];
const snaps = []; // strand pieces that are retracting
const particles = [];
const rings = [];
let shakeAmp = 0;
let shakePhase = 0;
let caption = { text: "", at: -99 };
let pendingCut = null; // { at, list: [body] } for the "lost all links" caption

const alive = () => bodies.filter((n) => n.alive); // on screen, incl. the swell before the pop
const isLive = (n) => n && n.alive && n.dyingAt === null; // alive in the run's terms
const live = (id) => { const n = nodes.get(id); return isLive(n) ? n : null; };
const radiusNow = (n) => n.r * Math.max(0, Math.min(n.s, 1.6));
const short = (id) => id.slice(0, 4);
const linkCount = (n) => links.filter((l) => l.alive && (l.a === n || l.b === n)).length;

function centroid() {
  const list = alive();
  if (!list.length) return { ...CENTER };
  let sx = 0, sy = 0, sm = 0;
  for (const n of list) { sx += n.x * n.m; sy += n.y * n.m; sm += n.m; }
  return { x: sx / sm, y: sy / sm };
}

// Whole-graph shake: one coherent push (everything moves together, the
// centroid spring pulls it back and it rocks) plus a small push per node and a
// wobble kick to each node's size oscillator, plus a camera tremor.
function shake(common, individual, wobble, camera) {
  const ang = rr(0, Math.PI * 2);
  const cx = Math.cos(ang) * common, cy = Math.sin(ang) * common;
  for (const n of alive()) {
    const k = 1 / Math.sqrt(n.m); // impulse, not velocity: heavy nodes move less
    n.vx += cx + rr(-individual, individual) * k;
    n.vy += cy + rr(-individual, individual) * k;
    n.sv += rr(-wobble, wobble) / Math.sqrt(n.r / 25);
  }
  shakeAmp = Math.max(shakeAmp, camera);
}

// A node whose last strand just went away is alive but alone: say so a
// moment later (it drifts off on its own, pushed by the others).
function noteCut(candidates, t) {
  const cut = candidates.filter((n) => isLive(n) && linkCount(n) === 0);
  if (!cut.length) return;
  const list = pendingCut ? [...new Set([...pendingCut.list, ...cut])] : cut;
  pendingCut = { at: t + 1.0, list };
}

// born: from a live parent the child emerges from inside it (no strand yet,
// the birth link_up draws it); otherwise (first node, resurrection, parent
// already popped) it appears near the centroid with a seeded offset.
function born(e, t) {
  if (live(e.node)) return warn(`line ${e.line}: born ${e.node}, but it is already alive, skipped`);
  const parent = e.peer ? live(e.peer) : null;
  const c = centroid();
  let ang = rr(0, Math.PI * 2);
  let x, y, vx = 0, vy = 0;
  if (parent) {
    const away = Math.atan2(parent.y - c.y, parent.x - c.x);
    if (Math.hypot(parent.x - c.x, parent.y - c.y) > 20) ang = away + rr(-0.9, 0.9);
    x = parent.x + Math.cos(ang) * radiusNow(parent) * 0.4;
    y = parent.y + Math.sin(ang) * radiusNow(parent) * 0.4;
    vx = parent.vx + Math.cos(ang) * 260;
    vy = parent.vy + Math.sin(ang) * 260;
  } else {
    const d = (alive().length ? rr(1.5, 3) : rr(0, 0.5)) * NODE_R;
    x = c.x + Math.cos(ang) * d;
    y = c.y + Math.sin(ang) * d;
  }
  const n = {
    id: e.node, r: NODE_R, m: (NODE_R * NODE_R) / 400, x, y, vx, vy,
    s: 0, sv: 0, sTarget: 1, alive: true, dyingAt: null, born: t, squash: 0, sang: 0,
  };
  bodies.push(n);
  nodes.set(n.id, n);
  shake(80, 30, 5, 6);
  caption = { text: `+ node ${short(n.id)}`, at: t };
}

function findLink(a, b) {
  return links.find((l) => l.alive && ((l.a === a && l.b === b) || (l.a === b && l.b === a)));
}

function linkUp(e, t) {
  const a = live(e.node), b = e.peer ? live(e.peer) : null;
  if (!a || !b) {
    const missing = [!a && e.node, !b && (e.peer || "(empty peer_id)")].filter(Boolean).join(", ");
    return warn(`line ${e.line}: link_up ${e.node} – ${e.peer}: not alive on screen: ${missing}, skipped`);
  }
  if (a === b || findLink(a, b)) return warn(`line ${e.line}: link_up ${e.node} – ${e.peer}: already linked, skipped`);
  links.push({ a, b, L: a.r + b.r + LINK_SLACK, alive: true, phase: rr(0, Math.PI * 2), agit: 0, born: t, k: 0 });
  shake(50, 20, 3, 4);
  caption = { text: `+ link ${short(a.id)} – ${short(b.id)}`, at: t };
}

// link_down: the strand splits in the middle and each half retracts into its node.
function linkDown(e, t) {
  const a = nodes.get(e.node), b = nodes.get(e.peer);
  const l = a && b ? findLink(a, b) : null;
  if (!l) return; // no such strand on screen: nothing to do
  l.alive = false;
  const mx = (l.a.x + l.b.x) / 2, my = (l.a.y + l.b.y) / 2;
  for (const nb of [l.a, l.b]) snaps.push({ nb, x2: mx, y2: my, born: t, w: l.w ?? 8 });
  caption = { text: `- link ${short(l.a.id)} – ${short(l.b.id)}`, at: t };
  noteCut([l.a, l.b], t);
}

function died(e, t) {
  const n = live(e.node);
  if (!n) return warn(`line ${e.line}: died ${e.node}, but it is not alive on screen, skipped`);
  n.dyingAt = t + 0.16; // brief swell, then pop
  n.sTarget = 1.35;
  caption = { text: `× node ${short(n.id)} died`, at: t };
}

function pop(n, t) {
  n.alive = false;
  const color = NODE_COLOR;
  for (let i = 0; i < 30; i++) {
    const a = rr(0, Math.PI * 2), sp = rr(120, 460);
    particles.push({ x: n.x, y: n.y, vx: Math.cos(a) * sp + n.vx * 0.3, vy: Math.sin(a) * sp + n.vy * 0.3, r: rr(3, 9), born: t, life: rr(0.6, 1.1), color });
  }
  rings.push({ x: n.x, y: n.y, born: t, r0: radiusNow(n) });
  const neighbours = [];
  // every strand of the dead node retracts, even if no link_down ever came
  for (const l of links) {
    if (!l.alive || (l.a !== n && l.b !== n)) continue;
    l.alive = false;
    const nb = l.a === n ? l.b : l.a;
    neighbours.push(nb);
    snaps.push({ nb, x2: n.x, y2: n.y, born: t, w: l.w ?? 8 });
    // neighbors recoil away from the dead node
    const dx = nb.x - n.x, dy = nb.y - n.y, d = Math.hypot(dx, dy) || 1;
    nb.vx += (dx / d) * 260 / Math.sqrt(nb.m);
    nb.vy += (dy / d) * 260 / Math.sqrt(nb.m);
    nb.sv += 6;
  }
  shake(220, 110, 9, 14);
  noteCut(neighbours, t);
}

// ---------------------------------------------------------------- physics

function step(t) {
  const list = alive();
  for (const n of list) { n.fx = 0; n.fy = 0; }

  for (const l of links) {
    if (!l.alive) continue;
    const a = l.a, b = l.b;
    let dx = b.x - a.x, dy = b.y - a.y;
    let d = Math.hypot(dx, dy);
    if (d < 1e-3) { dx = rr(-1, 1); dy = rr(-1, 1); d = Math.hypot(dx, dy); }
    const ux = dx / d, uy = dy / d;
    const rel = (b.vx - a.vx) * ux + (b.vy - a.vy) * uy;
    const kk = l.k ?? 1; // a freshly added link pulls in gradually
    const f = kk * (LINK_K * (d - l.L) + LINK_DAMP * rel);
    a.fx += f * ux; a.fy += f * uy;
    b.fx -= f * ux; b.fy -= f * uy;
  }

  for (let i = 0; i < list.length; i++) {
    for (let j = i + 1; j < list.length; j++) {
      const a = list[i], b = list[j];
      let dx = b.x - a.x, dy = b.y - a.y;
      let d = Math.hypot(dx, dy);
      if (d < 1e-3) { dx = rr(-1, 1); dy = rr(-1, 1); d = Math.hypot(dx, dy); }
      const ux = dx / d, uy = dy / d;
      let f = REPEL / (d * d);
      const minD = radiusNow(a) + radiusNow(b) + COLLIDE_GAP;
      if (d < minD) f += COLLIDE_K * (minD - d);
      a.fx -= f * ux; a.fy -= f * uy;
      b.fx += f * ux; b.fy += f * uy;
    }
  }

  const c = centroid();
  const pullx = -CENTER_PULL * (c.x - CENTER.x), pully = -CENTER_PULL * (c.y - CENTER.y);
  for (const n of list) {
    // soft walls: a cut-off node may drift away but must stay on screen
    const R = radiusNow(n);
    const wallx = Math.max(0, WALL.left + R - n.x) - Math.max(0, n.x - (W - WALL.right - R));
    const wally = Math.max(0, WALL.top + R - n.y) - Math.max(0, n.y - (H - WALL.bottom - R));
    n.vx += ((n.fx) / n.m + pullx + WALL_K * wallx / n.m - DRAG * n.vx) * DT;
    n.vy += ((n.fy) / n.m + pully + WALL_K * wally / n.m - DRAG * n.vy) * DT;
    const sp = Math.hypot(n.vx, n.vy);
    if (sp > MAX_SPEED) { n.vx *= MAX_SPEED / sp; n.vy *= MAX_SPEED / sp; }
    n.x += n.vx * DT;
    n.y += n.vy * DT;
    n.sv += (-SIZE_K * (n.s - n.sTarget) - SIZE_DAMP * n.sv) * DT;
    n.s += n.sv * DT;
  }
}

function updateVisuals(dt) {
  for (const n of alive()) {
    // smoothed squash/stretch along the direction of motion, volume-ish preserving
    const sp = Math.hypot(n.vx, n.vy);
    const target = Math.min(0.32, sp / 1100);
    n.squash += (target - n.squash) * (1 - Math.exp(-dt * 18));
    if (sp > 20) n.sang = Math.atan2(n.vy, n.vx);
  }
  shakeAmp *= Math.exp(-dt * 3.2);
  shakePhase += dt * 55;
}

// ---------------------------------------------------------------- drawing

// A strand is a living thread, not a pencil line: ends flare into the nodes
// and the middle is thin (thinner still when stretched), the centerline
// sways with a travelling ripple whose amplitude follows how agitated the
// link is. Nothing travels along it: we do not measure packets, so we do
// not draw them.
function drawStrand(ctx, p0, p1, L, w, color, o = {}) {
  const d = Math.hypot(p1.x - p0.x, p1.y - p0.y) || 1;
  const sag = Math.min(60, Math.max(0, L - d) * 0.5);
  const cx = (p0.x + p1.x) / 2, cy = (p0.y + p1.y) / 2 + sag;
  const stretch = Math.max(0.35, Math.min(1, L / d)) ** 1.5;
  const t = o.t ?? 0, phase = o.phase ?? 0, amp = o.amp ?? 0;
  const N = 24;
  const pts = [];
  for (let i = 0; i <= N; i++) {
    const u = i / N, v = 1 - u;
    const x = v * v * p0.x + 2 * u * v * cx + u * u * p1.x;
    const y = v * v * p0.y + 2 * u * v * cy + u * u * p1.y;
    const tx = 2 * v * (cx - p0.x) + 2 * u * (p1.x - cx);
    const ty = 2 * v * (cy - p0.y) + 2 * u * (p1.y - cy);
    const tl = Math.hypot(tx, ty) || 1;
    const env = Math.sin(Math.PI * u); // sway is zero at both nodes
    const off = amp * env * (0.6 * Math.sin(t * 5 + phase) + 0.4 * Math.sin(2 * Math.PI * (u * 1.3 - t * 0.7) + phase * 2));
    pts.push({ x: x - (ty / tl) * off, y: y + (tx / tl) * off, u });
  }
  const left = [], right = [];
  for (let i = 0; i <= N; i++) {
    const a = pts[Math.max(0, i - 1)], b = pts[Math.min(N, i + 1)];
    const tl = Math.hypot(b.x - a.x, b.y - a.y) || 1;
    const nx = -(b.y - a.y) / tl, ny = (b.x - a.x) / tl;
    const u = pts[i].u;
    const flare = (1 - Math.sin(Math.PI * u)) ** 3; // 1 at the nodes, 0 midway
    const hw = (w / 2) * (0.45 * stretch + 1.3 * flare);
    left.push({ x: pts[i].x + nx * hw, y: pts[i].y + ny * hw });
    right.push({ x: pts[i].x - nx * hw, y: pts[i].y - ny * hw });
  }
  ctx.beginPath();
  ctx.moveTo(left[0].x, left[0].y);
  for (const p of left) ctx.lineTo(p.x, p.y);
  for (let i = right.length - 1; i >= 0; i--) ctx.lineTo(right[i].x, right[i].y);
  ctx.closePath();
  ctx.fillStyle = color;
  ctx.fill();
}

// Run clock mm:ss since the first event; stops at the last event (the tail
// is only the picture settling). Minutes keep counting past 59.
function runClock(t) {
  const sec = Math.floor(Math.min(SPAN, t * COMPRESSION));
  return `${String(Math.floor(sec / 60)).padStart(2, "0")}:${String(sec % 60).padStart(2, "0")}`;
}

function drawFrame(ctx, t) {
  ctx.fillStyle = BG;
  ctx.fillRect(0, 0, W, H);

  ctx.font = "600 26px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_MAIN;
  ctx.fillText(runClock(t), 50, 52);
  ctx.font = "400 16px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_DIM;
  const aliveCount = bodies.filter(isLive).length;
  ctx.fillText(`nodes alive: ${aliveCount}`, W - 190, 52);

  const age = t - caption.at;
  if (caption.text && age < 2.2) {
    ctx.font = "500 22px Helvetica, Arial, sans-serif";
    ctx.globalAlpha = Math.max(0, Math.min(1, (2.2 - age) / 0.6));
    ctx.fillStyle = TEXT_MAIN;
    const tw = ctx.measureText(caption.text).width;
    ctx.fillText(caption.text, (W - tw) / 2, H - 44);
    ctx.globalAlpha = 1;
  }

  ctx.save();
  ctx.translate(Math.sin(shakePhase) * shakeAmp, Math.cos(shakePhase * 1.3) * shakeAmp);

  // strands under everything
  for (const l of links) {
    if (!l.alive) continue;
    const w = Math.max(4.5, Math.min(l.a.r, l.b.r) * 0.32) * Math.min(1, l.b.s);
    l.w = w;
    // agitation: how hard the two ends are moving right now, smoothed
    const motion = Math.min(1, (Math.hypot(l.a.vx, l.a.vy) + Math.hypot(l.b.vx, l.b.vy)) / 700);
    l.agit += (motion - l.agit) * 0.08;
    const col = mix(NODE_COLOR, "#000000", 0.3);
    const k = l.k ?? 1;
    const tip = k < 1 ? { x: l.a.x + (l.b.x - l.a.x) * k, y: l.a.y + (l.b.y - l.a.y) * k } : l.b;
    drawStrand(ctx, l.a, tip, l.L * k, w * (0.4 + 0.6 * k), col, { t, phase: l.phase, amp: 2.5 + 16 * l.agit });
  }
  for (const s of snaps) {
    const k = (t - s.born) / 0.3;
    if (k >= 1) continue;
    const tipx = s.nb.x + (s.x2 - s.nb.x) * (1 - k), tipy = s.nb.y + (s.y2 - s.nb.y) * (1 - k);
    drawStrand(ctx, s.nb, { x: tipx, y: tipy }, 1e9, s.w * (1 - k), mix(NODE_COLOR, "#000000", 0.3), { t, phase: 0, amp: 10 * (1 - k) });
  }

  for (const r of rings) {
    const k = (t - r.born) / 0.5;
    if (k >= 1) continue;
    ctx.beginPath();
    ctx.arc(r.x, r.y, r.r0 + k * 90, 0, Math.PI * 2);
    ctx.strokeStyle = `rgba(255, 214, 150, ${0.6 * (1 - k)})`;
    ctx.lineWidth = 4 * (1 - k) + 1;
    ctx.stroke();
  }

  for (const n of alive()) {
    const R = radiusNow(n);
    if (R < 0.5) continue;
    const flash = n.dyingAt ? Math.min(1, 1 - (n.dyingAt - t) / 0.16) : 0;
    const fill = mix(NODE_COLOR, "#ffffff", Math.max(0, Math.min(1, flash * 0.8)));
    const edge = mix(NODE_COLOR, "#000000", 0.4);
    ctx.save();
    ctx.translate(n.x, n.y);
    ctx.rotate(n.sang);
    ctx.beginPath();
    ctx.ellipse(0, 0, R * (1 + n.squash), R * (1 - 0.7 * n.squash), 0, 0, Math.PI * 2);
    ctx.fillStyle = fill;
    ctx.fill();
    ctx.lineWidth = Math.max(2, R * 0.08);
    ctx.strokeStyle = edge;
    ctx.stroke();
    ctx.restore();
    // glossy highlight, kept unrotated so the "light" stays top-left
    ctx.beginPath();
    ctx.ellipse(n.x - R * 0.32, n.y - R * 0.36, R * 0.3, R * 0.2, -0.6, 0, Math.PI * 2);
    ctx.fillStyle = "rgba(255, 245, 220, 0.38)";
    ctx.fill();
  }

  for (const p of particles) {
    const k = (t - p.born) / p.life;
    if (k >= 1) continue;
    ctx.beginPath();
    ctx.arc(p.x, p.y, p.r * (1 - k * 0.6), 0, Math.PI * 2);
    ctx.globalAlpha = 1 - k;
    ctx.fillStyle = p.color;
    ctx.fill();
    ctx.globalAlpha = 1;
  }
  ctx.restore();
}

// ---------------------------------------------------------------- main loop

console.log(`${EVENTS.length} events over ${SPAN.toFixed(0)} s of run, ${COMPRESSION.toFixed(2)} run s per video s, ` +
  `max ${MAX_ALIVE} nodes alive at once, node radius ${NODE_R} px`);
fs.mkdirSync(OUT_DIR, { recursive: true });
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "jelly-"));
const totalFrames = Math.round(DURATION * FPS);
const canvas = createCanvas(W, H);
const ctx = canvas.getContext("2d");
const HANDLERS = { born, link_up: linkUp, link_down: linkDown, died };
let ev = 0;

try {
  for (let f = 0; f < totalFrames; f++) {
    const t = f / FPS;
    while (ev < EVENTS.length && EVENTS[ev].t <= t) {
      const e = EVENTS[ev++];
      HANDLERS[e.type](e, t);
    }
    if (pendingCut && t >= pendingCut.at) {
      const cut = pendingCut.list.filter((n) => isLive(n) && linkCount(n) === 0);
      if (cut.length) caption = { text: `node ${cut.map((n) => short(n.id)).join(", ")} lost all links`, at: t };
      pendingCut = null;
    }
    for (const l of links) if (l.born !== undefined) l.k = Math.min(1, (t - l.born) / 0.8);
    for (let s = 0; s < SUBSTEPS; s++) step(t);
    for (const n of bodies) {
      if (n.alive && n.dyingAt !== null && t >= n.dyingAt) pop(n, t);
    }
    for (const p of particles) {
      p.vx -= p.vx * 3.5 / FPS; p.vy -= p.vy * 3.5 / FPS;
      p.x += p.vx / FPS; p.y += p.vy / FPS;
    }
    updateVisuals(1 / FPS);
    drawFrame(ctx, t);
    fs.writeFileSync(path.join(tmpDir, `f-${String(f).padStart(5, "0")}.png`), canvas.toBuffer("image/png"));
    if (f === 0 || (f + 1) % 600 === 0) console.log(`frame ${f + 1}/${totalFrames}, t=${t.toFixed(1)}s, run ${runClock(t)}, nodes alive ${bodies.filter(isLive).length}`);
  }

  const input = ["-framerate", String(FPS), "-i", path.join(tmpDir, "f-%05d.png")];
  const mb = (p) => (fs.statSync(p).size / 1048576).toFixed(2);
  const mp4 = path.join(OUT_DIR, "jelly.mp4");
  execFileSync("ffmpeg", ["-y", ...input, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "17", "-preset", "slow", "-movflags", "+faststart", mp4], { stdio: "ignore" });
  console.log(`wrote ${mp4} (${mb(mp4)} MB), seed ${SEED}`);
  if (ARGS.gif) {
    const gif = path.join(OUT_DIR, "jelly.gif");
    execFileSync("ffmpeg", ["-y", ...input, "-vf",
      "fps=20,scale=800:-1:flags=lanczos,split[s0][s1];[s0]palettegen=max_colors=96[p];[s1][p]paletteuse=dither=sierra2_4a",
      "-loop", "0", gif], { stdio: "ignore" });
    console.log(`wrote ${gif} (${mb(gif)} MB)`);
  }
} finally {
  fs.rmSync(tmpDir, { recursive: true, force: true });
}
