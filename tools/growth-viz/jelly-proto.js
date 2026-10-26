// PROTOTYPE (SRS 022): "jelly" rendering of a sporebiome scenario in the
// spirit of World of Goo. Unlike render.js (static d3 tree layout), nodes here
// are soft bodies on springs: a node appearing or dying kicks the whole graph,
// which then wobbles back to rest. Scenario is hardcoded below — no CSV input
// yet (the real event log from sporebiome does not exist yet, see SRS 022).
//
// Usage: node jelly-proto.js [outDir] [seed] [scenario]
// scenario: one-dies (default) | children-link-parent-dies | pressure
// Writes outDir/jelly_<scenario>.mp4 (1280x720, 60 fps) and .gif (800 px, 20 fps)
// from the same frames, so the two formats can be compared.
// Visual spec for other agents: Knowledge/jelly-proto/SPEC.md in the docs project.

import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { execFileSync } from "node:child_process";
import { createCanvas } from "@napi-rs/canvas";

const [, , outDirArg, seedArg, scenarioArg] = process.argv;
const OUT_DIR = outDirArg ?? "./out";
const SEED = Number(seedArg) || 7;
const SCENARIO = scenarioArg ?? "one-dies";

const W = 1280;
const H = 720;
const FPS = 60;
const SUBSTEPS = 4;
const DT = 1 / (FPS * SUBSTEPS);
const CENTER = { x: W / 2, y: H / 2 + 20 };

// Machine classes: three discrete size steps (~1 : 1.7 : 2.6 by radius), the
// class is also written inside the node (small / mid / big, the font shrinks
// to fit the circle). What each class
// means (CPU/memory limits) belongs to the scenario description, not here.
const CLASSES = { small: 24, mid: 41, big: 62 };

// Scenarios are hardcoded event lists (t in seconds). Event types: spawn
// (new node, linked to its parent), link (an extra link between two existing
// nodes), kill (node dies), pressure_start / pressure_end (something presses
// on a node: saw-tooth rim, only the fact of pressure, no loss is shown).
const SCENARIOS = {
  "one-dies": {
    title: "SporeMachine — scenario: 5 nodes, one dies",
    duration: 15,
    stills: [1.5, 3.0, 9.0, 10.9, 11.1, 11.5, 14.5],
    events: [
      { t: 0.6, type: "spawn", id: "A", parent: null, cls: "big" },
      { t: 2.4, type: "spawn", id: "B", parent: "A", cls: "small" },
      { t: 4.2, type: "spawn", id: "C", parent: "A", cls: "mid" },
      { t: 6.0, type: "spawn", id: "D", parent: "A", cls: "mid" },
      { t: 7.8, type: "spawn", id: "E", parent: "B", cls: "small" },
      { t: 10.8, type: "kill", id: "D" },
    ],
  },
  // Children link to each other (in addition to the parent), then the main
  // parent dies: B-C-D stay connected, E (linked only to A) is cut off.
  "children-link-parent-dies": {
    title: "SporeMachine — scenario: children link up, the parent dies",
    duration: 18,
    stills: [2.0, 7.8, 10.8, 12.6, 13.0, 14.5, 17.5],
    events: [
      { t: 0.6, type: "spawn", id: "A", parent: null, cls: "big" },
      { t: 2.2, type: "spawn", id: "B", parent: "A", cls: "small" },
      { t: 3.6, type: "spawn", id: "C", parent: "A", cls: "mid" },
      { t: 5.0, type: "spawn", id: "D", parent: "A", cls: "mid" },
      { t: 6.4, type: "spawn", id: "E", parent: "A", cls: "small" },
      { t: 8.6, type: "link", a: "B", b: "C" },
      { t: 9.8, type: "link", a: "C", b: "D" },
      { t: 12.5, type: "kill", id: "A" },
    ],
  },
};
SCENARIOS["pressure"] = {
  title: "SporeMachine — scenario: pressure on one node",
  duration: 16,
  stills: [2.0, 6.5, 7.3, 9.5, 12.2, 12.8, 15.5],
  events: [
    { t: 0.6, type: "spawn", id: "A", parent: null, cls: "big" },
    { t: 2.2, type: "spawn", id: "B", parent: "A", cls: "mid" },
    { t: 3.6, type: "spawn", id: "C", parent: "A", cls: "small" },
    { t: 5.0, type: "spawn", id: "D", parent: "A", cls: "mid" },
    { t: 7.0, type: "pressure_start", id: "B" },
    { t: 12.0, type: "pressure_end", id: "B" },
  ],
};
const { title: TITLE, duration: DURATION, events: EVENTS, stills: STILLS } = SCENARIOS[SCENARIO];

// Physics constants (forces in px-mass units, mass = r^2 / 400).
const LINK_K = 140;
const LINK_DAMP = 6;
const LINK_SLACK = 120; // rest length = ra + rb + this
const COLLIDE_K = 300;
const COLLIDE_GAP = 30;
const REPEL = 8e6; // long-range 1/d^2 push so the graph spreads out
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
const NODE_COLOR = hslToHex(30, 88, 50); // one colour for every node: colour is kept free for node state (alive/suspected/dead)

const nodes = new Map();
const links = [];
const snaps = []; // strands that just lost one end and are retracting
const particles = [];
const rings = [];
let shakeAmp = 0;
let shakePhase = 0;
let caption = { text: "", at: -99 };
let pendingCaption = null;

const alive = () => [...nodes.values()].filter((n) => n.alive);
const radiusNow = (n) => n.r * Math.max(0, Math.min(n.s, 1.6));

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

function spawn(ev, t) {
  const parent = ev.parent ? nodes.get(ev.parent) : null;
  const c = centroid();
  let ang = rr(0, Math.PI * 2);
  if (parent) {
    const away = Math.atan2(parent.y - c.y, parent.x - c.x);
    if (Math.hypot(parent.x - c.x, parent.y - c.y) > 20) ang = away + rr(-0.9, 0.9);
  }
  const base = parent ? parent : { x: CENTER.x, y: CENTER.y, vx: 0, vy: 0, depth: -1 };
  const n = {
    id: ev.id, cls: ev.cls, r: CLASSES[ev.cls], m: (CLASSES[ev.cls] * CLASSES[ev.cls]) / 400,
    x: base.x + Math.cos(ang) * (parent ? radiusNow(parent) * 0.4 : 0),
    y: base.y + Math.sin(ang) * (parent ? radiusNow(parent) * 0.4 : 0),
    vx: base.vx + (parent ? Math.cos(ang) * 260 : 0),
    vy: base.vy + (parent ? Math.sin(ang) * 260 : 0),
    s: 0, sv: 0, sTarget: 1, alive: true, dyingAt: null,
    depth: parent ? parent.depth + 1 : 0, born: t, squash: 0, sang: 0, parentId: ev.parent,
  };
  nodes.set(n.id, n);
  if (parent) links.push({ a: parent, b: n, L: radiusNow({ r: parent.r, s: 1 }) + n.r + LINK_SLACK, alive: true, phase: rr(0, Math.PI * 2), agit: 0 });
  shake(80, 30, 5, 6);
  caption = { text: `+ node ${n.id} appears`, at: t };
}

function linkNodes(ev, t) {
  const a = nodes.get(ev.a), b = nodes.get(ev.b);
  if (!a || !b || !a.alive || !b.alive) return;
  links.push({ a, b, L: a.r + b.r + LINK_SLACK, alive: true, phase: rr(0, Math.PI * 2), agit: 0, born: t, k: 0 });
  shake(50, 20, 3, 4);
  caption = { text: `+ link ${a.id} – ${b.id}`, at: t };
}

function setPressure(ev, t, on) {
  const n = nodes.get(ev.id);
  if (!n || !n.alive) return;
  if (on) {
    n.pressure = { start: t, end: null };
    n.sv += 4; // a flinch
    caption = { text: `node ${n.id} under pressure`, at: t };
  } else if (n.pressure) {
    n.pressure.end = t;
    caption = { text: `pressure on node ${n.id} stops`, at: t };
  }
}

// 0..1(+overshoot) strength of the pressure rim at time t
function pressureLevel(n, t) {
  const p = n.pressure;
  if (!p) return 0;
  const u = Math.min(1, (t - p.start) / 0.6);
  const up = 1 + 2.2 * (u - 1) ** 3 + 1.2 * (u - 1) ** 2; // ease-out-back, ends at 1
  const down = p.end === null ? 1 : Math.max(0, 1 - (t - p.end) / 0.5);
  return Math.max(0, up * down) * (p.end === null || down > 0 ? 1 : 0);
}

function startKill(ev, t) {
  const n = nodes.get(ev.id);
  if (!n || !n.alive) return;
  n.dyingAt = t + 0.16; // brief swell, then pop
  n.sTarget = 1.35;
  caption = { text: `× node ${n.id} killed`, at: t };
}

function pop(n, t) {
  n.alive = false;
  const color = NODE_COLOR;
  for (let i = 0; i < 30; i++) {
    const a = rr(0, Math.PI * 2), sp = rr(120, 460);
    particles.push({ x: n.x, y: n.y, vx: Math.cos(a) * sp + n.vx * 0.3, vy: Math.sin(a) * sp + n.vy * 0.3, r: rr(3, 9), born: t, life: rr(0.6, 1.1), color });
  }
  rings.push({ x: n.x, y: n.y, born: t, r0: radiusNow(n) });
  for (const l of links) {
    if (!l.alive || (l.a !== n && l.b !== n)) continue;
    l.alive = false;
    const nb = l.a === n ? l.b : l.a;
    snaps.push({ nb, x2: n.x, y2: n.y, born: t, w: l.w ?? 8 });
    // neighbors recoil away from the dead node
    const dx = nb.x - n.x, dy = nb.y - n.y, d = Math.hypot(dx, dy) || 1;
    nb.vx += (dx / d) * 260 / Math.sqrt(nb.m);
    nb.vy += (dy / d) * 260 / Math.sqrt(nb.m);
    nb.sv += 6;
  }
  shake(220, 110, 9, 14);
  // anyone left with no links at all is cut off; say so a moment later
  const cut = alive().filter((o) => o !== n && !links.some((l) => l.alive && (l.a === o || l.b === o)));
  if (cut.length) pendingCaption = { at: t + 1.0, text: `node ${cut.map((o) => o.id).join(", ")} lost all links` };
}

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

// Largest font (capped at 0.55 R) at which the word still fits the circle:
// text width stays within 1.5 R, a bit under the 2 R chord at the centre.
function labelSize(ctx, text, R) {
  ctx.font = "700 20px Helvetica, Arial, sans-serif";
  const w = ctx.measureText(text).width;
  return Math.max(8, Math.min(R * 0.55, (20 * R * 1.5) / w)).toFixed(1);
}

// Saw-tooth rim: triangular teeth around the node, alternate teeth snap
// in and out like jaws chewing. Dark red (colour is free: size means class).
// Drawn under the body so the teeth grow out from behind the edge.
const TEETH = 12;
function drawTeeth(ctx, n, R, level, t) {
  const rot = t * 0.6 + n.born;
  ctx.save();
  ctx.translate(n.x, n.y);
  ctx.fillStyle = "#a3201a";
  ctx.strokeStyle = "#5a0f0c";
  ctx.lineWidth = Math.max(1.5, R * 0.04);
  ctx.lineJoin = "round";
  for (let i = 0; i < TEETH; i++) {
    const chomp = 0.7 + 0.3 * Math.sin(t * 9 + (i % 2) * Math.PI);
    const len = R * 0.55 * level * chomp;
    const a = rot + (i / TEETH) * Math.PI * 2;
    const half = (Math.PI / TEETH) * 0.85;
    ctx.beginPath();
    ctx.moveTo(Math.cos(a - half) * R * 0.92, Math.sin(a - half) * R * 0.92);
    ctx.lineTo(Math.cos(a) * (R + len), Math.sin(a) * (R + len));
    ctx.lineTo(Math.cos(a + half) * R * 0.92, Math.sin(a + half) * R * 0.92);
    ctx.closePath();
    ctx.fill();
    ctx.stroke();
  }
  ctx.restore();
}

function drawFrame(ctx, t) {
  ctx.fillStyle = BG;
  ctx.fillRect(0, 0, W, H);

  ctx.font = "600 26px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_MAIN;
  ctx.fillText(TITLE, 50, 52);
  ctx.font = "400 16px Helvetica, Arial, sans-serif";
  ctx.fillStyle = TEXT_DIM;
  const aliveCount = alive().filter((n) => n.s > 0.3).length;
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
    const press = pressureLevel(n, t);
    if (press > 0.01) drawTeeth(ctx, n, R, press, t);
    const tremble = press * 1.6; // the pressed node trembles a little, the graph does not
    ctx.save();
    ctx.translate(n.x + Math.sin(t * 70 + n.born) * tremble, n.y + Math.cos(t * 83 + n.born) * tremble);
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

  // class label inside the node, dark on amber; font is fitted to the circle
  ctx.textBaseline = "middle";
  for (const n of alive()) {
    if (n.s < 0.5 || n.dyingAt !== null) continue;
    const R = radiusNow(n);
    ctx.font = `700 ${labelSize(ctx, n.cls, R)}px Helvetica, Arial, sans-serif`;
    ctx.globalAlpha = Math.min(1, (n.s - 0.5) * 2);
    ctx.fillStyle = "#2a1604";
    const tw = ctx.measureText(n.cls).width;
    ctx.fillText(n.cls, n.x - tw / 2, n.y + 1);
    ctx.globalAlpha = 1;
  }
  ctx.textBaseline = "alphabetic";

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

fs.mkdirSync(OUT_DIR, { recursive: true });
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "jelly-proto-"));
const totalFrames = Math.round(DURATION * FPS);
const canvas = createCanvas(W, H);
const ctx = canvas.getContext("2d");
let ev = 0;

for (let f = 0; f < totalFrames; f++) {
  const t = f / FPS;
  while (ev < EVENTS.length && EVENTS[ev].t <= t) {
    const e = EVENTS[ev++];
    if (e.type === "spawn") spawn(e, t);
    else if (e.type === "link") linkNodes(e, t);
    else if (e.type === "pressure_start") setPressure(e, t, true);
    else if (e.type === "pressure_end") setPressure(e, t, false);
    else startKill(e, t);
  }
  if (pendingCaption && t >= pendingCaption.at) { caption = { text: pendingCaption.text, at: t }; pendingCaption = null; }
  for (const l of links) if (l.born !== undefined) l.k = Math.min(1, (t - l.born) / 0.8);
  for (let s = 0; s < SUBSTEPS; s++) step(t);
  for (const n of nodes.values()) {
    if (n.alive && n.dyingAt !== null && t >= n.dyingAt) pop(n, t);
  }
  for (const p of particles) {
    p.vx -= p.vx * 3.5 / FPS; p.vy -= p.vy * 3.5 / FPS;
    p.x += p.vx / FPS; p.y += p.vy / FPS;
  }
  updateVisuals(1 / FPS);
  drawFrame(ctx, t);
  fs.writeFileSync(path.join(tmpDir, `f-${String(f).padStart(5, "0")}.png`), canvas.toBuffer("image/png"));
  if (f === 0 || (f + 1) % 120 === 0) console.log(`frame ${f + 1}/${totalFrames}, t=${t.toFixed(1)}s, nodes alive ${alive().length}`);
}

const input = ["-framerate", String(FPS), "-i", path.join(tmpDir, "f-%05d.png")];
const mp4 = path.join(OUT_DIR, `jelly_${SCENARIO}.mp4`);
const gif = path.join(OUT_DIR, `jelly_${SCENARIO}.gif`);
execFileSync("ffmpeg", ["-y", ...input, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "17", "-preset", "slow", "-movflags", "+faststart", mp4], { stdio: "ignore" });
execFileSync("ffmpeg", ["-y", ...input, "-vf",
  "fps=20,scale=800:-1:flags=lanczos,split[s0][s1];[s0]palettegen=max_colors=96[p];[s1][p]paletteuse=dither=sierra2_4a",
  "-loop", "0", gif], { stdio: "ignore" });
// keep a few key frames next to the outputs for quick inspection
for (const sec of STILLS) {
  const idx = Math.min(totalFrames - 1, Math.round(sec * FPS));
  fs.copyFileSync(path.join(tmpDir, `f-${String(idx).padStart(5, "0")}.png`), path.join(OUT_DIR, `${SCENARIO}_still_${sec.toFixed(1)}s.png`));
}
fs.rmSync(tmpDir, { recursive: true, force: true });
const mb = (p) => (fs.statSync(p).size / 1048576).toFixed(2);
console.log(`wrote ${mp4} (${mb(mp4)} MB) and ${gif} (${mb(gif)} MB), seed ${SEED}, scenario ${SCENARIO}`);
