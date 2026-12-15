#!/usr/bin/env node
// Improved IR -> .excalidraw generator (based on the excalidraw skill's generate.mjs)
// - compound dagre layout so groups are real clusters
// - routed arrows using dagre edge points
// - edge labels get reserved space and sit beside the arrow
// - optional title, node shapes (rectangle | ellipse | diamond), dashed edges
// - multiple edges between the same pair allowed
// Usage: node generate2.mjs ir.json out.excalidraw
import dagre from "@dagrejs/dagre";
import { randomInt } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";

const PALETTE = {
  blue:   { bg: "#dbeafe", stroke: "#2563eb" },
  green:  { bg: "#dcfce7", stroke: "#16a34a" },
  orange: { bg: "#ffedd5", stroke: "#ea580c" },
  red:    { bg: "#fee2e2", stroke: "#dc2626" },
  purple: { bg: "#ede9fe", stroke: "#7c3aed" },
  yellow: { bg: "#fef9c3", stroke: "#ca8a04" },
  gray:   { bg: "#f1f5f9", stroke: "#475569" },
  teal:   { bg: "#ccfbf1", stroke: "#0d9488" },
  pink:   { bg: "#fce7f3", stroke: "#db2777" },
  white:  { bg: "#ffffff", stroke: "#334155" },
};
const GROUP_TINT = {
  blue: "#f5f9ff", green: "#f4fdf7", orange: "#fffaf5", red: "#fff8f8",
  purple: "#faf8ff", yellow: "#fffdf0", gray: "#f8fafc", teal: "#f2fdfb", pink: "#fff7fb",
};

const FONT = 18, CHAR_W = 9.6, LINE_H = 23;
const INK = "#1e293b", MUTED = "#64748b", EDGE = "#475569";
const seed = () => randomInt(1, 2147483647);

function textSize(label, fs = FONT) {
  const lines = String(label).split("\n");
  const maxLen = Math.max(...lines.map((l) => [...l].length));
  return { w: Math.max(maxLen * CHAR_W * (fs / FONT), 20), h: lines.length * LINE_H * (fs / FONT) };
}

function base(id, type, x, y, w, h, extra = {}) {
  return {
    id, type, x, y, width: w, height: h, angle: 0,
    strokeColor: "#1e1e1e", backgroundColor: "transparent", fillStyle: "solid",
    strokeWidth: 1.5, strokeStyle: "solid", roughness: 0, opacity: 100,
    seed: seed(), version: 1, versionNonce: seed(), isDeleted: false,
    groupIds: [], frameId: null, roundness: null, boundElements: [],
    updated: 1, link: null, locked: false, ...extra,
  };
}

function text(id, str, x, y, w, h, color, opts = {}) {
  return base(id, "text", x, y, w, h, {
    strokeColor: color, text: str, originalText: str, fontSize: opts.fontSize || FONT,
    fontFamily: 2, textAlign: opts.align || "center", verticalAlign: opts.valign || "middle",
    containerId: opts.containerId || null, lineHeight: 1.25, baseline: 0,
  });
}

const irPath = process.argv[2], outPath = process.argv[3];
const ir = JSON.parse(readFileSync(irPath, "utf-8"));
const dir = ir.direction || "TB";
const nodes = ir.nodes || [], edges = ir.edges || [], groups = ir.groups || [];

const g = new dagre.graphlib.Graph({ compound: true, multigraph: true });
g.setGraph({ rankdir: dir, nodesep: ir.nodesep ?? 50, ranksep: ir.ranksep ?? (dir === "TB" ? 38 : 70), edgesep: 20, marginx: 30, marginy: 30 });
g.setDefaultEdgeLabel(() => ({}));

const info = new Map();
for (const n of nodes) {
  const t = textSize(n.label);
  const shape = n.shape || "rectangle";
  let w = Math.max(t.w + 44, n.minWidth || 140), h = t.h + 30;
  if (shape === "ellipse") { w *= 1.3; h *= 1.4; }
  if (shape === "diamond") { w *= 1.6; h *= 1.8; }
  info.set(n.id, { ...n, w, h, shape });
  g.setNode(n.id, { width: w, height: h });
}
for (const gr of groups) {
  g.setNode("cluster_" + gr.id, { label: gr.label, clusterLabelPos: "top", paddingTop: 40 });
  for (const m of gr.members) {
    if (info.has(m)) g.setParent(m, "cluster_" + gr.id);
    else if (groups.find((x) => x.id === m)) g.setParent("cluster_" + m, "cluster_" + gr.id);
  }
}
edges.forEach((e, i) => {
  const lbl = e.label ? textSize(e.label, 14) : null;
  g.setEdge(e.from, e.to, lbl ? { width: lbl.w + 10, height: lbl.h + 4, labelpos: "c" } : {}, "e" + i);
});

dagre.layout(g);

const els = [];
// groups (outer first)
const depth = (id) => { let d = 0, p = g.parent(id); while (p) { d++; p = g.parent(p); } return d; };
const clusterIds = groups.map((gr) => "cluster_" + gr.id).sort((a, b) => depth(a) - depth(b));
for (const cid of clusterIds) {
  const gr = groups.find((x) => "cluster_" + x.id === cid);
  // compute bbox from descendant nodes (dagre cluster boxes are fine but recompute for label room)
  const desc = [];
  const walk = (id) => { for (const c of g.children(id) || []) { if (info.has(c)) desc.push(c); else walk(c); } };
  walk(cid);
  if (!desc.length) continue;
  const pad = 22 + 14 * (clusterIds.length ? 0 : 0);
  let x1 = Infinity, y1 = Infinity, x2 = -Infinity, y2 = -Infinity;
  for (const d of desc) {
    const n = g.node(d);
    x1 = Math.min(x1, n.x - n.width / 2); y1 = Math.min(y1, n.y - n.height / 2);
    x2 = Math.max(x2, n.x + n.width / 2); y2 = Math.max(y2, n.y + n.height / 2);
  }
  // nested clusters need extra padding
  const nestedPad = (g.children(cid) || []).some((c) => !info.has(c)) ? 26 : 0;
  x1 -= pad + nestedPad; y1 -= pad + 34 + nestedPad; x2 += pad + nestedPad; y2 += pad + nestedPad;
  const lt = textSize(gr.label, 15);
  x2 = Math.max(x2, x1 + lt.w + 30);
  const col = gr.color || "gray";
  els.push(base("grp-" + gr.id, "rectangle", x1, y1, x2 - x1, y2 - y1, {
    strokeColor: (PALETTE[col] || PALETTE.gray).stroke, backgroundColor: GROUP_TINT[col] || "#f8f9fa",
    strokeStyle: "solid", strokeWidth: 1, roundness: { type: 3 }, opacity: 100,
  }));
  els.push(text("grp-t-" + gr.id, gr.label, x1 + 12, y1 + 8, lt.w, lt.h, (PALETTE[col] || PALETTE.gray).stroke, { fontSize: 15, align: "left", valign: "top" }));
}

// nodes
for (const n of nodes) {
  const d = g.node(n.id), i = info.get(n.id);
  const c = PALETTE[n.color] || PALETTE.gray;
  const x = d.x - i.w / 2, y = d.y - i.h / 2;
  const shape = base("n-" + n.id, i.shape, x, y, i.w, i.h, {
    strokeColor: c.stroke, backgroundColor: c.bg, roundness: i.shape === "rectangle" ? { type: 3 } : { type: 2 },
    strokeStyle: n.dashed ? "dashed" : "solid",
    boundElements: [{ id: "t-" + n.id, type: "text" }],
  });
  els.push(shape);
  const t = textSize(n.label);
  els.push(text("t-" + n.id, n.label, d.x - t.w / 2, d.y - t.h / 2, t.w, t.h, n.textColor || INK, { containerId: "n-" + n.id }));
}

// edges
edges.forEach((e, i) => {
  const ed = g.edge({ v: e.from, w: e.to, name: "e" + i });
  if (!ed || e.hidden) return;
  let pts = ed.points.map((p) => [p.x, p.y]);
  // dagre already clips to node borders; simplify to remove near-colinear points
  const x0 = pts[0][0], y0 = pts[0][1];
  const rel = pts.map(([px, py]) => [px - x0, py - y0]);
  const xs = rel.map((p) => p[0]), ys = rel.map((p) => p[1]);
  const id = "a-" + i;
  const col = e.color ? (PALETTE[e.color] || PALETTE.gray).stroke : EDGE;
  const arrow = base(id, "arrow", x0, y0, Math.max(...xs) - Math.min(...xs), Math.max(...ys) - Math.min(...ys), {
    strokeColor: col, points: rel, lastCommittedPoint: null,
    startBinding: { elementId: "n-" + e.from, focus: 0, gap: 4 },
    endBinding: { elementId: "n-" + e.to, focus: 0, gap: 4 },
    startArrowhead: (e.both || e.back) ? "triangle" : null, endArrowhead: (e.noHead || e.back) ? null : "triangle",
    roundness: { type: 2 }, strokeStyle: e.dashed ? "dashed" : "solid", strokeWidth: 1.5,
  });
  els.push(arrow);
  for (const end of [e.from, e.to]) {
    const s = els.find((x) => x.id === "n-" + end);
    s.boundElements.push({ id, type: "arrow" });
  }
  if (e.label) {
    const t = textSize(e.label, 14);
    // free-standing label at dagre label position (reserved space, not over the line)
    // native Excalidraw arrow label (bound to the arrow; line gets a gap behind it)
    arrow.boundElements.push({ id: "al-" + i, type: "text" });
    els.push(text("al-" + i, e.label, ed.x - t.w / 2, ed.y - t.h / 2, t.w, t.h, col === EDGE ? MUTED : col, { fontSize: 14, containerId: id }));
  }
});

// title
if (ir.title) {
  let minX = Infinity, minY = Infinity, maxX = -Infinity;
  for (const el of els) { minX = Math.min(minX, el.x); minY = Math.min(minY, el.y); maxX = Math.max(maxX, el.x + el.width); }
  const t = textSize(ir.title, 24);
  els.unshift(text("title", ir.title, minX, minY - t.h - 22, t.w, t.h, INK, { fontSize: 24, align: "left", valign: "top" }));
}
// notes: free text boxes placed below the diagram
if (ir.note) {
  let minX = Infinity, maxY = -Infinity;
  for (const el of els) { if (el.type === "text" || el.type === "arrow") continue; minX = Math.min(minX, el.x); maxY = Math.max(maxY, el.y + el.height); }
  for (const el of els) if (el.type === "arrow") for (const [px, py] of el.points) maxY = Math.max(maxY, el.y + py);
  const t = textSize(ir.note, 14);
  els.push(text("note", ir.note, minX, maxY + 24, t.w, t.h, MUTED, { fontSize: 14, align: "left", valign: "top" }));
}

writeFileSync(outPath, JSON.stringify({
  type: "excalidraw", version: 2, source: "https://excalidraw.com",
  elements: els, appState: { viewBackgroundColor: "#ffffff", gridSize: null }, files: {},
}, null, 2));
console.log(`Generated ${outPath} (${els.length} elements)`);
