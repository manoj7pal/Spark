# Diagram Style Guide (use for ALL future notes)

All diagrams are **Excalidraw** files in a clean, professional style. Each diagram exists as:
- `assets/diagrams/NN_name.png`: embedded in the notes
- `assets/diagrams/NN_name.excalidraw`: editable source (VS Code / Obsidian Excalidraw plugin / excalidraw.com)
- `assets/diagrams/_source/ir/NN_name.json`: the small layout spec it was generated from

## Visual rules

| Element | Rule |
|---|---|
| Lines | `roughness: 0` (crisp, not hand-drawn), stroke width 1.5 |
| Font | Helvetica (Excalidraw "Normal", `fontFamily: 2`). Node text 18 px, edge labels 14 px, group labels 15 px, title 24 px, footnote 14 px |
| Text colour | Ink `#1e293b` for node text; muted `#64748b` for labels and notes |
| Boxes | Rounded rectangles; light tint fill + strong border of the same hue |
| Groups | Very light tint, thin **solid** border, label top-left in the group's colour |
| Arrows | Slate `#475569`, solid **triangle** heads, curved routing; dashed = heartbeat / control / optional flow |
| Layout | Auto-layout (dagre). `TB` (top-to-bottom) by default; `LR` only for short pipelines (≤ 5 boxes) |
| Size | ≤ 12 boxes per diagram. Split rather than cram |
| Title | Every diagram has a short title; optional one-line footnote for the key takeaway |

## Colour meaning (keep consistent across all notes)

| Colour | Fill / Border | Use for |
|---|---|---|
| 🟧 orange | `#ffedd5` / `#ea580c` | Storage: HDFS, S3, blocks, files |
| 🟦 blue | `#dbeafe` / `#2563eb` | Clients, RDDs/partitions in memory, output |
| 🟩 green | `#dcfce7` / `#16a34a` | Compute: executors, tasks, "good / recommended" |
| 🟪 purple | `#ede9fe` / `#7c3aed` | Masters / managers: Driver, NameNode, Resource Manager |
| 🟨 yellow | `#fef9c3` / `#ca8a04` | Intermediate steps: queues, logs, App Master, stages |
| 🟥 red | `#fee2e2` / `#dc2626` | Expensive or risky: shuffle, failure, anti-patterns |
| ⬜ gray | `#f1f5f9` / `#475569` | Neutral / external / problems |

## Regenerating diagrams

```bash
cd assets/diagrams/_source
npm install                                   # once
node generate.mjs ir/NN_name.json ../NN_name.excalidraw
python3 renderer/render.py ../NN_name.excalidraw   # → NN_name.png (needs Chrome + playwright)
```

IR spec fields: `title`, `direction` (TB/LR), `nodes[{id,label,color,shape?,dashed?}]`, `edges[{from,to,label?,dashed?,both?,back?,hidden?,color?}]`, `groups[{id,label,members,color}]`, `note`, `ranksep?`, `nodesep?`.
