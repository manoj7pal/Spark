# 📒 My Apache Spark Notes

> **Course:** TrendyTech – Ultimate Big Data Masters Program
> **Reference book:** 📘 *Spark: The Definitive Guide* by Bill Chambers & Matei Zaharia (O'Reilly, 2018), used for cross-referencing only
> **Focus:** Apache Spark. Hadoop topics are kept short, only as background.

![The big picture](assets/diagrams/00_big_picture.png)

---

## 📚 Documents

| Document | Sections | Course weeks | Book chapters |
|---|---|---|---|
| [**00 · Foundations**](00_Foundations.md) | 1 Big Data & DE basics · 2 HDFS · 3 YARN · 4 MapReduce | 1–3 | Ch 15 (cluster managers) |
| [**01 · Spark Core**](01_Spark_Core.md) | 1 Introduction · 2 RDD fundamentals · 3 Architecture & YARN (RM/NM/AM, uber mode, Spark UI & History Server) · 4 Jobs, stages & tasks · 5 RDD operations · 6 Partitioning · 7 Caching · 8 Shared variables | 3–4, 7–8 | Ch 1–2, 12–15, 17–19 |
| [**02 · Spark SQL & DataFrames**](02_Spark_SQL_and_DataFrames.md) | 1 Why structure matters · 2 RDD vs DataFrame vs Dataset · 3 SparkSession, SparkConf & multiple sessions · 4 Creating DataFrames · 5 Reading data & schemas (nested, dates, read modes) · 6 Working with DataFrames (columns, select vs selectExpr, duplicates) · 7 DataFrames ↔ Spark SQL (global temp views) · 8 Spark tables (managed vs external) · 9 Spark catalog · 10 Caching DataFrames & tables · 11 Aggregations · 12 Window functions · 13 Case study: logs & pivot tables | 5–8 | Ch 4–7, 9–12, 19 |
| [**03 · Performance Tuning**](03_Performance_Tuning.md) | 1 Two levels of optimization · 2 Executor sizing (thin / fat / balanced) · 3 Executor memory & off-heap | 5, 8 → *(more coming)* | Ch 15–17, 19 |
| **04 · Structured Streaming** | *later* | | Ch 20–23 |
| [**99 · Revision**](99_Revision.md) | 1 Cheat sheet + "my notes vs reality" · 2 Interview questions · 3 Glossary | all | |

## 📐 Folder layout

```
MyNotes/
├── README.md              ← index (you are here)
├── 00_Foundations.md      ← Hadoop background
├── 01_Spark_Core.md       ← RDDs, architecture, execution, caching, shared variables
├── 02_Spark_SQL_and_DataFrames.md ← DataFrames, Spark SQL, schemas, tables, catalog, caching, aggregations, windows
├── 03_Performance_Tuning.md       ← executor sizing, memory (extended in later weeks)
├── 99_Revision.md         ← cheat sheet, interview Qs, glossary
└── assets/diagrams/       ← Excalidraw diagrams (.png to view, .excalidraw to edit)
```

**Symbols used throughout**

| Symbol | Meaning |
|---|---|
| 📘 | Insight from *Spark: The Definitive Guide*, written in my own words |
| 💡 | Deep dive: beyond the course |
| ⚠️ | Correction: my handwritten note was simplified or inaccurate |
| ⭐ | Interview favourite |
| 🎤 | **Interview explanation**: every sub-section ends with a short answer you can say to an interviewer; every section ends with a whole-topic answer + likely follow-ups |

## ✏️ Editing the diagrams

Diagrams follow one professional style: see [`assets/diagrams/_source/STYLE_GUIDE.md`](assets/diagrams/_source/STYLE_GUIDE.md). Every `.png` in `assets/diagrams/` has a matching **`.excalidraw`** source. Open it with the *Excalidraw* extension in VS Code, the *Excalidraw* plugin in Obsidian, or by dragging it into [excalidraw.com](https://excalidraw.com). After editing, export a PNG with the same name.

## ➕ Adding new notes

New course material goes into **one document per area** (extend an existing document, e.g. `03_Performance_Tuning.md`, or start a new one), with each topic as a numbered section:

```markdown
## N. Topic name
> **Course:** Week X · **Book:** Ch N "Title"

**In one line:** the single most important idea.

### N.1 Concept …   (diagram + simple explanation)
> 📘 Book insight …   > ⚠️ Correction …   > 💡 Deep dive …
> 🎤 **Interview explanation:** 2–4 sentences you can say out loud   ← EVERY sub-section and sub-sub-section

### 🎤 Interview explanation: the whole topic
> **Q:** … model answer …
**Likely follow-ups** …

### ✅ Key takeaways
```
