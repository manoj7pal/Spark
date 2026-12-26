# 📒 My Apache Spark Notes

> **Course:** TrendyTech – Ultimate Big Data Masters Program
> **Reference book:** 📘 *Spark: The Definitive Guide* by Bill Chambers & Matei Zaharia (O'Reilly, 2018), used for cross-referencing only
> **Focus:** Apache Spark. Hadoop topics are kept short, only as background.

![The big picture](assets/diagrams/00_big_picture.png)

---

## 📚 Documents: read them in this order

| # | Document | What you'll learn | Course weeks | Book chapters |
|---|---|---|---|---|
| 00 | [**Foundations**](00_Foundations.md) | Big Data basics, HDFS, YARN, MapReduce: the ideas Spark builds on | 1–3 | Ch 15 |
| 01 | [**Spark Core & RDDs**](01_Spark_Core_and_RDDs.md) | What Spark is, RDDs, lazy evaluation & DAGs, jobs/stages/tasks, RDD operations, partitioning, caching basics, broadcast & accumulators | 3–4, 7 | Ch 1–2, 12–14, 19 |
| 02 | [**Spark on a Cluster**](02_Spark_on_a_Cluster.md) | Driver & executors, client vs cluster mode, YARN in depth, Spark UI & History Server, static vs dynamic allocation, `spark-submit` | 4, 7–9 | Ch 15–18 |
| 03 | [**DataFrames & Spark SQL**](03_DataFrames_and_Spark_SQL.md) | Why structured APIs are faster, RDD vs DataFrame vs Dataset, SparkSession, creating DataFrames, temp & global temp views | 5–6 | Ch 4–5, 10–11 |
| 04 | [**Reading & Writing Data**](04_Reading_and_Writing_Data.md) | File formats, schemas, dates, read modes; save modes, `partitionBy`, partition pruning, `bucketBy`, output file sizes | 5–6, 9 | Ch 9 |
| 05 | [**Transforming Data**](05_Transforming_Data.md) | Column operations, duplicates, nulls, aggregations, window functions, log analysis & pivot tables | 6, 8 | Ch 5–7 |
| 06 | [**Tables, Catalog & Caching**](06_Tables_Catalog_and_Caching.md) | Managed vs external tables, the Spark catalog, caching DataFrames & tables, `REFRESH TABLE`, storage levels | 5, 7 | Ch 10, 19 |
| 07 | [**Performance Tuning**](07_Performance_Tuning.md) | Optimization levels, executor sizing & memory, execution waves, how Spark picks the initial number of partitions, small files | 5, 8–9 | Ch 9, 15–17, 19 |
| 08 | **Structured Streaming** | *later* | | Ch 20–23 |
| 99 | [**Revision**](99_Revision.md) | Cheat sheet, "my notes vs reality" corrections, interview questions, glossary | all | |

Each document takes one sitting: a few sections, each with an "In one line" summary, diagrams, a 🎤 interview answer under every sub-section, and key takeaways at the end. The links at the top and bottom of every document take you to the previous and next one.

## 📐 Folder layout

```
MyNotes/
├── README.md                         ← index (you are here)
├── 00_Foundations.md                 ← Hadoop background
├── 01_Spark_Core_and_RDDs.md         ← RDDs, execution, partitioning, caching basics, shared variables
├── 02_Spark_on_a_Cluster.md          ← architecture, YARN, monitoring, allocation, spark-submit
├── 03_DataFrames_and_Spark_SQL.md    ← structured APIs, SparkSession, creating DataFrames, views
├── 04_Reading_and_Writing_Data.md    ← schemas & read modes; writing, partitioning, bucketing
├── 05_Transforming_Data.md           ← columns, aggregations, window functions, case study
├── 06_Tables_Catalog_and_Caching.md  ← tables, catalog, caching
├── 07_Performance_Tuning.md          ← executor sizing & memory, parallelism, initial partitions
├── 99_Revision.md                    ← cheat sheet, interview Qs, glossary
├── assets/diagrams/                  ← Excalidraw diagrams (.png to view, .excalidraw to edit)
└── _archive/                         ← earlier versions of the notes (kept, not used)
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

New course material goes into the document whose area it belongs to (e.g. a new tuning topic → `07_Performance_Tuning.md`). If a document grows past roughly 50 KB, or a new area starts (e.g. Structured Streaming), it gets its own document. Each topic is a numbered section:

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
