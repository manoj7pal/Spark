# 99 · Revision: Cheat Sheet, Interview Questions & Glossary

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Quick revision before an interview or exam. Every row links back to the section where the topic is explained. For full spoken answers, see the 🎤 *Interview explanation* at the end of every sub-section and the whole-topic answer at the end of each section in [Foundations](00_Foundations.md), [Spark Core](01_Spark_Core.md), [Spark SQL & DataFrames](02_Spark_SQL_and_DataFrames.md) and [Performance Tuning](03_Performance_Tuning.md).

## Contents

- [1. Cheat Sheet](#1-cheat-sheet)
- [2. Interview Questions](#2-interview-questions)
- [3. Glossary](#3-glossary)

---

## 1. Cheat Sheet


![One-page summary](assets/diagrams/29_cheat_sheet.png)
<sub>✏️ [edit](assets/diagrams/29_cheat_sheet.excalidraw)</sub>

### Formulas to remember

| Thing | Formula |
|---|---|
| HDFS blocks | ⌈file size / 128 MB⌉ |
| MR mappers | = blocks |
| MR partitions | = reducers (default 1) |
| RDD partitions from HDFS | = blocks (min 2 by default) |
| Spark **jobs** | = actions |
| Spark **stages** | = wide transformations + 1 |
| Spark **tasks** | = partitions (per stage) |
| Shuffles | = stages − 1 |
| Healthy partition count | about 2–3 tasks per CPU core |
| Executors per node (balanced) | (cores − 1) / 5 |
| Executor memory | (RAM − 1 GB) / executors per node − overhead |
| Memory overhead | max(384 MB, 10% of executor memory); course uses 7% |
| Total executors | nodes × executors per node − 1 (YARN AM) |
| Unified memory | (heap − 300 MB) × 0.6 |

### Best practices ⭐

1. **Filter early, shuffle late.**
2. `reduceByKey` / `aggregateByKey` **>** `groupByKey`.
3. **Broadcast** small lookup tables; use broadcast joins for small-to-big joins.
4. No `collect()` on big data; use `take()` or `saveAsTextFile()`.
5. **Cache** only what 2+ actions reuse; `unpersist()` afterwards.
6. `coalesce` to reduce partitions · `repartition` to increase or balance them.
7. Client mode for dev · cluster mode for prod.
8. In real projects prefer **DataFrames/SQL** (Catalyst optimizes them); RDDs for fine control.
9. **Explicit schema** or Parquet; never `inferSchema` in production.
10. Fully qualify tables (`db.table`); use **external** tables for shared data.
11. Size executors at **~5 cores**; leave room for OS + memory overhead.
12. Pick the **read mode** deliberately: FAILFAST for critical data, PERMISSIVE + `_corrupt_record` to audit.
13. Load ambiguous dates as **string**, convert with `to_date(col, "MM-dd-yyyy")`; check for nulls after.
14. Dedupe on keys with `dropDuplicates([...])`; use `row_number()` when a specific row must survive.
15. Share within an app with a **cached global temp view**; across apps with a **table**.

### Debugging toolbox

| Want to… | Use |
|---|---|
| See an RDD's lineage | `print(rdd.toDebugString().decode())` |
| Keep the Spark UI (port 4040) alive | `from sys import stdin; stdin.readline()` |
| See finished apps | Spark **History Server** |
| Quieter logs | `sc.setLogLevel("ERROR")` |
| Check partitions | `rdd.getNumPartitions()` |
| See Catalyst's plans | `df.explain(True)` |
| Check a table's type & location | `spark.sql("describe extended db.table").show(truncate=False)` |

### ⚠️ My notes vs reality (all corrections in one place)

| My handwritten note | More accurate | File |
|---|---|---|
| Checkpointing every 30 s | Every **1 hour** or **1M transactions** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| Hadoop 3 allows multiple **active** NNs | Multiple **standby**; several active only via **Federation** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| DN dead after 10 missed heartbeats | Default timeout about **10.5 min** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| Speculative execution = "delegation" | A **duplicate** runs in parallel; the first to finish wins | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| MR reducers default 0 | Default **1**; 0 is a deliberate choice | [MapReduce](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| Spark rearranges RDD steps = predicate push-down | RDD: **pipelining**. Push-down = **DataFrame Catalyst** feature | [RDD Fundamentals](01_Spark_Core.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| Not enough memory → caching skipped | Only partitions that **don't fit** are skipped and recomputed | [Caching](01_Spark_Core.md#7-caching--persistence) |
| `a.value(id)` for broadcast | `bc.value[id]`; `.value` is a property | [Shared Variables](01_Spark_Core.md#8-shared-variables-broadcast--accumulators) |
| `spark.read` and `inferSchema` are actions | Reading is lazy, but schema discovery **launches jobs** at read time | [Reading data](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| Datasets are slow because of the Java serializer | Datasets use **Encoders**; the cost is deserializing rows for **typed lambdas** | [RDD vs DF vs DS](02_Spark_SQL_and_DataFrames.md#2-rdd-vs-dataframe-vs-dataset) |
| Global temp views are visible across applications | Visible across **sessions in the same application** (`global_temp`) | [DF ↔ SQL](02_Spark_SQL_and_DataFrames.md#7-dataframes--spark-sql) |
| Update/Delete don't work in open-source Spark | True for plain tables; **Delta Lake / Iceberg** enable them, in OSS too | [Spark tables](02_Spark_SQL_and_DataFrames.md#8-spark-tables-databases-managed--external-tables) |
| Overhead = off-heap memory; total = executor.memory + offHeap | **Overhead ≠ off-heap**. Container = memory + overhead (+ off-heap if enabled) | [Executor memory](03_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| Overhead = max(384 MB, 7%) | Current default is **10%** | [Executor sizing](03_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced) |
| `spark.read()` returns a DataFrame | `spark.read` returns a **DataFrameReader**; `.load()` / `.csv()` return the DataFrame | [Creating DataFrames](02_Spark_SQL_and_DataFrames.md#4-creating-dataframes-every-method-and-when-to-use-it) |
| Without `enableHiveSupport()`, metadata is in memory "for that session" | In-memory catalog lives for the **application** (shared by its sessions) | [SparkSession](02_Spark_SQL_and_DataFrames.md#34-why-sparksession-when-sparkcontext-already-existed) |
| Date format `mm-dd-yyyy` | `mm` = minutes; month is **`MM`** → `MM-dd-yyyy` | [Dates](02_Spark_SQL_and_DataFrames.md#58-handling-dates) |

[⬆ Back to contents](#contents)

---

## 2. Interview Questions

>
> Click a question to reveal the answer. Try answering out loud first.

### Foundations

<details><summary><b>Why is the HDFS block size 128 MB?</b></summary>

Smaller blocks → too many blocks → NameNode metadata explodes. Larger blocks → too few blocks → little parallelism. 128 MB balances the two.
</details>

<details><summary><b>What is checkpointing in HDFS?</b></summary>

Merging the FsImage (snapshot) with the Edit Logs (changes since the snapshot) into a new FsImage. The Secondary/Standby NN does it periodically, so restarts are fast and the edit logs stay small.
</details>

<details><summary><b>What problems did YARN solve?</b></summary>

JobTracker scalability (around 4K nodes), fixed map/reduce slots (under-utilization), and MR-only clusters. The RM schedules, one AM per app monitors, NMs execute, and containers are flexible.
</details>

<details><summary><b>Why can't a combiner always be used?</b></summary>

The function must be associative and commutative. Sum, count, max and min are fine; average is not, unless you emit (sum, count) pairs.
</details>

### Spark Core

<details><summary><b>How does Spark achieve fault tolerance without replication?</b></summary>

Immutability + the lineage graph. A lost partition is recomputed by replaying its transformations from the source data.
</details>

<details><summary><b>Transformation vs action?</b></summary>

A transformation is lazy and returns an RDD (it adds to the DAG). An action triggers execution and returns a local result or writes output.
</details>

<details><summary><b>Why is lazy evaluation useful?</b></summary>

Spark sees the whole plan before running anything: it pipelines narrow transformations into one pass, reads only the partitions an action needs (e.g. `take(1)`), and, for DataFrames, lets Catalyst optimize the plan.
</details>

<details><summary><b>How many jobs, stages and tasks will run?</b></summary>

Jobs = actions; stages = wide transformations + 1; tasks = partitions per stage.
</details>

<details><summary><b>reduceByKey vs groupByKey?</b></summary>

reduceByKey combines on each node before the shuffle, so less data moves. groupByKey shuffles every record and risks OOM on skewed keys. Prefer reduceByKey or aggregateByKey.
</details>

<details><summary><b>repartition vs coalesce?</b></summary>

repartition: full shuffle (wide), can increase or decrease, gives even sizes. coalesce: decrease only, merges partitions locally (narrow), cheaper.
</details>

<details><summary><b>Client vs cluster deploy mode?</b></summary>

Client mode: the driver runs on the client/gateway machine (dev, notebooks). Cluster mode: the driver runs inside the YARN Application Master (production). Executors always run on the cluster.
</details>

<details><summary><b>cache vs persist?</b></summary>

cache() = persist() with the default level (MEMORY_ONLY for RDDs). persist lets you choose memory, disk, serialization and replication. Both are lazy.
</details>

<details><summary><b>What is a broadcast join and when do you use it?</b></summary>

Copy the small table to every executor and join with a local lookup, so no shuffle is needed. Use it when one side is small (dimension tables).
</details>

<details><summary><b>Why can accumulators give wrong counts?</b></summary>

Updates inside transformations can be applied more than once when tasks are retried, speculated or recomputed. Exactly-once is guaranteed only inside actions such as foreach.
</details>

<details><summary><b>Why prefer DataFrames over RDDs in real projects?</b></summary>

The Catalyst optimizer can rewrite DataFrame/SQL plans (predicate push-down, join reordering) and skip Python serialization overhead. RDD lambdas are opaque to Spark, so they can't be optimized.
</details>

### Spark SQL & DataFrames

<details><summary><b>Why are DataFrames faster than RDDs?</b></summary>

The schema gives Spark context: Catalyst optimizes the plan (predicate push-down, column pruning, join choice) and Tungsten executes it in compact binary form. RDD lambdas are opaque and run as written.
</details>

<details><summary><b>RDD vs DataFrame vs Dataset?</b></summary>

RDD: no schema, no optimizer. DataFrame = Dataset[Row]: named columns, optimized, types checked at run time. Dataset: typed, compile-time safety, Scala/Java only.
</details>

<details><summary><b>Why avoid inferSchema?</b></summary>

It scans the data (extra jobs), can guess types wrong, and can change between files. Use Parquet or an explicit StructType / DDL schema.
</details>

<details><summary><b>Temp view vs global temp view vs table?</b></summary>

Temp view: current session. Global temp view: all sessions in the same application (`global_temp.`). Table: persistent in the metastore.
</details>

<details><summary><b>Managed vs external table?</b></summary>

Managed: Spark owns data + metadata; DROP deletes the data. External: Spark owns only metadata at a LOCATION; DROP keeps the data and TRUNCATE is blocked.
</details>

<details><summary><b>Is `count()` a transformation or an action?</b></summary>

`df.count()` is an action (returns a number). `df.groupBy(...).count()` is a transformation (returns a DataFrame).
</details>

### Week 6: Creating DataFrames, schemas & transformations

<details><summary><b>What are the ways to create a DataFrame?</b></summary>

`spark.read…load()` (files), `spark.table()` / `spark.sql()` (catalog), `spark.range()` (generated ids), `spark.createDataFrame(list or pandas, schema)`, and from an RDD with `createDataFrame(rdd, schema)` or `rdd.toDF(schema)`.
</details>

<details><summary><b>Explain the three read modes.</b></summary>

PERMISSIVE (default): keep rows, bad fields become null. DROPMALFORMED: drop bad rows. FAILFAST: throw on the first bad row (at the first action, since reading is lazy). They apply only to file sources.
</details>

<details><summary><b>How do you handle a date column in MM-dd-yyyy format?</b></summary>

Set `.option("dateFormat", "MM-dd-yyyy")` on the reader, or load it as a string and use `to_date(col, "MM-dd-yyyy")`. Remember `MM` = month, `mm` = minutes; parse failures return null.
</details>

<details><summary><b>select vs selectExpr?</b></summary>

`select` takes column names or Column objects (wrap SQL in `expr()`); `selectExpr` takes SQL expression strings directly. Same optimizer and performance.
</details>

<details><summary><b>distinct vs dropDuplicates?</b></summary>

`distinct()` compares all columns; `dropDuplicates(["cols"])` dedupes on a subset and keeps all columns. Both shuffle; which duplicate survives is arbitrary.
</details>

<details><summary><b>Do multiple SparkSessions share a SparkContext?</b></summary>

Yes. One SparkContext per application; sessions share executors, metastore, cache and global temp views, but have their own SQL conf, temp views, temp UDFs and current database. `getOrCreate()` returns the existing session; `newSession()` creates a new one.
</details>

<details><summary><b>Why use a global temp view if managed tables exist?</b></summary>

It shares lightweight, temporary results across sessions of one application with no data written, no metastore and automatic cleanup. A table is for data that must persist or be shared across applications. A view re-runs its lineage on each query (cache it); a table serves precomputed files.
</details>

### Performance Tuning

<details><summary><b>Size executors for 10 nodes × 16 cores × 64 GB.</b></summary>

Reserve 1 core + 1 GB per node → 15 cores, 63 GB → 5 cores per executor → 3 executors per node at 21 GB → minus ~7–10% overhead → ~19 GB → 30 executors − 1 for the AM = 29 × 5 cores × 19 GB.
</details>

<details><summary><b>Why not thin or fat executors?</b></summary>

Thin: no multithreading, many broadcast copies, JVM overhead. Fat: HDFS throughput drops above ~5 cores, huge heaps cause long GC pauses.
</details>

<details><summary><b>Memory overhead vs off-heap memory?</b></summary>

Overhead (always on, max(384 MB, 10%)) covers JVM internals and Python workers. Off-heap (optional) is Spark-managed memory outside the heap: no GC pauses, compact binary format, but needs serialization.
</details>

[⬆ Back to contents](#contents)

---

## 3. Glossary


| Term | Meaning | Notes |
|---|---|---|
| **Accumulator** | Shared variable that executors add to and the driver reads | [08](01_Spark_Core.md#8-shared-variables-broadcast--accumulators) |
| **Action** | Operation that triggers execution and returns a result | [02](01_Spark_Core.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Application Master (AM)** | One per YARN app; negotiates containers and monitors tasks | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **Broadcast variable** | Read-only data cached once per executor | [08](01_Spark_Core.md#8-shared-variables-broadcast--accumulators) |
| **Catalyst optimizer** | Spark SQL's query optimizer: logical → optimized → physical plan | [SQL §1](02_Spark_SQL_and_DataFrames.md#1-higher-level-apis-why-structure-matters) |
| **Checkpointing (HDFS)** | Merging FsImage + Edit Logs into a new FsImage | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Combiner** | Local reduce on the mapper side before the shuffle | [MR](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| **Container** | A YARN bundle of CPU + memory | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **DAG** | Directed Acyclic Graph: Spark's execution plan | [02](01_Spark_Core.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Data locality** | Running computation where the data is stored | [MR](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| **DataFrame** | Distributed table of rows with a schema; = Dataset[Row] | [SQL §2](02_Spark_SQL_and_DataFrames.md#2-rdd-vs-dataframe-vs-dataset) |
| **DataFrameReader** | Builder returned by `spark.read`; `.load()` produces the DataFrame | [SQL §5](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **Dataset** | Strongly typed structured collection (Scala/Java) | [SQL §2](02_Spark_SQL_and_DataFrames.md#2-rdd-vs-dataframe-vs-dataset) |
| **Driver** | Process that plans, schedules and monitors a Spark app | [03](01_Spark_Core.md#3-spark-architecture--spark-on-yarn) |
| **dropDuplicates** | Removes duplicate rows, optionally on a subset of columns | [SQL §6](02_Spark_SQL_and_DataFrames.md#6-working-with-dataframes) |
| **Edge / Gateway node** | Secure, client-facing entry point to the cluster | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Executor** | Process on a worker that runs tasks and caches data; private to one app | [03](01_Spark_Core.md#3-spark-architecture--spark-on-yarn) |
| **expr / selectExpr** | Use SQL expression strings as columns / in a projection | [SQL §6](02_Spark_SQL_and_DataFrames.md#6-working-with-dataframes) |
| **External (unmanaged) table** | Table whose data lives at a user LOCATION; DROP keeps data | [SQL §7](02_Spark_SQL_and_DataFrames.md#8-spark-tables-databases-managed--external-tables) |
| **Federation** | Several NameNodes, each owning part of the namespace | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Global temp view** | Application-scoped view in the `global_temp` database | [SQL §7](02_Spark_SQL_and_DataFrames.md#7-dataframes--spark-sql) |
| **Lineage** | Chain of transformations that produced an RDD | [02](01_Spark_Core.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Managed table** | Table whose data + metadata Spark owns; DROP deletes data | [SQL §7](02_Spark_SQL_and_DataFrames.md#8-spark-tables-databases-managed--external-tables) |
| **Memory overhead** | Non-heap memory per executor (JVM internals, Python workers) | [Tuning §3](03_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| **Metastore** | Catalog database holding table metadata (e.g. Hive metastore) | [SQL §7](02_Spark_SQL_and_DataFrames.md#8-spark-tables-databases-managed--external-tables) |
| **Narrow / wide dependency** | Each output partition needs one / many input partitions | [04](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks) |
| **Off-heap memory** | Spark-managed memory outside the JVM heap; no GC | [Tuning §3](03_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| **Pair RDD** | RDD of (key, value) tuples | [05](01_Spark_Core.md#5-key-rdd-operations--pair-rdds) |
| **Parquet** | Columnar, compressed file format with embedded schema | [SQL §4](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **Partition** | A chunk of an RDD processed by one task | [06](01_Spark_Core.md#6-partitioning-parallelism-repartition--coalesce) |
| **Partitioner** | Decides which partition a key goes to (Hash / Range / custom) | [06](01_Spark_Core.md#6-partitioning-parallelism-repartition--coalesce) |
| **Pipelining** | Running several narrow transformations in one pass per record | [04](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks) |
| **Read modes** | PERMISSIVE / DROPMALFORMED / FAILFAST handling of bad records | [SQL §5](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **Resource Manager (RM)** | YARN master that schedules cluster resources | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **samplingRatio** | Fraction of rows used for schema inference | [SQL §5](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **Shuffle** | Redistributing data across the network between stages | [04](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks) |
| **spark.range** | Generates a one-column (`id`) DataFrame of numbers | [SQL §4](02_Spark_SQL_and_DataFrames.md#4-creating-dataframes-every-method-and-when-to-use-it) |
| **SparkSession** | Unified entry point (DataFrames, SQL, Hive, RDDs via sparkContext) | [SQL §3](02_Spark_SQL_and_DataFrames.md#3-sparksession--sparkconf) |
| **Speculative execution** | Running a backup copy of a slow task; the first to finish wins | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Stage** | Group of tasks that runs without a shuffle | [04](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks) |
| **Struct (nested) column** | A column containing named sub-fields, e.g. `fullname.firstname` | [SQL §5](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **StructType / StructField** | Classes used to define an explicit schema | [SQL §4](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas) |
| **Task** | Smallest unit of work: one partition in one stage | [04](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks) |
| **Temp view** | Session-scoped name for a DataFrame, queryable with SQL | [SQL §6](02_Spark_SQL_and_DataFrames.md#7-dataframes--spark-sql) |
| **Transformation** | Lazy operation that returns a new RDD | [02](01_Spark_Core.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Tungsten** | Spark's execution engine: binary memory format + code generation | [SQL §1](02_Spark_SQL_and_DataFrames.md#1-higher-level-apis-why-structure-matters) |
| **Uber mode** | Small MR job runs inside the AM's own container | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **Unified memory** | Heap region shared by execution and storage (spark.memory.fraction) | [Tuning §3](03_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |

[⬆ Back to contents](#contents)

---
