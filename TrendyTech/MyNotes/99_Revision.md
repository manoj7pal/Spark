# 99 · Revision: Cheat Sheet, Interview Questions & Glossary

> [📒 Index](README.md) · ← [07 · Performance Tuning](07_Performance_Tuning.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Quick revision before an interview or exam. Every row links back to the section where the topic is explained. For full spoken answers, see the 🎤 *Interview explanation* at the end of every sub-section and the whole-topic answer at the end of each section of the documents listed in the [index](README.md).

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
| Initial read partitions | ① read size = bytes + files × 4 MB → ② core share = max(4 MB, read size / cores) → ③ partition size = min(128 MB, share) → ④ partitions ≈ read size / partition size |
| One big splittable file | partitions ≈ max(size / 128 MB, cores) |
| Execution waves | ⌈partitions / cores⌉; e.g. 81 partitions on 20 cores = 5 waves |
| Execution memory per task (21 GB, 5-core executor) | (21 GB − 300 MB) × 0.6 × 0.5 / 5 ≈ 1.2 GB (more if storage is unused) |
| Output files | one per partition (per partition folder); bucketed: tasks × buckets |
| Bucket of a value | `pmod(murmur3_hash(col), numBuckets)` |
| "Storage Memory" in the Executors tab (1 GB executor) | ≈ (910 − 300) MiB × 0.6 ≈ **366 MiB** = the whole unified pool |
| DataFrame shuffle partitions | **200** by default (`spark.sql.shuffle.partitions`); AQE may coalesce |
| `distinct().count()` on 9 partitions | 9 → 200 → 1 tasks |
| Window frame for a running total | `rowsBetween(Window.unboundedPreceding, Window.currentRow)` |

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
16. Assign the cached DataFrame to a variable (`cached_df = df...cache()`) and **build later queries on it**, so the cache is always matched.
17. After files change outside Spark, run **`REFRESH TABLE`**; never delete table folders by hand (stale metastore entries).
18. Import functions as `from pyspark.sql import functions as F` so `F.sum` / `F.max` never clash with Python built-ins.
19. **State the window frame explicitly** (`rowsBetween`) for running totals; use `row_number()` + filter for top-N and latest-per-key.
20. Pass the value list to **`pivot(col, values)`**: no extra distinct-values job and a fixed column order.
21. Write **Parquet**; avoid gzip/snappy-compressed CSV for big data (not splittable → one task per file).
22. `partitionBy` low-cardinality, frequently filtered columns; **repartition by the partition column** before writing.
23. `bucketBy` high-cardinality keys that are **joined repeatedly**, with the same bucket count on both tables.
24. Aim for **~128 MB output files**: estimate size, `repartition(n)`, check with `hadoop fs -du -h`.
25. Keep resource settings **out of the code**; pass them with `spark-submit`. Cap `maxExecutors` with dynamic allocation.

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
| Is my query using the cache? | `df.explain()` → `InMemoryTableScan`; Storage tab; `PROCESS_LOCAL` tasks |
| Is a table cached? | `spark.catalog.isCached("db.t")` |
| Table shows old data after a file change | `spark.sql("refresh table db.t")` |
| Does a table exist? | `spark.catalog.tableExists("db.t")` (3.3+) |
| How many cores does my app have? | `spark.sparkContext.defaultParallelism` |
| Did partition pruning happen? | `df.explain()` → `PartitionFilters: [...]` in the FileScan line |
| Is the bucketed scan used? | `explain()` → `Bucketed: true`, `SelectedBucketsCount` |
| Which config value won? | `spark-submit --verbose` |
| Real size on disk | `hadoop fs -du -h <path>` |

### ⚠️ My notes vs reality (all corrections in one place)

| My handwritten note | More accurate | File |
|---|---|---|
| Checkpointing every 30 s | Every **1 hour** or **1M transactions** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| Hadoop 3 allows multiple **active** NNs | Multiple **standby**; several active only via **Federation** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| DN dead after 10 missed heartbeats | Default timeout about **10.5 min** | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| Speculative execution = "delegation" | A **duplicate** runs in parallel; the first to finish wins | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| MR reducers default 0 | Default **1**; 0 is a deliberate choice | [MapReduce](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| Spark rearranges RDD steps = predicate push-down | RDD: **pipelining**. Push-down = **DataFrame Catalyst** feature | [RDD Fundamentals](01_Spark_Core_and_RDDs.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| Not enough memory → caching skipped | Only partitions that **don't fit** are skipped and recomputed | [Caching](01_Spark_Core_and_RDDs.md#6-caching--persistence) |
| `a.value(id)` for broadcast | `bc.value[id]`; `.value` is a property | [Shared Variables](01_Spark_Core_and_RDDs.md#7-shared-variables-broadcast--accumulators) |
| `spark.read` and `inferSchema` are actions | Reading is lazy, but schema discovery **launches jobs** at read time | [Reading data](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| Datasets are slow because of the Java serializer | Datasets use **Encoders**; the cost is deserializing rows for **typed lambdas** | [RDD vs DF vs DS](03_DataFrames_and_Spark_SQL.md#2-rdd-vs-dataframe-vs-dataset) |
| Global temp views are visible across applications | Visible across **sessions in the same application** (`global_temp`) | [DF ↔ SQL](03_DataFrames_and_Spark_SQL.md#5-dataframes--spark-sql) |
| Update/Delete don't work in open-source Spark | True for plain tables; **Delta Lake / Iceberg** enable them, in OSS too | [Spark tables](06_Tables_Catalog_and_Caching.md#1-spark-tables-databases-managed--external-tables) |
| Overhead = off-heap memory; total = executor.memory + offHeap | **Overhead ≠ off-heap**. Container = memory + overhead (+ off-heap if enabled) | [Executor memory](07_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| Overhead = max(384 MB, 7%) | Current default is **10%** | [Executor sizing](07_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced) |
| `spark.read()` returns a DataFrame | `spark.read` returns a **DataFrameReader**; `.load()` / `.csv()` return the DataFrame | [Creating DataFrames](03_DataFrames_and_Spark_SQL.md#4-creating-dataframes-every-method-and-when-to-use-it) |
| Without `enableHiveSupport()`, metadata is in memory "for that session" | In-memory catalog lives for the **application** (shared by its sessions) | [SparkSession](03_DataFrames_and_Spark_SQL.md#34-why-sparksession-when-sparkcontext-already-existed) |
| Date format `mm-dd-yyyy` | `mm` = minutes; month is **`MM`** → `MM-dd-yyyy` | [Dates](04_Reading_and_Writing_Data.md#18-handling-dates) |
| `persist()` is eager if the result isn't assigned to a variable | Always **lazy**; a notebook displaying the DataFrame runs a small job that caches the first partition | [Caching](06_Tables_Catalog_and_Caching.md#34-cache-is-lazy-and-caches-only-what-an-action-touched-) |
| `StorageLevel(T,T,F,T,1)` = MEMORY_AND_DISK; MEMORY_AND_DISK_SER exists | PySpark: (T,T,F,T,1) = **MEMORY_AND_DISK_DESER**; (T,T,F,F,1) = MEMORY_AND_DISK; **no `_SER` constants** in PySpark 3 | [persist](06_Tables_Catalog_and_Caching.md#38-persist-and-storagelevels-five-flags-) |
| Two refreshes are needed (table, then cache) | **One** `REFRESH TABLE` (= `catalog.refreshTable`) invalidates metadata **and** cache | [Stale caches](06_Tables_Catalog_and_Caching.md#37-stale-caches-invalidation-and-refresh-table-) |
| The Application Master is the driver | Only in **cluster mode**; in client mode the driver is on the gateway and the AM just requests executors | [YARN](02_Spark_on_a_Cluster.md#21-yarns-moving-parts-who-does-what-) |
| Uber mode is part of Spark on YARN | A **MapReduce** optimization; Spark always runs driver + executors (use local mode for tiny work) | [Uber mode](02_Spark_on_a_Cluster.md#22-uber-mode-a-mapreduce-idea-worth-knowing) |
| Dynamic allocation starts 2 executors for every job | The minimum applies per **application**; executors persist across its jobs | [Monitoring](02_Spark_on_a_Cluster.md#31-watching-your-application-resource-manager-ui-spark-ui--history-server) |
| FAQ: `column()` isn't supported in PySpark 3 | `column()` exists (alias of `col()`); the TypeError means the name was **overwritten** by a string | [Columns](05_Transforming_Data.md#17-five-ways-to-refer-to-a-column-) |
| FAQ: 366.3 MiB = ~30% of heap reserved for storage | It's the **whole unified pool** (execution + storage) of a 1 GB executor | [Executor memory](07_Performance_Tuning.md#31-whats-inside-an-executor-container) |
| spark-submit overcomes static allocation's idle resources | `spark-submit` is just a launcher; **dynamic allocation** removes idle resources | [Allocation](02_Spark_on_a_Cluster.md#41-static-vs-dynamic-resource-allocation-) |
| Bucket = id % numBuckets (e.g. 9 % 4) | Spark uses **`pmod(murmur3_hash(col), n)`**; id 10 → bucket 1, not 2 | [bucketBy](04_Reading_and_Writing_Data.md#27-bucketby-a-fixed-number-of-hash-buckets-) |
| Bucketing needs a managed table | Needs **`saveAsTable`**; the table can be external (`option("path")`) | [bucketBy](04_Reading_and_Writing_Data.md#27-bucketby-a-fixed-number-of-hash-buckets-) |
| Filtering a bucketed column scans only one file | Spark 3.1+ default `autoBucketedScan` disables it for plain filters; joins still benefit | [Bucket benefits](04_Reading_and_Writing_Data.md#28-what-bucketing-buys-you-joins-and-bucket-pruning-) |
| Bucketing speeds up reads by partition pruning | That's **bucket** pruning (files), not partition pruning (folders) | [Bucket benefits](04_Reading_and_Writing_Data.md#28-what-bucketing-buys-you-joins-and-bucket-pruning-) |
| Partition > 1.2 GB per core → OOM; only 30% for execution | Execution can borrow from storage, and operators **spill** first; OOMs come from skew, huge rows, UDFs, collects | [Memory per task](07_Performance_Tuning.md#44-how-much-memory-does-each-task-get-) |
| `spark.sql.maxPartitionBytes` | **`spark.sql.files.maxPartitionBytes`**; a ceiling, not a target | [Initial partitions](07_Performance_Tuning.md#52-the-calculation-in-four-steps-) |
| FAQ: +4 MB comes from Hadoop CombineFileInputFormat | It's Spark's **`openCostInBytes`**, the estimated cost of opening a file | [Many files](07_Performance_Tuning.md#55-many-files-the-open-cost-decides-) |
| FAQ: defaultParallelism isn't used; Spark doesn't merge small files on read | Parallelism is step ② of the calculation, and small files **are** packed together | [Many files](07_Performance_Tuning.md#55-many-files-the-open-cost-decides-) |
| FAQ: each HDFS block becomes a DataFrame partition; cores don't matter | That's the **RDD** rule. DataFrame reads use the 4-step calculation, where cores matter | [Initial partitions](07_Performance_Tuning.md#52-the-calculation-in-four-steps-) |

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

### Weeks 7–8: Catalog, caching, YARN, aggregations & windows

<details><summary><b>What does the Spark catalog store?</b></summary>

Metadata only: databases, tables, views and functions with their schemas, types, formats and locations. Data stays in files. The analyzer resolves names against it, so bad names fail early with `AnalysisException`. Persistent with Hive support (Hive metastore / Glue), in-memory otherwise.
</details>

<details><summary><b>Why do we need cache if Spark is in-memory?</b></summary>

Spark computes in memory but doesn't keep results; every action re-reads the source and replays the transformations. Caching keeps reused DataFrames in executor memory (and local disk).
</details>

<details><summary><b>Default storage level for RDD vs DataFrame cache?</b></summary>

RDD: memory only. DataFrame / table: memory and disk, deserialized (`MEMORY_AND_DISK_DESER`).
</details>

<details><summary><b>Is caching lazy?</b></summary>

DataFrame `cache()` / `persist()`: yes, only partitions an action computes are stored (`head()` may cache 1 of 9). SQL `CACHE TABLE`: eager, unless `CACHE LAZY TABLE`.
</details>

<details><summary><b>Why didn't my second query use the cache?</b></summary>

Spark matches **analyzed** logical plans. select→filter and filter→select differ even with the same result. Build queries on the cached DataFrame variable.
</details>

<details><summary><b>Files were added to an external table's folder; the count didn't change. Why?</b></summary>

Spark didn't see the change (only Spark `INSERT`s invalidate the cache automatically). Run `REFRESH TABLE`; the cache refills lazily.
</details>

<details><summary><b>What are the five StorageLevel arguments?</b></summary>

useDisk, useMemory, useOffHeap, deserialized, replication. E.g. `StorageLevel(True, False, False, False, 1)` = `DISK_ONLY`.
</details>

<details><summary><b>PROCESS_LOCAL vs NODE_LOCAL?</b></summary>

PROCESS_LOCAL: data is in the executor's own memory (e.g. cached), the best locality. NODE_LOCAL: data is on the same machine (an HDFS block or another process), read without the network.
</details>

<details><summary><b>Simple vs grouping vs window aggregation?</b></summary>

Simple: one row for the whole DataFrame. Grouping: one row per group (`groupBy().agg()`). Window: every input row kept, plus a computed column (`over(Window...)`).
</details>

<details><summary><b>rank vs dense_rank vs row_number?</b></summary>

Ties 100,100,100,99: rank 1,1,1,4 · dense_rank 1,1,1,2 · row_number 1,2,3,4.
</details>

<details><summary><b>How do you compute a running total per group?</b></summary>

`sum(x).over(Window.partitionBy(g).orderBy(t).rowsBetween(Window.unboundedPreceding, Window.currentRow))`. State the frame: the default RANGE frame gives tied rows the same total.
</details>

<details><summary><b>How do you get the top record per group?</b></summary>

`row_number()` over `partitionBy(group).orderBy(desc(metric))`, then filter `rn == 1` (or `<= N`).
</details>

<details><summary><b>What do lead and lag do?</b></summary>

`lag` reads the previous row's value, `lead` the next one, within the window's partition and order; null at the edges unless a default is given.
</details>

<details><summary><b>Why pass a list of values to pivot?</b></summary>

It avoids an extra job to find distinct values and fixes the column order; values must match the data exactly or they become all-null columns.
</details>

<details><summary><b>Explain YARN's components.</b></summary>

Resource Manager (cluster-wide scheduler), Node Manager per worker (launches/monitors containers), one Application Master per app (requests containers, uses NameNode block locations for data locality).
</details>

### Week 9: Writing data, partitions & spark-submit

<details><summary><b>What are the save modes, and which is the default?</b></summary>

errorIfExists (default, fails if the path exists), overwrite, append, ignore (silently does nothing).
</details>

<details><summary><b>Partitioning vs bucketing?</b></summary>

Partitioning = one folder per value, for low-cardinality filter columns (partition pruning). Bucketing = a fixed number of hash files per partition, for high-cardinality keys; mainly shuffle-free joins.
</details>

<details><summary><b>Why does each partition folder contain 9 files?</b></summary>

Each of the DataFrame's 9 partitions writes its rows for that value into its own file. Repartition by the partition column first for one file per folder.
</details>

<details><summary><b>Do I need the first-level partition key in my filter to get pruning?</b></summary>

No. Every partition is registered with all its values, so a filter on any partition column prunes. Adding the first key reduces partition checks and ambiguity.
</details>

<details><summary><b>How does Spark assign a row to a bucket?</b></summary>

`pmod(murmur3_hash(col), numBuckets)`. Same value → same bucket. Needs `saveAsTable`; managed or external.
</details>

<details><summary><b>When does bucketing avoid a shuffle?</b></summary>

When both join sides are bucketed on the join key with the same bucket count: bucket i joins bucket i with no Exchange.
</details>

<details><summary><b>How does Spark decide the initial partitions of a file read?</b></summary>

read size = bytes + files × 4 MB; core share = max(4 MB, read size / cores); partition size = min(128 MB, share); partitions ≈ read size / partition size.
</details>

<details><summary><b>1.1 GB file: how many partitions on 2 cores, and on 16?</b></summary>

2 cores: min(128, 550) = 128 MB → 9. 16 cores: min(128, 70) = 70 MB → 16.
</details>

<details><summary><b>Why is my gzip CSV read by one task?</b></summary>

gzip (and snappy) CSV isn't splittable, so one file = one partition. Use Parquet, or bzip2 for text.
</details>

<details><summary><b>100 MB in 1,000 files on 2 cores: how many partitions?</b></summary>

(100 + 1,000 × 4) / 128 ≈ 32, each holding only ~3.2 MB: the small-files problem.
</details>

<details><summary><b>81 partitions on 20 cores: how does the stage run?</b></summary>

5 waves: four of 20 tasks, then 1 task with 19 cores idle. Aim for 2–3 tasks per core.
</details>

<details><summary><b>Static vs dynamic allocation?</b></summary>

Static: fixed executors for the whole app. Dynamic: scales between min and max (1 s backlog → request, 60 s idle → release); needs an external shuffle service or shuffle tracking.
</details>

<details><summary><b>What is spark-submit and what's the config precedence?</b></summary>

The launcher for applications on a cluster (master, deploy mode, resources, dependencies). Precedence: code > spark-submit > spark-defaults.conf.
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
| **Accumulator** | Shared variable that executors add to and the driver reads | [Core §7](01_Spark_Core_and_RDDs.md#7-shared-variables-broadcast--accumulators) |
| **Action** | Operation that triggers execution and returns a result | [Core §2](01_Spark_Core_and_RDDs.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Application Master (AM)** | One per YARN app; negotiates containers and monitors tasks | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **autoBucketedScan** | Spark 3.1+ rule that turns off bucketed scans when no join/aggregation benefits | [Read/Write §2.8](04_Reading_and_Writing_Data.md#28-what-bucketing-buys-you-joins-and-bucket-pruning-) |
| **Broadcast variable** | Read-only data cached once per executor | [Core §7](01_Spark_Core_and_RDDs.md#7-shared-variables-broadcast--accumulators) |
| **Bucket pruning** | Reading only the bucket file(s) a filter value hashes to | [Read/Write §2.8](04_Reading_and_Writing_Data.md#28-what-bucketing-buys-you-joins-and-bucket-pruning-) |
| **Bucketing (bucketBy)** | Hashing rows into a fixed number of bucket files; via saveAsTable | [Read/Write §2.7](04_Reading_and_Writing_Data.md#27-bucketby-a-fixed-number-of-hash-buckets-) |
| **CACHE TABLE / CACHE LAZY TABLE** | SQL caching of a table: eager by default, lazy with `LAZY` | [Tables §3.6](06_Tables_Catalog_and_Caching.md#36-caching-spark-tables-with-sql) |
| **Capacity Scheduler** | YARN scheduler that splits cluster capacity into queues (e.g. 60% / 40%) | [Cluster §2.1](02_Spark_on_a_Cluster.md#21-yarns-moving-parts-who-does-what-) |
| **Catalog (Spark catalog)** | Metadata registry of databases, tables, views, functions; never data | [Tables §2](06_Tables_Catalog_and_Caching.md#2-the-spark-catalog-metadata-about-your-tables) |
| **Catalyst optimizer** | Spark SQL's query optimizer: logical → optimized → physical plan | [DataFrames §1](03_DataFrames_and_Spark_SQL.md#1-higher-level-apis-why-structure-matters) |
| **Checkpointing (HDFS)** | Merging FsImage + Edit Logs into a new FsImage | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **collect_list / collect_set** | Aggregate values into an array, with / without duplicates | [Transform §2.4](05_Transforming_Data.md#24-the-aggregate-function-toolbox) |
| **Combiner** | Local reduce on the mapper side before the shuffle | [MR](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| **Container** | A YARN bundle of CPU + memory | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **DAG** | Directed Acyclic Graph: Spark's execution plan | [Core §2](01_Spark_Core_and_RDDs.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Data locality** | Running computation where the data is stored | [MR](00_Foundations.md#4-mapreduce--and-why-it-was-replaced) |
| **DataFrame** | Distributed table of rows with a schema; = Dataset[Row] | [DataFrames §2](03_DataFrames_and_Spark_SQL.md#2-rdd-vs-dataframe-vs-dataset) |
| **DataFrameReader** | Builder returned by `spark.read`; `.load()` produces the DataFrame | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **DataFrameWriter** | Builder returned by `df.write`: format, mode, options, save/saveAsTable | [Read/Write §2.2](04_Reading_and_Writing_Data.md#22-the-dataframewriter-formats-and-paths) |
| **Dataset** | Strongly typed structured collection (Scala/Java) | [DataFrames §2](03_DataFrames_and_Spark_SQL.md#2-rdd-vs-dataframe-vs-dataset) |
| **defaultParallelism** | Cores available to the application; used in read partitioning | [Tuning §4.1](07_Performance_Tuning.md#41-partition-task-core-three-different-things-) |
| **dense_rank** | Ranking with ties sharing a rank and no gaps (1,1,2) | [Transform §3.5](05_Transforming_Data.md#35-rank-dense_rank-row_number-) |
| **Driver** | Process that plans, schedules and monitors a Spark app | [Cluster §1](02_Spark_on_a_Cluster.md#1-spark-architecture--deploy-modes) |
| **dropDuplicates** | Removes duplicate rows, optionally on a subset of columns | [Transform §1](05_Transforming_Data.md#1-working-with-dataframes) |
| **Dynamic allocation** | Spark adds/removes executors between min and max with the workload | [Cluster §3.1](02_Spark_on_a_Cluster.md#31-watching-your-application-resource-manager-ui-spark-ui--history-server) |
| **Edge / Gateway node** | Secure, client-facing entry point to the cluster | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Execution wave** | One round of tasks running on all cores at once | [Tuning §4.3](07_Performance_Tuning.md#43-execution-waves-) |
| **Executor** | Process on a worker that runs tasks and caches data; private to one app | [Cluster §1](02_Spark_on_a_Cluster.md#1-spark-architecture--deploy-modes) |
| **expr / selectExpr** | Use SQL expression strings as columns / in a projection | [Transform §1](05_Transforming_Data.md#1-working-with-dataframes) |
| **External (unmanaged) table** | Table whose data lives at a user LOCATION; DROP keeps data | [Tables §1](06_Tables_Catalog_and_Caching.md#1-spark-tables-databases-managed--external-tables) |
| **Federation** | Several NameNodes, each owning part of the namespace | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Global temp view** | Application-scoped view in the `global_temp` database | [DataFrames §5](03_DataFrames_and_Spark_SQL.md#5-dataframes--spark-sql) |
| **History Server** | Rebuilds the Spark UI of finished applications from event logs | [Cluster §3.1](02_Spark_on_a_Cluster.md#31-watching-your-application-resource-manager-ui-spark-ui--history-server) |
| **InMemoryTableScan** | Plan operator showing a query reads from the cache | [Tables §3.4](06_Tables_Catalog_and_Caching.md#34-cache-is-lazy-and-caches-only-what-an-action-touched-) |
| **lead / lag** | Window functions reading the next / previous row's value | [Transform §3.7](05_Transforming_Data.md#37-lead-and-lag-compare-with-the-next-or-previous-row-) |
| **Lineage** | Chain of transformations that produced an RDD | [Core §2](01_Spark_Core_and_RDDs.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Managed table** | Table whose data + metadata Spark owns; DROP deletes data | [Tables §1](06_Tables_Catalog_and_Caching.md#1-spark-tables-databases-managed--external-tables) |
| **maxPartitionBytes** | `spark.sql.files.maxPartitionBytes`: largest read partition (128 MB) | [Tuning §5.2](07_Performance_Tuning.md#52-the-calculation-in-four-steps-) |
| **maxSplitBytes** | Partition size Spark computes for a file read | [Tuning §5.2](07_Performance_Tuning.md#52-the-calculation-in-four-steps-) |
| **Memory overhead** | Non-heap memory per executor (JVM internals, Python workers) | [Tuning §3](07_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| **Metastore** | Catalog database holding table metadata (e.g. Hive metastore) | [Tables §1](06_Tables_Catalog_and_Caching.md#1-spark-tables-databases-managed--external-tables) |
| **Narrow / wide dependency** | Each output partition needs one / many input partitions | [Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks) |
| **Node Manager (NM)** | YARN worker daemon that launches and monitors containers | [Cluster §2.1](02_Spark_on_a_Cluster.md#21-yarns-moving-parts-who-does-what-) |
| **Off-heap memory** | Spark-managed memory outside the JVM heap; no GC | [Tuning §3](07_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| **openCostInBytes** | Estimated cost of opening a file (4 MB), added per file when packing | [Tuning §5.5](07_Performance_Tuning.md#55-many-files-the-open-cost-decides-) |
| **Pair RDD** | RDD of (key, value) tuples | [Core §4](01_Spark_Core_and_RDDs.md#4-key-rdd-operations--pair-rdds) |
| **Parquet** | Columnar, compressed file format with embedded schema | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **Partition** | A chunk of an RDD processed by one task | [Core §5](01_Spark_Core_and_RDDs.md#5-partitioning-parallelism-repartition--coalesce) |
| **Partition pruning** | Reading only the partition folders that match a filter | [Read/Write §2.5](04_Reading_and_Writing_Data.md#25-partition-pruning-) |
| **partitionBy** | Writer option creating one folder per value of a column | [Read/Write §2.4](04_Reading_and_Writing_Data.md#24-partitionby-one-folder-per-value-) |
| **Partitioner** | Decides which partition a key goes to (Hash / Range / custom) | [Core §5](01_Spark_Core_and_RDDs.md#5-partitioning-parallelism-repartition--coalesce) |
| **Pipelining** | Running several narrow transformations in one pass per record | [Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks) |
| **Pivot** | Turn distinct values of a column into separate columns (long → wide) | [Transform §4.3](05_Transforming_Data.md#43-pivot-tables-long-to-wide-) |
| **PROCESS_LOCAL / NODE_LOCAL** | Data locality: in the executor's memory / on the same machine | [Tables §3.4](06_Tables_Catalog_and_Caching.md#34-cache-is-lazy-and-caches-only-what-an-action-touched-) |
| **rank** | Ranking with ties sharing a rank and gaps after (1,1,3) | [Transform §3.5](05_Transforming_Data.md#35-rank-dense_rank-row_number-) |
| **Read modes** | PERMISSIVE / DROPMALFORMED / FAILFAST handling of bad records | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **REFRESH TABLE** | Invalidates a table's cached data and metadata after outside file changes | [Tables §3.7](06_Tables_Catalog_and_Caching.md#37-stale-caches-invalidation-and-refresh-table-) |
| **Resource Manager (RM)** | YARN master that schedules cluster resources | [YARN](00_Foundations.md#3-yarn--resource-management) |
| **row_number** | Unique sequential number per row within a window partition | [Transform §3.6](05_Transforming_Data.md#36-top-n-per-group-with-row_number-) |
| **samplingRatio** | Fraction of rows used for schema inference | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **Save mode** | Writer behaviour when the target exists: errorIfExists, overwrite, append, ignore | [Read/Write §2.3](04_Reading_and_Writing_Data.md#23-save-modes-) |
| **Shuffle** | Redistributing data across the network between stages | [Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks) |
| **spark.range** | Generates a one-column (`id`) DataFrame of numbers | [DataFrames §4](03_DataFrames_and_Spark_SQL.md#4-creating-dataframes-every-method-and-when-to-use-it) |
| **SparkSession** | Unified entry point (DataFrames, SQL, Hive, RDDs via sparkContext) | [DataFrames §3](03_DataFrames_and_Spark_SQL.md#3-sparksession--sparkconf) |
| **spark-submit** | Command-line launcher for Spark applications on a cluster | [Cluster §4.2](02_Spark_on_a_Cluster.md#42-spark-submit-launching-applications-on-a-cluster-) |
| **Speculative execution** | Running a backup copy of a slow task; the first to finish wins | [HDFS](00_Foundations.md#2-hdfs--distributed-storage) |
| **Splittable file** | A file several tasks can read in parallel (plain CSV, Parquet, bzip2; not gzip) | [Tuning §5.4](07_Performance_Tuning.md#54-files-that-cant-be-split-) |
| **Stage** | Group of tasks that runs without a shuffle | [Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks) |
| **Static allocation** | Fixed number of executors for the whole application | [Cluster §4.1](02_Spark_on_a_Cluster.md#41-static-vs-dynamic-resource-allocation-) |
| **StorageLevel** | persist() setting: disk, memory, off-heap, deserialized, replicas | [Tables §3.8](06_Tables_Catalog_and_Caching.md#38-persist-and-storagelevels-five-flags-) |
| **Struct (nested) column** | A column containing named sub-fields, e.g. `fullname.firstname` | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **StructType / StructField** | Classes used to define an explicit schema | [Read/Write §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas) |
| **Task** | Smallest unit of work: one partition in one stage | [Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks) |
| **Temp view** | Session-scoped name for a DataFrame, queryable with SQL | [DataFrames §5](03_DataFrames_and_Spark_SQL.md#5-dataframes--spark-sql) |
| **Transformation** | Lazy operation that returns a new RDD | [Core §2](01_Spark_Core_and_RDDs.md#2-rdd-fundamentals-lazy-evaluation-dag--lineage) |
| **Tungsten** | Spark's execution engine: binary memory format + code generation | [DataFrames §1](03_DataFrames_and_Spark_SQL.md#1-higher-level-apis-why-structure-matters) |
| **Uber mode** | MapReduce-on-YARN: a tiny job runs inside the AM's container (not a Spark feature) | [Cluster §2.2](02_Spark_on_a_Cluster.md#22-uber-mode-a-mapreduce-idea-worth-knowing) |
| **Unified memory** | Heap region shared by execution and storage (spark.memory.fraction) | [Tuning §3](07_Performance_Tuning.md#3-executor-memory-overhead--off-heap) |
| **Window frame** | Which rows around the current row a window function uses (ROWS / RANGE) | [Transform §3.4](05_Transforming_Data.md#34-the-default-frame-trap-range-vs-rows-) |
| **Window function** | Computes a value per row from related rows without collapsing them | [Transform §3](05_Transforming_Data.md#3-window-functions) |

[⬆ Back to contents](#contents)

---
