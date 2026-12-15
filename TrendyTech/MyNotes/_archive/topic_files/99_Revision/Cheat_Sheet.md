# 🧾 Cheat Sheet

> [Index](../README.md) · [Interview Questions →](Interview_Questions.md) · [Glossary →](Glossary.md)

![One-page summary](../assets/diagrams/29_cheat_sheet.png)
<sub>✏️ [edit](../assets/diagrams/29_cheat_sheet.excalidraw)</sub>

## Formulas to remember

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

## Best practices ⭐

1. **Filter early, shuffle late.**
2. `reduceByKey` / `aggregateByKey` **>** `groupByKey`.
3. **Broadcast** small lookup tables; use broadcast joins for small-to-big joins.
4. No `collect()` on big data; use `take()` or `saveAsTextFile()`.
5. **Cache** only what 2+ actions reuse; `unpersist()` afterwards.
6. `coalesce` to reduce partitions · `repartition` to increase or balance them.
7. Client mode for dev · cluster mode for prod.
8. In real projects prefer **DataFrames/SQL** (Catalyst optimizes them); RDDs for fine control.

## Debugging toolbox

| Want to… | Use |
|---|---|
| See an RDD's lineage | `print(rdd.toDebugString().decode())` |
| Keep the Spark UI (port 4040) alive | `from sys import stdin; stdin.readline()` |
| See finished apps | Spark **History Server** |
| Quieter logs | `sc.setLogLevel("ERROR")` |
| Check partitions | `rdd.getNumPartitions()` |

## ⚠️ My notes vs reality (all corrections in one place)

| My handwritten note | More accurate | File |
|---|---|---|
| Checkpointing every 30 s | Every **1 hour** or **1M transactions** | [HDFS](../00_Foundations/02_HDFS.md) |
| Hadoop 3 allows multiple **active** NNs | Multiple **standby**; several active only via **Federation** | [HDFS](../00_Foundations/02_HDFS.md) |
| DN dead after 10 missed heartbeats | Default timeout about **10.5 min** | [HDFS](../00_Foundations/02_HDFS.md) |
| Speculative execution = "delegation" | A **duplicate** runs in parallel; the first to finish wins | [HDFS](../00_Foundations/02_HDFS.md) |
| MR reducers default 0 | Default **1**; 0 is a deliberate choice | [MapReduce](../00_Foundations/04_MapReduce.md) |
| Spark rearranges RDD steps = predicate push-down | RDD: **pipelining**. Push-down = **DataFrame Catalyst** feature | [RDD Fundamentals](../01_Spark_Core/02_RDD_Fundamentals.md) |
| Not enough memory → caching skipped | Only partitions that **don't fit** are skipped and recomputed | [Caching](../01_Spark_Core/07_Caching_and_Persistence.md) |
| `a.value(id)` for broadcast | `bc.value[id]`; `.value` is a property | [Shared Variables](../01_Spark_Core/08_Shared_Variables.md) |
