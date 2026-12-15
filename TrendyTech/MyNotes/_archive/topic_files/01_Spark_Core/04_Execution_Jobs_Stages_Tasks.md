# 04 · Execution: Narrow/Wide, Jobs, Stages & Tasks

> **Course:** Week 4 · **Book:** Ch 2 (transformations), Ch 15 "How Spark Runs on a Cluster" (stages, tasks, pipelining, shuffle persistence) · [← Prev](03_Spark_Architecture.md) · [Index](../README.md) · [Next → RDD Operations](05_RDD_Operations.md)

**In one line:** every **action** becomes a **job**; each job is cut into **stages** at every **shuffle**; each stage runs **one task per partition**.

---

## 1. Narrow vs Wide transformations ⭐

![Narrow vs wide](../assets/diagrams/20_narrow_vs_wide.png)
<sub>✏️ [edit](../assets/diagrams/20_narrow_vs_wide.excalidraw)</sub>

| | Narrow | Wide |
|---|---|---|
| Each output partition needs | **One** input partition | **Many** input partitions |
| Shuffle | ❌ None | ✅ Yes (network + disk), so **expensive** |
| Examples | `map, filter, flatMap, union, sample, coalesce` | `reduceByKey, groupByKey, join, distinct, repartition, sortByKey` |

> 📘 **Book insight (Ch 2):** the book uses the terms **narrow dependencies** and **wide dependencies**. With narrow ones Spark **pipelines** automatically: several maps and filters run together **in memory** in one pass. A shuffle, on the other hand, writes its results **to disk**.

> ⚠️ Some lists put `distinct()` under narrow, but it **does** shuffle (all copies of a value must meet in one place). Treat it as **wide**.

**Golden rules** ⭐
1. **Minimize shuffles** = minimize wide transformations.
2. **Filter early, shuffle late**: shrink the data with `filter`/`map` before any wide step.
3. For lookups, use a **broadcast variable** instead of a join (see [Shared Variables](08_Shared_Variables.md)).

## 2. Job → Stage → Task ⭐⭐

![Job stage task](../assets/diagrams/21_job_stage_task.png)
<sub>✏️ [edit](../assets/diagrams/21_job_stage_task.excalidraw)</sub>

| Concept | Formula (memorize!) |
|---|---|
| **Jobs** | = number of **actions** |
| **Stages** | = number of **wide transformations + 1** (for a simple chain) |
| **Tasks** | = number of **partitions** (in each stage) |
| **Shuffles** | = stages − 1 |

> 💡 Some actions launch hidden extra jobs. For example `sortBy`/`sortByKey` first run a quick **sampling job** to decide range boundaries, so you may see one more job in the UI than expected.

## 3. Stages in detail

![Word count stages](../assets/diagrams/22_stages_wordcount.png)
<sub>✏️ [edit](../assets/diagrams/22_stages_wordcount.excalidraw)</sub>

- A **stage** = a group of tasks that can run **without a shuffle**. Spark cuts the DAG at every **shuffle boundary**.
- **ShuffleMapStage**: the narrow work before a shuffle. Its output is written to local disk as **shuffle files** (in DataFrame plans this appears as an `Exchange`).
- **ResultStage**: reads the shuffled data and produces the final result.
- Stages run **one after another**; tasks **within** a stage run **in parallel**.

> 📘 **Book insight (Ch 15), shuffle persistence:** because shuffle files stay on disk, if you run **another action** on the same data, Spark **reuses** them instead of redoing the earlier stages. In the Spark UI those stages show as **"skipped"**. This automatic reuse is *not* the same as caching (see [Caching](07_Caching_and_Persistence.md)).

> 📘 **Book insight (Ch 15, 19), how many partitions?** A common rule of thumb is **2–3 tasks per CPU core** in the cluster. Too few partitions leaves cores idle; far too many adds scheduling overhead and tiny files.

## ✅ Key takeaways
- Narrow = no shuffle, pipelined in memory · Wide = shuffle to disk + a new stage.
- **Jobs = actions · Stages = wide + 1 · Tasks = partitions.**
- Shuffle files are reused automatically across actions ("skipped stages").
