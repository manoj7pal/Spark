# 06 · Partitioning: parallelism, `repartition()` & `coalesce()`

> **Course:** Week 4 · **Book:** Ch 13 "Advanced RDDs" (coalesce, repartition, custom partitioning), Ch 19 "Performance Tuning" · [← Prev](05_RDD_Operations.md) · [Index](../README.md) · [Next → Caching](07_Caching_and_Persistence.md)

**In one line:** partitions = units of parallelism. Use **`repartition`** to increase or balance them (full shuffle), and **`coalesce`** to reduce them cheaply (no full shuffle).

---

## 1. How many partitions do I have?

| Function | Meaning |
|---|---|
| `sc.defaultParallelism` | Default partition count for `parallelize()`; usually = **total cores** in the cluster |
| `sc.defaultMinPartitions` | Minimum for `textFile()` = `min(defaultParallelism, 2)`, so **usually 2** |
| `rdd.getNumPartitions()` | Partitions in this RDD |

**Example:** a 1 GB HDFS file → 1024 / 128 = **8 blocks → 8 partitions**. A 50 MB file is 1 block, but you'll see **2 partitions** because of `defaultMinPartitions`.
💡 Split size depends on the filesystem: **HDFS = 128 MB**, **local FS = 32 MB**.

## 2. `repartition()` vs `coalesce()` ⭐

![repartition vs coalesce](../assets/diagrams/24_repartition_vs_coalesce.png)
<sub>✏️ [edit](../assets/diagrams/24_repartition_vs_coalesce.excalidraw)</sub>

| | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| Direction | Increase **or** decrease | **Decrease** only |
| Shuffle | **Full** shuffle → **wide** | Merges partitions on the **same executor** → **narrow** |
| Result | **Even** partition sizes | Possibly **uneven** |
| Goal | Balance / increase parallelism, fix skew | Shrink cheaply (e.g. before writing) |
| `coalesce(n, shuffle=True)` | — | Behaves like `repartition` → wide |

**When to use which**
- A heavy `filter` left 1000 tiny partitions → **`coalesce(50)`** before writing, to avoid thousands of small files.
- Too few or skewed partitions, cluster under-used → **`repartition(200)`**.

> 📘 **Book insight (Ch 13), custom partitioning:** for pair RDDs Spark provides a **HashPartitioner** (keys spread by hash, the default for shuffles) and a **RangePartitioner** (keys split into sorted ranges, used by `sortByKey`). You can also write a **custom partitioner**, e.g. to give a few very "hot" keys partitions of their own. The book calls this one of the main reasons to still use RDDs: it gives control over **data skew** that the structured APIs don't expose as directly.

> 📘 **Book insight (Ch 13):** if you need to repartition **and** sort, use `repartitionAndSortWithinPartitions()`. It does both in one shuffle instead of two.

## ✅ Key takeaways
- HDFS blocks decide the starting partition count (minimum 2 for `textFile`).
- `repartition` = full shuffle, even sizes · `coalesce` = local merge, cheap, decrease only.
- Aim for roughly **2–3 tasks per core**; fix skew with `repartition` or a custom partitioner.
