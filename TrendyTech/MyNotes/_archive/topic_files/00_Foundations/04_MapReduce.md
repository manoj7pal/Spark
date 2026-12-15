# 04 · MapReduce – and why it was replaced

> **Course:** Week 3 · [← Prev](03_YARN.md) · [Index](../README.md) · [Next → Spark Introduction](../01_Spark_Core/01_Spark_Introduction.md)

**In one line:** MapReduce processes data in parallel with **map → shuffle/sort → reduce**, but it writes to **disk** between every job, and that's exactly what Spark fixes.

> Why learn this for Spark: shuffle, partitioner, combiner and data locality are the **same ideas** inside Spark. `reduceByKey` is basically "MapReduce with a combiner".

---

## 1. Principle of data locality ⭐

> **Move the code to the data, not the data to the code.**

A mapper runs on each DataNode that holds a block of the input. Shipping KBs of code is far cheaper than shipping GBs of data.

## 2. The full flow ⭐

![MapReduce flow](../assets/diagrams/10_mapreduce_flow.png)
<sub>✏️ [edit](../assets/diagrams/10_mapreduce_flow.excalidraw)</sub>

| Step | Does what |
|---|---|
| **Map** | Applies logic per record. Gives **parallelism** |
| **Partition** | Chooses the reducer for each key, via a **consistent** hash (`hash(key) % reducers`) |
| **Combiner** | Optional **local reduce** on the mapper node → less network traffic |
| **Shuffle** | Moves mapper output over the **network** to the reducers |
| **Sort** | Groups the same keys together on the reducer |
| **Reduce** | Final aggregation → output in HDFS (`_SUCCESS` + `part-r-00000`) |

## 3. Counting mappers & reducers ⭐

| Quantity | Equals |
|---|---|
| Mappers | No. of **blocks** (input splits) |
| Mappers in parallel | Up to the no. of **nodes / containers** |
| Reducers | **You decide**. Default = **1** |
| Partitions | No. of **reducers** |

> ⚠️ **Correction:** my notes say reducers default to 0. The default is **1**. Setting **0** is a deliberate choice for jobs that need no aggregation (e.g. a filter); then shuffle and sort are **skipped** and the mapper output is the final output.

If the reducer is a bottleneck, first push more work to the mappers (they run in parallel), then add reducers.

## 4. Combiner: use with caution ⚠️

A combiner is safe only if the function is **associative** `(A+B)+C = A+(B+C)` **and commutative** `A+B = B+A`.

| Operation | Safe? |
|---|---|
| sum, count, max, min | ✅ |
| average | ❌ `avg(avg(1,2), avg(3)) = 2.25`, but `avg(1,2,3) = 2` |

> 💡 **Fix for average:** emit `(sum, count)` pairs and divide only in the reducer. Spark computes averages the same way internally.

## 5. Why Spark replaced MapReduce

1. **Slow:** every job reads from and writes to **disk**.
2. **Hard to code:** many lines of Java even for a word count.
3. **Batch only**, no interactive mode, and you must force every problem into map → reduce.

![MR vs Spark disk I/O](../assets/diagrams/11_mr_vs_spark_io.png)
<sub>✏️ [edit](../assets/diagrams/11_mr_vs_spark_io.excalidraw)</sub>

## ✅ Key takeaways
- Map gives **parallelism**; reduce gives **aggregation**; the shuffle in between is the expensive part.
- Combiners (and Spark's `reduceByKey`) need associative + commutative functions.
- A chain of n MR jobs means **2n** disk I/Os; Spark keeps intermediate data in **memory**.
