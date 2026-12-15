# 05 · Key RDD Operations & Pair RDDs

> **Course:** Week 4 · **Book:** Ch 12 "Resilient Distributed Datasets", Ch 13 "Advanced RDDs" (key-value aggregations) · [← Prev](04_Execution_Jobs_Stages_Tasks.md) · [Index](../README.md) · [Next → Partitioning](06_Partitioning.md)

**In one line:** know which operations **shuffle**, which return to the **driver**, and always prefer **`reduceByKey`** over **`groupByKey`**.

---

## 1. Word count, the "hello world"

```python
rdd    = spark.sparkContext.textFile("/data/input.txt")    # Stage 1 begins
words  = rdd.flatMap(lambda line: line.split(" "))         # narrow
pairs  = words.map(lambda w: (w.lower(), 1))               # narrow → pair RDD
counts = pairs.reduceByKey(lambda x, y: x + y)             # WIDE → Stage 2
counts.saveAsTextFile("/data/output")                      # ACTION → Job 1
```

## 2. `parallelize()`: test logic on small data

```python
nums = sc.parallelize(range(1, 11), numSlices=4)   # any Python iterable
nums.getNumPartitions()                            # → 4
```
🏭 **Industry practice:** develop on a small `parallelize()` sample, then swap in `textFile(...)` for the real TB-scale data.

## 3. Pair RDDs

An RDD of **2-element tuples**, e.g. `("hello", 1)`. `reduceByKey`, `groupByKey`, `sortByKey` and `join` work **only** on pair RDDs.
⚠️ A pair RDD is not a Python `dict`: a dict has unique keys, a pair RDD can repeat them.

## 4. `reduce()` vs `reduceByKey()` ⭐

| | `reduce()` | `reduceByKey()` |
|---|---|---|
| Type | **Action** | **Wide transformation** |
| Input | Any RDD | Pair RDD |
| Output | **One local value** | An **RDD**: one result per key |
| Use | Final step | Intermediate step; keep processing in parallel |

```python
sc.parallelize(range(0, 11)).reduce(lambda x, y: x + y)                 # → 55
sc.parallelize([("a",1),("b",1),("a",1)]).reduceByKey(lambda x,y: x+y)  # → RDD [("a",2),("b",1)]
```

## 5. `reduceByKey()` vs `groupByKey()` ⭐⭐

![reduceByKey vs groupByKey](../assets/diagrams/23_rbk_vs_gbk.png)
<sub>✏️ [edit](../assets/diagrams/23_rbk_vs_gbk.excalidraw)</sub>

| | `reduceByKey` | `groupByKey` |
|---|---|---|
| Local combine before the shuffle | ✅ Yes, map-side (like the MR combiner) | ❌ No |
| Data shuffled | Small | **Everything** |
| Risk | Low | **OutOfMemory**: all values of one key must fit in one executor, which is fatal with **skewed** keys |
| Function must be | Associative + commutative | Anything |

> 📘 **Book insight (Ch 13):** the book singles out `groupByKey` as a classic trap. It's tempting because the code reads naturally, but it's only appropriate when **every key has a small, even number of values** and you truly need them all together. For aggregation, use `reduceByKey`. When the result type differs from the input type (e.g. building `(sum, count)` for an average), use **`aggregateByKey`**, which takes one function for *within* a partition and one for *across* partitions.

```python
# average per key with aggregateByKey: (sum, count) without groupByKey
avg = (pairs.aggregateByKey((0, 0),
                            lambda acc, v: (acc[0] + v, acc[1] + 1),     # within partition
                            lambda a, b: (a[0] + b[0], a[1] + b[1]))     # across partitions
            .mapValues(lambda s: s[0] / s[1]))
```

## 6. Other operations you'll use daily

| Operation | Type | Note |
|---|---|---|
| `countByValue()` | Action | = `map((x,1))` + `reduceByKey`, but returns a **dict on the driver**: no more parallel processing. Use it only for small final results |
| `sortByKey(ascending=False)` | Wide | Sorts by key only |
| `sortBy(lambda x: x[1], ascending=False)` | Wide | Sorts by **any** expression → more flexible |
| `take(n)` | Action | Safe peek at the data |
| `collect()` | Action | Brings **all** data to the driver → OOM risk. ❌ avoid in production |
| `saveAsTextFile(path)` | Action | ✅ Write big results to HDFS/S3 instead of collecting |

**Python `map`/`reduce` vs Spark's:** both are **higher-order functions** (they take a function as input). Python's run on **one machine**; Spark's run **distributed**.

## ✅ Key takeaways
- `reduce` = action (one value); `reduceByKey` = wide transformation (per key).
- **Prefer `reduceByKey` / `aggregateByKey` over `groupByKey`.**
- Never `collect()` big data; use `take()` or write it out.
