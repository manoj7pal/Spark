# 03 · Performance Tuning: optimizing Spark jobs

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

How to make Spark jobs faster and cheaper: the two levels of optimization, how to size executors for a cluster, and how executor memory (including off-heap memory) is laid out. Later course weeks on tuning will extend this document.

## Contents

- [1. Two levels of Spark optimization](#1-two-levels-of-spark-optimization)
- [2. Executor sizing: thin, fat & balanced](#2-executor-sizing-thin-fat--balanced)
- [3. Executor memory: overhead & off-heap](#3-executor-memory-overhead--off-heap)

---

## 1. Two levels of Spark optimization
> **Course:** Week 5 · **Book:** Ch 19 "Performance Tuning"

**In one line:** tune the **code** (what work Spark does) and tune the **cluster resources** (what Spark has to do it with).

### 1.1 Application (code) level optimization

Make the job do **less work**:
- Prefer DataFrames/SQL so **Catalyst** can optimize ([02 · §1.3](02_Spark_SQL_and_DataFrames.md#13-why-the-higher-level-apis-are-faster-than-rdds-)).
- `reduceByKey` instead of `groupByKey`; filter early, shuffle late ([Spark Core §4](01_Spark_Core.md#4-execution-narrowwide-jobs-stages--tasks)).
- **Cache** data reused by several actions ([Spark Core §7](01_Spark_Core.md#7-caching--persistence)).
- **Broadcast** small tables in joins ([Spark Core §8.2](01_Spark_Core.md#82-broadcast-join-map-side-join-)).
- Columnar formats (Parquet) and explicit schemas ([02 · §4](02_Spark_SQL_and_DataFrames.md#5-reading-data--defining-schemas)).

> 🎤 **Interview explanation:** Code-level optimization is about reducing the work Spark has to do: using DataFrames so Catalyst can optimize, avoiding unnecessary shuffles (filter early, reduceByKey over groupByKey), caching data that's reused, broadcasting small join tables, and storing data in a columnar format like Parquet.

### 1.2 Cluster (resource) level optimization

Give the job the **right amount of resources**, not too little (slow, spills, out-of-memory errors) and not too much (wasted cluster capacity, long garbage collection pauses):
- **Resources** = **CPU cores** (compute) + **memory/RAM**.
- Decide **how many executors**, **cores per executor** and **memory per executor** (next section).

> 🎤 **Interview explanation:** Resource-level optimization means giving the job the right amount of CPU and memory by choosing the number of executors, cores per executor and memory per executor. Too little causes spills and out-of-memory errors; too much wastes the cluster and can cause long GC pauses. It complements code optimization; it doesn't replace it.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you approach optimizing a slow Spark job?"**
>
> "I look at two levels. First the **code**: check the Spark UI and `explain()` for unnecessary shuffles, skew, `groupByKey`, repeated recomputation that should be cached, joins that could be broadcast, and inefficient formats or `inferSchema`. Then the **resources**: make sure executors are sized sensibly, typically about 5 cores and a balanced memory size per executor, so the job gets enough parallelism without huge heaps or GC problems. Code fixes usually give the biggest wins; resource tuning makes them stick."

**Likely follow-ups**

- **Where do you look first?**  
  Spark UI: stages with long durations, large shuffle read/write, skewed task times, spill, and GC time.
- **Is adding more executors always faster?**  
  No. Beyond the available parallelism (partitions) or with skew, more executors just sit idle.

### ✅ Key takeaways
- Two levels: **code** (less work) and **resources** (right-sized executors).
- Fix code issues first; then right-size resources.

[⬆ Back to contents](#contents)

---

## 2. Executor sizing: thin, fat & balanced
> **Course:** Week 5 · **Book:** Ch 15 "How Spark Runs on a Cluster", Ch 16–17 (configuring & deploying)

**In one line:** about **5 cores per executor** and memory split evenly after reserving room for the OS and memory overhead. On a 10 × (16 cores, 64 GB) cluster that's **29 executors × 5 cores × ~19 GB**.

### 2.1 Executors, containers and resources

- An **executor** (also called a container or JVM) is a **bundle of resources**: some CPU cores plus some RAM, running on a worker node.
- **One worker node can run several executors.**
- Each core runs **one task at a time**, so cores per executor = tasks running in parallel inside that executor.
- Storage isn't part of executor sizing: input and output live in HDFS or S3, and executors use **local disk** only temporarily for shuffle files and spills.

> 🎤 **Interview explanation:** An executor is a JVM container on a worker node with a fixed number of cores and amount of memory; each core runs one task at a time. A node can host several executors. Executor sizing means deciding how to carve each node's cores and RAM into executors. Storage isn't part of that calculation, apart from local disk used for shuffle and spill.

### 2.2 Thin (tiny) executors

![Executor strategies](assets/diagrams/36_executor_strategies.png)
<sub>✏️ [edit](assets/diagrams/36_executor_strategies.excalidraw)</sub>

**Idea:** many executors with the minimum resources each. On a 16-core, 64 GB node that's **16 executors × (1 core, 4 GB)**.

**Drawbacks:**
1. **No multithreading** inside an executor: with one core, tasks can't share the executor's memory, cache or broadcast data in parallel.
2. **Many copies of broadcast variables**, since every executor needs its own copy (16 per node).
3. More JVMs mean more per-JVM overhead.

> 🎤 **Interview explanation:** Thin executors use one core each, for example 16 executors per 16-core node. It sounds parallel, but each executor can run only one task, so you lose the benefit of several tasks sharing one JVM's memory and cached data, every broadcast variable is copied 16 times per node, and you pay JVM overhead 16 times.

### 2.3 Fat executors

**Idea:** give one executor the whole node: **1 executor × (16 cores, 64 GB)**.

**Drawbacks:**
1. **HDFS throughput suffers** when an executor runs more than about **5 concurrent tasks** (the HDFS client handles many concurrent threads poorly).
2. **Huge heaps** mean **long garbage collection pauses** (GC = freeing unused objects from memory).

> 🎤 **Interview explanation:** Fat executors give one executor all of a node's cores and memory. The problems: HDFS I/O throughput drops once an executor runs more than roughly five concurrent tasks, and a very large heap makes garbage collection pauses long and unpredictable. So neither extreme is good, and we want something balanced.

### 2.4 Balanced sizing: worked example ⭐⭐

![Balanced sizing calculation](assets/diagrams/37_balanced_calc.png)
<sub>✏️ [edit](assets/diagrams/37_balanced_calc.excalidraw)</sub>

Cluster: **10 nodes**, each **16 cores, 64 GB RAM**.

| Step | Calculation | Result |
|---|---|---|
| 1. Reserve for OS / Hadoop daemons | 16 − 1 core, 64 − 1 GB | **15 cores, 63 GB** per node |
| 2. Cores per executor | Rule of thumb (multithreading + HDFS throughput) | **5** |
| 3. Executors per node | 15 / 5 | **3** |
| 4. Memory per executor | 63 / 3 | **21 GB** (container) |
| 5. Minus memory overhead | max(384 MB, 7–10% of 21 GB) ≈ 1.5–2 GB | **~19 GB** `--executor-memory` |
| 6. Executors in cluster | 10 × 3 | **30** |
| 7. Leave one for the YARN Application Master | 30 − 1 | **29 executors** |

```bash
spark-submit --master yarn \
  --num-executors 29 --executor-cores 5 --executor-memory 19g \
  my_job.py
```

**Parallelism check:** 29 × 5 = **145 tasks at once**, so aim for roughly 290–435 partitions (2–3 per core).

> ⚠️ **Precision:** the course uses **7%** for overhead, which comes from older Spark guidance. Current Spark defaults to **10%** (`spark.executor.memoryOverhead = max(384 MB, 0.10 × executor memory)`). Either way the answer lands at **~19 GB**. Also note that the "minus 1 for the Application Master" step matters most in **cluster mode**, where the driver runs inside the AM.

> 🎤 **Interview explanation:** For 10 nodes with 16 cores and 64 GB each: first reserve 1 core and 1 GB per node for the OS and Hadoop daemons, leaving 15 cores and 63 GB. I use 5 cores per executor, which keeps multithreading and good HDFS throughput, so 3 executors per node with 21 GB each. Subtracting memory overhead of about 7–10% leaves roughly 19 GB of executor memory. That's 30 executors, minus one for the YARN Application Master, so **29 executors with 5 cores and 19 GB** each, giving 145 parallel tasks.

### 2.5 Applying it: spark-submit and dynamic allocation

| Setting | Flag | Config property |
|---|---|---|
| Number of executors | `--num-executors` | `spark.executor.instances` |
| Cores per executor | `--executor-cores` | `spark.executor.cores` |
| Heap per executor | `--executor-memory` | `spark.executor.memory` |
| Overhead per executor | — | `spark.executor.memoryOverhead` |
| Driver memory | `--driver-memory` | `spark.driver.memory` |

> 📘 **Book insight (Ch 16–17):** instead of a fixed executor count, Spark can use **dynamic allocation** (`spark.dynamicAllocation.enabled=true`, with min/max executors), which adds executors when tasks queue up and releases idle ones. It suits shared clusters and jobs with uneven stages. It needs an external shuffle service or shuffle tracking so executors can be removed without losing shuffle files. Pass cluster-specific settings via `spark-submit` rather than hard-coding them.

> 🎤 **Interview explanation:** I apply the sizing through `spark-submit` flags: `--num-executors`, `--executor-cores` and `--executor-memory`, plus driver memory if the driver collects data. On shared clusters I often enable **dynamic allocation** with a min and max, so Spark scales executors up when tasks are waiting and releases them when idle, instead of holding a fixed number for the whole job.

### 🎤 Interview explanation: the whole topic

> **Q: "How would you size executors for a cluster of 10 nodes with 16 cores and 64 GB each?"**
>
> "Two extremes don't work. **Thin** executors (1 core each) lose multithreading and multiply broadcast copies and JVM overhead. **Fat** executors (the whole node) hurt HDFS throughput above about 5 cores and cause long GC pauses. So I balance: reserve 1 core and 1 GB per node for the OS, leaving 15 cores and 63 GB. With 5 cores per executor that's 3 executors per node at 21 GB, minus about 7–10% overhead, so ~19 GB. Ten nodes give 30 executors, and leaving one for the YARN Application Master gives **29 executors × 5 cores × 19 GB**, or 145 parallel tasks. I'd then size partitions at 2–3 per core and consider dynamic allocation on a shared cluster."

**Likely follow-ups**

- **Why exactly 5 cores?**  
  An empirical sweet spot: enough tasks per JVM to share memory and broadcasts, without saturating HDFS client I/O.
- **What if your job uses Python UDFs heavily?**  
  Python workers live outside the JVM heap, in memory overhead, so give more overhead or use `spark.executor.pyspark.memory`.
- **How does the driver fit in?**  
  It needs its own memory (`--driver-memory`); in cluster mode it runs inside the YARN AM container.

### ✅ Key takeaways
- Thin = no multithreading, many broadcast copies. Fat = poor HDFS throughput, long GC.
- Balanced: reserve OS resources → **5 cores/executor** → split memory → subtract overhead → minus 1 for the AM.
- Example answer: **29 executors × 5 cores × 19 GB**.

[⬆ Back to contents](#contents)

---

## 3. Executor memory: overhead & off-heap
> **Course:** Week 5 (+ Week 8 FAQ) · **Book:** Ch 19 "Performance Tuning" (memory pressure & garbage collection)

**In one line:** an executor container = **JVM heap** (`executor.memory`, garbage-collected) + **memory overhead** (non-heap JVM and Python needs) + optional **off-heap** memory (Spark-managed, no GC).

### 3.1 What's inside an executor container

![Executor memory layout](assets/diagrams/38_executor_memory.png)
<sub>✏️ [edit](assets/diagrams/38_executor_memory.excalidraw)</sub>

| Region | Size / setting | Used for |
|---|---|---|
| **Reserved memory** | 300 MB fixed | Spark internals |
| **Unified memory** | (heap − 300 MB) × `spark.memory.fraction` (0.6) | **Execution** (shuffles, joins, sorts, aggregations) + **storage** (cache, broadcasts); execution can borrow from storage |
| **User memory** | The remaining ~40% | Your data structures, UDF objects |
| **Memory overhead** | `spark.executor.memoryOverhead` = max(384 MB, 10%) | JVM internals, thread stacks, native buffers, **Python worker processes** |
| **Off-heap** (optional) | `spark.memory.offHeap.size` | Spark-managed binary data outside the heap |

> ⚠️ **Correction:** my notes call the overhead "off heap memory" and say total executor memory = `executor.memory + offHeap.size`. These are **two different things**:
> - **Memory overhead** (`spark.executor.memoryOverhead`) is always added to the container for non-heap JVM needs and Python workers.
> - **Off-heap memory** (`spark.memory.offHeap.*`) is optional and is extra space Spark itself manages.
>
> On YARN the container request is **`executor.memory + memoryOverhead` (+ `offHeap.size` when enabled)**.

> 💡 **Why the Executors tab shows "366.3 MiB" of storage memory (Week 8 FAQ):** that number is the **whole unified region** (execution + storage) of a default **1 GB** executor, not a fixed slice reserved for caching. The JVM reports about 910 MiB of usable heap for `-Xmx1g`; minus 300 MiB reserved = 610 MiB; × 0.6 (`spark.memory.fraction`) ≈ **366 MiB**.
>
> ⚠️ **Correction:** the FAQ explains it as "about 30% of the heap reserved for storage" (0.6 × `spark.memory.storageFraction` 0.5). The UI column labelled *Storage Memory* shows the full unified pool, because storage can grow into all of it when execution isn't using it. `storageFraction` (0.5) only sets how much cached data is **protected from eviction** when execution needs memory.

> 🎤 **Interview explanation:** An executor container on YARN has three parts. The **JVM heap**, set by `spark.executor.memory`, is split into 300 MB reserved, a **unified region** (60% of the rest by default) shared by execution and cached storage, and user memory for your own objects. On top of the heap comes **memory overhead**, by default the larger of 384 MB or 10%, for JVM internals and Python workers. Optionally there's **off-heap** memory that Spark manages directly. The container size is the sum of these.

### 3.2 Off-heap memory: when and why ⭐

```properties
spark.memory.offHeap.enabled = true
spark.memory.offHeap.size    = 2g
```

| ✅ Advantages | ❌ Drawbacks |
|---|---|
| The garbage collector doesn't scan it, so **no GC pauses** for that data | Spark must **serialize/deserialize** data going in and out |
| Stored in compact **serialized binary** format, so it takes less space | Spark must **allocate and free** the memory itself (manual management) |

**Turn it on when:**
- The Spark UI shows **high GC time** for tasks.
- You **cache large datasets** and want them out of the GC's way.

> 🎤 **Interview explanation:** Off-heap memory is memory outside the JVM heap that Spark manages itself, enabled with `spark.memory.offHeap.enabled` and a size. Because the garbage collector never scans it and data is stored in serialized binary form, it removes GC pauses for that data and uses less space. The cost is serialization and manual memory management. I'd turn it on when the Spark UI shows high GC time, or when caching large datasets, and remember that its size is added to the YARN container request.

### 🎤 Interview explanation: the whole topic

> **Q: "Explain Spark executor memory, overhead and off-heap memory."**
>
> "`spark.executor.memory` is the JVM heap. Spark keeps 300 MB reserved, and 60% of the rest by default is a unified region where execution memory (shuffles, joins, aggregations) and storage memory (cache) borrow from each other; the remainder is user memory. Separately, every container gets **memory overhead**, max(384 MB, 10%), for JVM internals and Python workers, which is why PySpark jobs with heavy UDFs sometimes need more overhead. **Off-heap memory** is optional, Spark-managed memory outside the heap: no GC pauses and compact binary storage, at the cost of serialization. I enable it when GC time is high or for large caches. The YARN container is heap + overhead + off-heap."

**Likely follow-ups**

- **A container got killed by YARN for exceeding memory limits. What do you change?**  
  Usually increase `spark.executor.memoryOverhead` (common with PySpark) rather than the heap.
- **What is `spark.memory.storageFraction`?**  
  The share of unified memory (default 0.5) protected for cached data; execution can still borrow unused storage space.
- **How do you spot GC problems?**  
  The Spark UI's executor and task metrics show *GC Time*; consistently above ~10% of task time is a warning sign.

### ✅ Key takeaways
- Container = heap (`executor.memory`) + **overhead** (always) + **off-heap** (optional).
- Heap: 300 MB reserved · 60% unified (execution + storage) · 40% user.
- Off-heap = no GC + compact, but needs serialization. Use it for high GC time or big caches.

[⬆ Back to contents](#contents)
