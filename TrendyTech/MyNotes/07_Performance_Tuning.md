# 07 · Performance Tuning

> [📒 Index](README.md) · ← [06 · Tables, Catalog & Caching](06_Tables_Catalog_and_Caching.md) · [99 · Revision](99_Revision.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Making jobs faster and cheaper: the two levels of optimization, executor sizing, executor memory, how partitions and cores turn into execution waves, and how Spark decides the initial number of partitions when reading files.

## Contents

- [1. Two levels of Spark optimization](#1-two-levels-of-spark-optimization)
- [2. Executor sizing: thin, fat & balanced](#2-executor-sizing-thin-fat--balanced)
- [3. Executor memory: overhead & off-heap](#3-executor-memory-overhead--off-heap)
- [4. Parallelism: partitions, cores & execution waves](#4-parallelism-partitions-cores--execution-waves)
- [5. How Spark decides the initial number of partitions](#5-how-spark-decides-the-initial-number-of-partitions)

---

## 1. Two levels of Spark optimization
> **Course:** Week 5 · **Book:** Ch 19 "Performance Tuning"

**In one line:** tune the **code** (what work Spark does) and tune the **cluster resources** (what Spark has to do it with).

### 1.1 Application (code) level optimization

Make the job do **less work**:
- Prefer DataFrames/SQL so **Catalyst** can optimize ([DataFrames & SQL §1.3](03_DataFrames_and_Spark_SQL.md#13-why-the-higher-level-apis-are-faster-than-rdds-)).
- `reduceByKey` instead of `groupByKey`; filter early, shuffle late ([Spark Core §3](01_Spark_Core_and_RDDs.md#3-execution-narrowwide-jobs-stages--tasks)).
- **Cache** data reused by several actions ([Spark Core §6](01_Spark_Core_and_RDDs.md#6-caching--persistence)).
- **Broadcast** small tables in joins ([Spark Core §7.2](01_Spark_Core_and_RDDs.md#72-broadcast-join-map-side-join-)).
- Columnar formats (Parquet) and explicit schemas ([Reading & Writing §1](04_Reading_and_Writing_Data.md#1-reading-data--defining-schemas)).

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

---

## 4. Parallelism: partitions, cores & execution waves
> **Course:** Week 9 · **Book:** Ch 15 "How Spark Runs on a Cluster", Ch 19 "Performance Tuning" (parallelism)

**In one line:** **partitions** decide how many tasks there are, **cores** decide how many run at the same time, and a job finishes in "waves" of tasks. The best performance comes when the two are matched.

### 4.1 Partition, task, core: three different things ⭐

| Term | What it is | Example (1.1 GB CSV, 2 cores) |
|---|---|---|
| **Partition** | A chunk of the data | 9 partitions of ~128 MB |
| **Task** | The work on **one partition** in one stage | 9 tasks |
| **Core** (task slot) | Runs **one task at a time** | 2 cores → at most 2 tasks at once |

`spark.sparkContext.defaultParallelism` tells you how many cores the application has. On YARN it's the total cores of its executors (minimum 2). In the class notebooks: **2** with the lab's default of 2 executors × 1 core, and **4** after requesting 2 executors × 2 cores.

> 🎤 **Interview explanation:** A partition is a chunk of data, a task is the work on one partition in one stage, and a core runs one task at a time. So the number of partitions sets how many tasks a stage has, and the number of cores sets how many of them run in parallel. With 9 partitions and 2 cores, a stage runs 2 tasks at a time until all 9 are done.

### 4.2 Cluster arithmetic: how many tasks can run in parallel?

The class's example cluster: **20 worker nodes, each 16 cores and 64 GB RAM**.

| Question | Answer |
|---|---|
| Total capacity | 20 × 16 = **320 cores**, 20 × 64 = **1,280 GB** |
| Maximum parallel tasks on the cluster | **320**, slightly fewer in practice because each node keeps a core for the OS and daemons (the summary rounds to 300) |
| Executors of **5 cores / 21 GB** per node | Leaving 1 core + 1 GB per node for the OS: 15 cores / 63 GB → **3 executors per node** |
| Executors on the cluster | 20 × 3 = **60** |
| An application asking for **4 executors** | 4 × 5 = **20 cores**, 4 × 21 = **84 GB** → at most **20 tasks** at the same time |

This is the same sizing logic as [§2.4](#24-balanced-sizing-worked-example-), applied to what one application gets.

> 🎤 **Interview explanation:** On a 20-node cluster with 16 cores per node there are 320 cores, so at most about 320 tasks can run at once across all applications. With 5-core, 21 GB executors and a core and a GB per node kept for the OS, each node fits 3 executors, so 60 on the cluster. An application that gets 4 of them has 20 cores, so it can run 20 tasks in parallel, however many partitions the data has.

### 4.3 Execution waves ⭐⭐

![Execution waves](assets/diagrams/60_execution_waves.png)
<sub>✏️ [edit](assets/diagrams/60_execution_waves.excalidraw)</sub>

**Example 1: more partitions than cores.** A **10.1 GB** file in HDFS = 81 blocks → **81 partitions**; the application has **20 cores**; each task takes ~10 s.

| Wave | Tasks running | Time |
|---|---|---|
| 1–4 | 20 each (80 tasks) | 4 × 10 s |
| 5 | **1** (the 81st), while **19 cores sit idle** | ~8–10 s |
| **Total** | | **≈ 48–50 s** |

**Example 2: fewer partitions than cores.** A **1.5 GB** file = 12 partitions of 128 MB on the same 20 cores: all 12 tasks run at once and finish in ~10 s, but **8 cores do nothing**. Split it into **20 partitions of ~75 MB** instead and every core works; each task is smaller (~7 s), so the job finishes in **~7 s**.

| Situation | Effect | Fix |
|---|---|---|
| Partitions < cores | Cores idle; partitions bigger than needed | More partitions (Spark does this automatically when reading, see [§5](#5-how-spark-decides-the-initial-number-of-partitions)) |
| Partitions = a small multiple of cores | ✅ Full waves, no long tail | Aim for 2–3 tasks per core |
| Partitions = cores × n + 1 | A final "wave" of one task leaves most cores idle | Adjust the count so the last wave is full |

> 💡 Many small waves also balance better than a few big ones: if one task is slow (skew), other cores pick up the remaining tasks instead of waiting. That's why the common guideline is **2–3 tasks per core** rather than exactly one.

> 🎤 **Interview explanation:** A stage runs in waves: with 81 partitions and 20 cores, four waves of 20 tasks run and then a fifth wave of one task, while 19 cores sit idle. The opposite problem is 12 partitions on 20 cores, which leaves 8 cores unused. So I aim for a partition count that's a multiple of the core count, typically 2 to 3 tasks per core, and check the stage timeline in the Spark UI for idle cores or a long tail.

### 4.4 How much memory does each task get? ⭐

The class's numbers for **4 executors × 5 cores × 21 GB** (84 GB):

```
per executor:  (21 GB − 300 MB reserved) × 0.6 (unified) ≈ 12.4 GB  → storage ~6.2 GB + execution ~6.2 GB
4 executors:   execution ≈ 25 GB   ← "only ~30% of 84 GB is for execution"
per core:      6.2 GB / 5 cores ≈ 1.2 GB of execution memory per running task
```

So a task processing a 128 MB partition is comfortable. Repartitioning a **100 GB** dataset from 800 partitions to `df.repartition(50)` makes each partition **2 GB**, more than a task's share. Data also **grows in memory**: on disk it's serialized and compressed, while in memory it's deserialized objects, often several times bigger.

> ⚠️ **Correction (course notes and my notes):** both say that a partition larger than ~1.2 GB per core "will throw OOM", treating execution memory as a fixed 30%. Two things soften that:
> 1. The 50/50 split between execution and storage isn't fixed. Execution can **borrow** storage memory that isn't used, and evict cached data above the protected half (see [Tables & Caching §3](06_Tables_Catalog_and_Caching.md#3-caching-dataframes--spark-tables)). A task can get more than 1.2 GB.
> 2. Spark's sort, aggregation and join operators **spill** to local disk when memory runs out. A too-large partition usually means **heavy spilling and slow tasks**, not an immediate crash.
>
> OOM errors do still happen: very large rows, big collections in user code or UDFs, skewed keys, `collect()` on the driver, or Python memory outside the heap. Keep partitions around 128 MB, but read "OOM risk" as "spill risk first".

> 🎤 **Interview explanation:** Each executor's heap minus 300 MB is split 60% unified memory and 40% user memory, and the unified part is shared between execution and storage. With 21 GB, 5-core executors that's roughly 6 GB of execution memory per executor, about 1.2 GB per running task, more if storage isn't using its half. Oversized partitions, like 2 GB after a `repartition(50)` on 100 GB, mostly cause spills and slow tasks; real OOMs usually come from skew, huge rows, UDF objects or driver collects. So I keep partitions near 128 MB.

### 🎤 Interview explanation: the whole topic

> **Q: "How do partitions and cores determine a Spark job's speed?"**
>
> "Every partition becomes one task, and each core runs one task at a time, so a stage runs in waves of 'cores' tasks. With 81 partitions on 20 cores, that's four full waves plus a fifth with one task, during which 19 cores idle. With 12 partitions on 20 cores, 8 cores never work. So I aim for partition counts that are a multiple of the cores, usually 2 to 3 tasks per core, with partitions near 128 MB. Each task gets roughly the executor's execution memory divided by its cores, about 1.2 GB with 21 GB, 5-core executors, and oversized partitions mainly cause spills rather than immediate failures."

**Likely follow-ups**

- **What does `defaultParallelism` show?**  
  The total cores available to the application (minimum 2 on YARN): 2 executors × 2 cores = 4.
- **Is more partitions always better?**  
  No: too many tiny partitions add scheduling overhead. Too few leave cores idle. Aim for ~128 MB and 2–3 tasks per core.
- **Will a 2 GB partition cause OOM?**  
  It often spills first; OOMs come from skew, huge rows, UDF objects or collecting to the driver.

### ✅ Key takeaways
- Partitions → tasks; cores → tasks at the same time; stages run in **waves**.
- 4 executors × 5 cores = 20 parallel tasks, whatever the data size.
- Avoid a near-empty last wave and idle cores: ~2–3 tasks per core, ~128 MB partitions.
- Execution memory ≈ 1.2 GB per task for 21 GB / 5-core executors, but it can borrow from storage, and operators spill before failing.

[⬆ Back to contents](#contents)

---

## 5. How Spark decides the initial number of partitions
> **Course:** Week 9 · **Book:** Ch 9 "Data Sources" (splittable file types and compression), Ch 19 "Performance Tuning" (file-based storage, number of files)

**In one line:** when a DataFrame reads files, Spark chooses a **partition size** that keeps every core busy without going over **128 MB**, then packs the files into partitions of that size, charging **4 MB for every file it opens**.

### 5.1 Initial partitions vs shuffle partitions

| | **Initial partitions** | **Shuffle partitions** |
|---|---|---|
| When | When data is **read** | After a **wide** transformation (`groupBy`, `join`, `distinct`) |
| Decided by | File sizes, number of files, cores, `maxPartitionBytes`, `openCostInBytes` | `spark.sql.shuffle.partitions` (default **200**); AQE may merge them in Spark 3 |
| Changed by | Spark's read settings (this section) | That property, or `repartition()` / `coalesce()` |

Everything below is about **initial** partitions for **DataFrame file reads** (CSV, JSON, Parquet, ORC). The RDD API (`sc.textFile`) follows Hadoop's rule instead: one partition per HDFS block, and **at least one per file**.

> 🎤 **Interview explanation:** Initial partitions are created when Spark reads data, and their number depends on file sizes, file count, available cores and two settings, `maxPartitionBytes` and `openCostInBytes`. Shuffle partitions are created after a wide transformation, and their number comes from `spark.sql.shuffle.partitions`, 200 by default, unless AQE coalesces them. They're tuned separately.

### 5.2 The calculation in four steps ⭐⭐

![Initial partitions](assets/diagrams/61_initial_partitions.png)
<sub>✏️ [edit](assets/diagrams/61_initial_partitions.excalidraw)</sub>

My notes put the steps in an order that's easy to remember:

```
① total read size  = total file size + (number of files × openCostInBytes)          # 4 MB per file
② each core's share = max( openCostInBytes, total read size / defaultParallelism )
③ partition size   = min( maxPartitionBytes, each core's share )                     # maxPartitionBytes = 128 MB
④ number of partitions ≈ total read size / partition size
```

Step ③ is what Spark calls `maxSplitBytes`. Step ④ is a close estimate; Spark's exact packing (largest file first, a new partition whenever the next file would overflow) can come out slightly lower. For `defaultParallelism`, Spark actually uses `spark.sql.files.minPartitionNum` if you set it.

The three settings:

```python
spark.conf.get("spark.sql.files.maxPartitionBytes")   # '134217728b' = 128 MB: largest partition Spark plans
spark.sparkContext.defaultParallelism                 # cores available, e.g. 2
spark.conf.get("spark.sql.files.openCostInBytes")     # '4194304' = 4 MB: estimated cost of opening one file
```

**What the open cost means:** opening a file (connecting, seeking, reading headers or footers) takes time. Spark estimates it as the time it would take to read **4 MB** of data, and charges that to every file.

> ⚠️ **Correction (course summary):** the property is **`spark.sql.files.maxPartitionBytes`**; the summary writes `spark.sql.maxPartitionBytes`. Also, 128 MB is a **ceiling**, not a target: when the data is small compared to the number of cores, Spark deliberately makes partitions smaller (step ②).

> 🎤 **Interview explanation:** First I compute the total read size: file bytes plus 4 MB of open cost per file. Dividing by the default parallelism gives each core's fair share, with a floor of 4 MB. The partition size is that share capped at `maxPartitionBytes`, 128 MB. Then the number of partitions is roughly the total read size divided by the partition size. That gives 9 partitions for a 1.1 GB file on 2 cores, but 16 on 16 cores, because Spark shrinks partitions to keep every core busy.

### 5.3 One splittable file ⭐

Example: `orders_1gb.csv`, **1.1 GB**, one file (the open cost is negligible here).

| Cores | Each core's share | Partition size | Partitions |
|---|---|---|---|
| **2** (lab notebook) | 1.1 GB / 2 = 550 MB | min(128, 550) = **128 MB** | **9** ✅ (matches the notebook) |
| **12** (3 executors × 4 cores) | 1.1 GB / 12 ≈ 94 MB | **94 MB** | **12** |
| **16** (8 executors × 2 cores) | 1.1 GB / 16 ≈ 70 MB | **70 MB** | **16** |

A handy shortcut for one big splittable file: **partitions ≈ max(file size / 128 MB, number of cores)**. More examples from class:

- **1 TB** on 100 nodes × 16 cores (1,600 cores): 1 TB / 128 MB = **8,000 partitions** → 5 waves of 1,600.
- **1 TB** on 1,000 nodes × 32 cores (~30,000 cores): 1 TB / 30,000 ≈ 35 MB → **~30,000 partitions**, one per core.

> ⚠️ **Correction (Week 9 FAQ, General Q1):** the FAQ says a 1 GB file submitted with 12 cores gives 9 partitions "because partitions don't depend on cores". The calculation above (also in the class's running notes) says 12 cores → **12 partitions**. If you see 9, the most likely reason is that not all executors had registered when the read was planned: `defaultParallelism` counts only the cores that exist at that moment. Print `spark.sparkContext.defaultParallelism` right before the read to check.

> 🎤 **Interview explanation:** For one large splittable file, the partition size is the smaller of 128 MB and the file size divided by the cores. A 1.1 GB file gives 9 partitions of 128 MB on 2 cores, but 16 partitions of about 70 MB on 16 cores. A quick rule is partitions ≈ the larger of file size over 128 MB and the core count. If the number looks lower than expected, I check `defaultParallelism` at read time, since executors may still be starting.

### 5.4 Files that can't be split ⭐

Some files can only be read **from the start**, so Spark can't cut them into pieces: **one file = one partition**, whatever its size.

| File | Splittable? | Why |
|---|---|---|
| Plain CSV / JSON / text | ✅ | A reader can start mid-file and skip to the next line break |
| CSV / JSON compressed with **gzip** or **snappy** | ❌ | The compressed stream only decodes from the beginning |
| CSV / JSON compressed with **bzip2** | ✅ | bzip2 compresses in independent blocks |
| **Parquet / ORC** (snappy or gzip) | ✅ | Compression is applied **inside** each row group / stripe, which can be read independently |

Class demo (`orders_1gb` written as one file, then read back):

```python
new_orders_df = orders_df.repartition(1)
new_orders_df.write.format("csv").mode("overwrite") \
    .option("codec", "org.apache.hadoop.io.compress.GzipCodec").save("orders_gz")
spark.read.format("csv").schema(orders_schema).load("orders_gz").rdd.getNumPartitions()      # 1
# same with .option("codec", "snappy")                                                         # 1
new_orders_df.write.mode("overwrite").save("orders_parquet_new")     # default format = Parquet
spark.read.load("orders_parquet_new").rdd.getNumPartitions()                                   # 2 (split across both cores)
```

I confirmed the gzip case on Spark 3.5: a `.csv.gz` file gave **1 partition** even with `maxPartitionBytes` set to 1 MB. A single 5 GB `.gz` file is read by **one task**: no parallelism, and a big memory and time risk.

> 📘 **Book insight (Ch 9 "Data Sources"):** the book stresses choosing **splittable** formats and compression so that multiple tasks can read one file in parallel, and recommends **Parquet with gzip** as a good general choice for storage: it stays splittable because Parquet compresses within its internal blocks.

> 🎤 **Interview explanation:** A file can only be split if a reader can start in the middle of it. Plain CSV can; gzip- or snappy-compressed CSV can't, because the stream only decodes from the beginning, so each such file becomes one partition processed by one task. Parquet and ORC stay splittable even when compressed, because they compress each row group separately. So for big data I store Parquet, or at least use a splittable codec like bzip2 for text.

### 5.5 Many files: the open cost decides ⭐⭐

With many files, Spark **packs several files into one partition**. Each file uses up its size **plus 4 MB** of the partition's budget, so files are combined only until the partition is "full":

| Files | Cores | Partition size | Files per partition | Partitions |
|---|---|---|---|---|
| 20 × 53 MB (course summary) | 2 | 128 MB | 2 (57 + 57 = 114 ≤ 128) | **10** |
| Same 20 × 53 MB | 20 | (1,060 + 80) / 20 = 57 MB | 1 | **20** |
| 20 × ~56 MB (notebook: 1.1 GB written as 20 files) | 2 | 128 MB | 2 | **10** ✅ matches notebook |
| 500 × ~2.2 MB (notebook: 1.1 GB written as 500 files) | 2 | 128 MB | 21 (each counts ~6.2 MB) | **24** ✅ matches notebook |
| 1,000 × 0.1 MB (100 MB split into 1,000 files) | 2 | 128 MB | 32 (each counts 4.1 MB) | **32**, each holding only ~3.2 MB of data |

The last row is the clearest view of the problem: (100 + 1,000 × 4) / 128 ≈ **32 partitions** for just 100 MB. The same 100 MB as **one** file would be **2** partitions. I confirmed both on Spark 3.5.

**Why the open cost exists:** without it, Spark would put 128 files of 1 MB into one partition, and one task would spend most of its time opening files. Counting each file as at least 4 MB limits how many files one task has to open.

> ⚠️ **Corrections (Week 9 FAQ):**
> - **Q4** says the +4 MB comes from Hadoop's `CombineFileInputFormat` and covers "record reader overhead and split slop". DataFrame file reads use Spark's own packing logic, and the 4 MB is `spark.sql.files.openCostInBytes`: an estimate of the **cost of opening a file**. The FAQ's example still works: 64 MB + 48 MB → (64 + 4) + 48 = 116 MB ≤ 128 → merged; 64 MB + 64 MB → 68 + 64 = 132 MB > 128 → not merged.
> - **Q5** says defaultParallelism isn't used and "Spark does not automatically merge small files during read". Both are wrong: parallelism is step ②, and packing small files into one partition is exactly what this section shows. The FAQ's 10 JSON files × 28.2 MB: on 2 cores, partition size 128 MB, 4 files fit → **3 partitions** ✅. Re-reading the 3 Parquet files gave 3 because, with only ~1/3 of the data per file and 2 cores, the computed partition size was below the size of two files combined.
> - **Q6** (same files, 5 partitions under `spark-submit` with 4 cores) has a precise reason: each core's share = (282 + 40) / 4 ≈ 80.5 MB, so the partition size drops from 128 MB to 80.5 MB and only 2 files fit per partition → **5** partitions. I simulated both cases and got exactly 3 and 5.
> - **Assignment Q3** says "each HDFS block becomes a partition" and cores don't matter. That's the RDD rule. For DataFrames, blocks don't decide partitions; the four steps do, and cores matter whenever the data is small compared to them.

> 🎤 **Interview explanation:** With many files, Spark packs several into a partition, but charges each file its size plus 4 MB of open cost. So 20 files of 53 MB pair up into 10 partitions on 2 cores, and 500 files of about 2 MB give 24 partitions of 21 files each. The open cost stops one task from opening hundreds of files, but it also means small files inflate the partition count: 100 MB as 1,000 files becomes 32 partitions holding about 3 MB each, versus 2 partitions as one file.

### 5.6 What these settings don't affect

`maxPartitionBytes` and `openCostInBytes` only matter **while reading**. After that:

- **`repartition(n)`** shuffles into exactly **n** partitions.
- **`coalesce(n)`** merges existing partitions without a shuffle (it can't increase the count). Because it's narrow, the merged partitions are read by **n** tasks: `df.coalesce(1).write` reads the whole input with one task.
- **Shuffle partitions** come from `spark.sql.shuffle.partitions`; AQE merges small ones using `spark.sql.adaptive.advisoryPartitionSizeInBytes` (64 MB).
- **Output files:** one per partition (per partition-folder), controlled by repartitioning and `maxRecordsPerFile` (see [Reading & Writing §2.10](04_Reading_and_Writing_Data.md#210-controlling-the-number-and-size-of-output-files-)).

Changing `maxPartitionBytes` is possible but rarely needed; keep partitions **≤ 128 MB** and let Spark use all the cores.

> 💡 Spark 3.5 also offers `spark.sql.files.maxPartitionNum`. If set, Spark resizes read partitions so their count stays near that value, a guard against thousands of tiny read tasks.

> 🎤 **Interview explanation:** `maxPartitionBytes` and `openCostInBytes` only shape the partitions of a file read. `repartition(n)` shuffles into exactly n, `coalesce(n)` merges existing splits without a shuffle and so also lowers the read's parallelism, shuffle partitions come from `spark.sql.shuffle.partitions`, and output file sizes come from how I repartition before writing.

### 🎤 Interview explanation: the whole topic

> **Q: "How does Spark decide how many partitions a DataFrame has after reading files?"**
>
> "It computes a partition size that keeps every core busy without going over 128 MB. The total read size is the file bytes plus 4 MB of open cost per file; divided by the default parallelism that gives each core's share, with a 4 MB floor; the partition size is that share capped at `maxPartitionBytes`. Large splittable files are cut into pieces of that size, and small files are packed together, each counting as its size plus 4 MB. So a 1.1 GB file gives 9 partitions on 2 cores and 16 on 16 cores, while 1,000 files of 0.1 MB give 32 partitions for only 100 MB. Non-splittable files like gzip CSV are always one partition each. These rules only apply to the read: `repartition`, `coalesce` and shuffle partitions are separate."

**Likely follow-ups**

- **Why do I get more partitions than 'size / 128 MB'?**  
  Either the data is small relative to the cores (Spark shrinks partitions to use them all) or there are many files (each costs 4 MB to open).
- **Why does my 5 GB gzip file run as one task?**  
  gzip isn't splittable; recompress with a splittable codec or convert to Parquet.
- **How many files should a 640 MB dataset be written as?**  
  About 5 files of 128 MB: `df.repartition(5).write...`, then check the actual sizes, since compression changes them.

### ✅ Key takeaways
- ① read size = bytes + files × 4 MB → ② core share = max(4 MB, read size / cores) → ③ partition size = min(128 MB, share) → ④ partitions ≈ read size / partition size.
- One splittable file: partitions ≈ max(size / 128 MB, cores).
- gzip/snappy CSV = 1 partition per file; Parquet/ORC/bzip2 stay splittable.
- Many small files inflate partition counts and waste tasks; fix the files when writing.
- Only reads use these settings; `repartition`, `coalesce` and shuffles have their own.

[⬆ Back to contents](#contents)

---

**Next:** [99 · Revision](99_Revision.md) →
