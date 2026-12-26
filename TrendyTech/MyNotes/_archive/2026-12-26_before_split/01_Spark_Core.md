# 01 · Spark Core: RDDs, Architecture & Execution

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Spark Core from first principles: what an RDD is, how Spark runs on a cluster, how work is split into jobs, stages and tasks, and the operations and tuning tools you use every day.

## Contents

- [1. Spark Introduction](#1-spark-introduction)
- [2. RDD Fundamentals: lazy evaluation, DAG & lineage](#2-rdd-fundamentals-lazy-evaluation-dag--lineage)
- [3. Spark Architecture & Spark on YARN](#3-spark-architecture--spark-on-yarn)
- [4. Execution: Narrow/Wide, Jobs, Stages & Tasks](#4-execution-narrowwide-jobs-stages--tasks)
- [5. Key RDD Operations & Pair RDDs](#5-key-rdd-operations--pair-rdds)
- [6. Partitioning: parallelism, `repartition()` & `coalesce()`](#6-partitioning-parallelism-repartition--coalesce)
- [7. Caching & Persistence](#7-caching--persistence)
- [8. Shared Variables: Broadcast & Accumulators](#8-shared-variables-broadcast--accumulators)

---

## 1. Spark Introduction

> **Course:** Week 3 · **Book:** Ch 1 "What Is Apache Spark?", Ch 2 "A Gentle Introduction to Spark"

**In one line:** Spark is a **general-purpose, in-memory, distributed compute engine**. It replaces MapReduce, not HDFS or YARN.

### 1.1 Definition

> Apache Spark is an open-source **unified analytics engine** for **large-scale data processing**, running **batch and streaming** workloads with **in-memory** speed on a single machine or a cluster.

| Keyword | Meaning |
|---|---|
| **General purpose** | Hadoop needed a different tool per job (**Pig** for ETL, **Hive** for SQL, **Mahout** for ML), all running MR underneath. Spark does ETL, SQL, streaming, ML and graphs **with one style of code** |
| **In-memory** | Reads from disk **once**, keeps intermediate data in **RAM**, writes **once** |
| **Compute engine** | Only computes. It brings **no storage** and **no resource manager** |

> 📘 **Book insight (Ch 1):** the authors describe Spark around three ideas. **Unified:** one engine and one API style for many workloads. **Computing engine:** deliberately separated from storage, so it reads from wherever the data lives (HDFS, S3, Kafka, databases) instead of forcing you to move the data. **Libraries:** most of Spark's value is in its libraries (SQL, MLlib, Streaming, GraphX) built on that engine.

> 🎤 **Interview explanation:** Spark is an open-source, **unified** engine for large-scale data processing. *Unified* means batch, SQL, streaming and ML share one engine and API. It's **in-memory**, which is where the speed comes from, and it's a **compute engine only**: storage lives elsewhere.

### 1.2 Plug and play: Spark needs two partners

![Spark partners](assets/diagrams/12_spark_partners.png)
<sub>✏️ [edit](assets/diagrams/12_spark_partners.excalidraw)</sub>

> 🎤 **Interview explanation:** Spark is deliberately **decoupled**. It brings **no storage**, so it reads from HDFS, S3, ADLS, GCS or local disk. It brings **no resource manager**, so it runs on YARN, Kubernetes, Mesos or its own standalone manager. That plug-and-play design is why the same code runs on-prem or in the cloud.

### 1.3 Why Spark is faster than MapReduce

- **MapReduce:** a chain of *n* jobs = **2n disk I/Os** (read + write per job).
- **Spark:** read once → transform in memory → write once.
- Plus **lazy evaluation**: Spark sees the whole plan before running, so it can optimize it (see [RDD Fundamentals](#2-rdd-fundamentals-lazy-evaluation-dag--lineage)).

> 💡 "In-memory" doesn't mean Spark never touches disk. **Shuffle** data is written to local disk, and data that doesn't fit in RAM spills to disk. It just avoids disk *between* steps wherever possible.

> 🎤 **Interview explanation:** Two reasons. Spark reads input **once** and keeps intermediate results **in memory**, instead of writing to HDFS between steps like chained MapReduce jobs. And because it's **lazy**, it sees the whole plan before running, so it pipelines narrow steps and skips unnecessary work. It still uses disk for shuffles and spills.

### 1.4 API layers ⭐

![Spark API layers](assets/diagrams/13_spark_api_layers.png)
<sub>✏️ [edit](assets/diagrams/13_spark_api_layers.excalidraw)</sub>

| API | Ease | Flexibility |
|---|---|---|
| **RDD** (Spark Core) | Hardest | Most flexible |
| **DataFrame** | Medium | Medium |
| **Spark SQL** | Easiest | Least flexible |

> 📘 **Book insight (Ch 4, Ch 12):** the book's advice is to use the **Structured APIs** (DataFrames / SQL) for almost everything, because the **Catalyst optimizer** can rewrite their plans. Spark can't see inside an RDD's Python lambdas, so RDD code is never optimized for you. Drop down to RDDs only when you need very fine control over physical data placement, or are maintaining legacy code. Learning RDDs first still pays off: **every DataFrame becomes RDDs underneath**, and partitions, shuffles, stages and lineage are easiest to understand at this level.

> 📘 **Python note (Ch 12):** RDDs in **PySpark** are noticeably slower than in Scala, because every record must be serialized between the JVM and Python worker processes. DataFrames avoid most of that cost. One more reason to prefer them in real projects.

> 🎤 **Interview explanation:** Spark has layered APIs. **RDDs** (Spark Core) are the low-level, most flexible layer. **DataFrames, Spark SQL, Structured Streaming and MLlib** sit on top and are easier to use. The key point is that DataFrames and SQL go through the **Catalyst optimizer**, while RDD lambdas are opaque to Spark. So in practice I use DataFrames and drop to RDDs only when I need fine-grained control.

### 1.5 Apache Spark vs Databricks

**Spark** is the open-source engine. **Databricks** is the company founded by Spark's creators; it sells Spark **on the cloud** (AWS / Azure / GCP) with extras: an optimized runtime, cluster management, **Delta Lake**, collaborative notebooks and security.

> 🎤 **Interview explanation:** **Apache Spark** is the open-source engine. **Databricks** is a commercial platform from Spark's creators that runs Spark on AWS, Azure or GCP with an optimized runtime, managed clusters, **Delta Lake** and collaborative notebooks. Same engine, plus managed features.

### 1.6 Every Spark program has three steps

```python
rdd = spark.sparkContext.textFile("/data/input")    # 1. LOAD   (from storage into memory)
result = rdd.map(...).filter(...)                   # 2. TRANSFORM (lazy)
result.saveAsTextFile("/data/output")               # 3. WRITE / ACTION (triggers execution)
```

> 🎤 **Interview explanation:** Almost every Spark program has the same shape: **load** data from storage into a distributed dataset, apply **lazy transformations** that describe the logic, and finish with an **action**, usually a write, that triggers the actual execution.

### 🎤 Interview explanation: the whole topic

> **Q: "What is Apache Spark, and how is it different from Hadoop MapReduce?"**
>
> "Spark is a general-purpose, in-memory, distributed compute engine. It replaces MapReduce's compute layer, not Hadoop as a whole: it still needs storage like HDFS or S3 and a cluster manager like YARN or Kubernetes. It's faster for two reasons. It keeps intermediate results in memory instead of writing to disk between steps, and it evaluates lazily, so it sees the whole DAG and can pipeline work. It also unifies batch, SQL, streaming and ML behind one API, where Hadoop needed Pig, Hive and Mahout."

**Likely follow-ups**

- **Does Spark replace Hadoop?**  
  It replaces MapReduce. HDFS (or S3) and YARN (or Kubernetes) are still used underneath.
- **Does Spark always run in memory?**  
  No. Shuffle output goes to local disk, and data that doesn't fit spills to disk. It avoids disk *between* steps where it can.
- **RDD or DataFrame?**  
  DataFrame/SQL in practice: the Catalyst optimizer and less Python serialization. RDDs only when you need low-level control.

### ✅ Key takeaways
- Spark = general purpose + in-memory + compute engine; it needs **storage + a resource manager**.
- Faster than MR because of in-memory processing **and** lazy, whole-plan optimization.
- Real projects use **DataFrames/SQL**; RDDs teach you how Spark actually works.

[⬆ Back to contents](#contents)

---

## 2. RDD Fundamentals: lazy evaluation, DAG & lineage

> **Course:** Weeks 3–4 · **Book:** Ch 2 (transformations, actions, lazy evaluation), Ch 12 "Resilient Distributed Datasets"

**In one line:** an RDD is an **immutable**, **partitioned** collection spread across the cluster's **RAM**. Spark records *how* to build it (lineage) and only runs the work when an **action** asks for a result.

### 2.1 What is an RDD?

**RDD = Resilient Distributed Dataset**, the basic unit of data in Spark Core.

| Property | Meaning |
|---|---|
| **D**istributed | Split into **partitions** spread across executors |
| **I**n-memory | Partitions live in RAM while being processed |
| **I**mmutable | Never changed in place; a transformation creates a **new** RDD |
| **R**esilient | A lost partition is **recomputed** from its lineage |

> **Memory hook: DIIR.**

> 📘 **Book insight (Ch 12), what an RDD really is:** internally every RDD is defined by **five things**:
> 1. a list of **partitions**;
> 2. a **function** to compute each partition;
> 3. a list of **dependencies** on parent RDDs (this *is* the lineage);
> 4. optionally, a **partitioner** for key-value RDDs (e.g. hash-partitioned);
> 5. optionally, **preferred locations** for each partition (e.g. the HDFS nodes holding that block, which gives data locality).
>
> Every feature in this file (lineage, recovery, locality) comes from these five properties.

> 🎤 **Interview explanation:** An **RDD**, a Resilient Distributed Dataset, is an **immutable** collection split into **partitions** across the cluster's executors. Under the hood it's defined by its partitions, a function to compute each one, its **dependencies on parent RDDs**, and optionally a partitioner and preferred locations. Those dependencies are what make it resilient.

### 2.2 HDFS block ↔ RDD partition

![Block to partition](assets/diagrams/14_block_to_partition.png)
<sub>✏️ [edit](assets/diagrams/14_block_to_partition.excalidraw)</sub>

- Reading from HDFS: **1 block → 1 partition** (1:1). All partitions of one file together form **one RDD**.
- **HDFS blocks are spread across disks; RDD partitions are spread across memory.**

> 🎤 **Interview explanation:** When Spark reads a file from HDFS, **each block becomes one partition**. A 1 GB file of 128 MB blocks gives **8 partitions**, and therefore 8 parallel tasks. Blocks live on **disk**; partitions live in executor **memory** while they're being processed.

### 2.3 Transformations vs Actions ⭐

| | **Transformation** | **Action** |
|---|---|---|
| Returns | A new **RDD** | A **local value** (list, dict, number) or a write to storage |
| Runs | **Lazily**: only recorded in the DAG | **Immediately**: executes the whole DAG |
| Examples | `map, filter, flatMap, reduceByKey, groupByKey, join, distinct` | `collect, count, take, reduce, countByValue, saveAsTextFile, foreach` |

```python
rdd1 = sc.textFile("hdfs:///data/file.txt")   # transformation: nothing runs
rdd2 = rdd1.map(lambda x: x.upper())          # transformation: added to DAG
rdd3 = rdd2.filter(lambda x: "ERROR" in x)    # transformation: added to DAG
rdd3.collect()                                # ACTION → everything above runs now
```

> 🎤 **Interview explanation:** **Transformations** like `map`, `filter` or `reduceByKey` are **lazy**: they return a new RDD and only record a step in the plan. **Actions** like `count`, `collect`, `take` or `save` **trigger execution** of the whole plan and return a result to the driver or write to storage. Nothing runs until an action is called.

### 2.4 The DAG and lazy evaluation

Every transformation adds a step to the **DAG (Directed Acyclic Graph)**, Spark's execution plan. *Directed* = data flows one way; *acyclic* = no loops.

![Lazy DAG](assets/diagrams/15_rdd_dag.png)
<sub>✏️ [edit](assets/diagrams/15_rdd_dag.excalidraw)</sub>

**Why lazy?** Spark sees the **whole plan** before doing any work:
- `textFile(2 GB).take(1)` reads only the **first partition**, not all 2 GB.
- `map → filter` are **pipelined**: each record goes through both in **one pass**, with no intermediate dataset built in between.

> ⚠️ **Correction (important):** my notes call this **"predicate push-down"** and say Spark *rearranges* the transformation steps. For **RDDs** that's not accurate. Spark can't see inside your lambdas, so it **never reorders** RDD transformations. What it does is **pipelining** + reading only what the action needs. **Real predicate push-down** belongs to the **DataFrame / SQL Catalyst optimizer**: it moves filters earlier, even **into the data source** (Parquet, JDBC), and reorders joins. That comes in the Spark SQL module.

> 🎤 **Interview explanation:** Each transformation adds a node to a **DAG**, a directed acyclic graph that is the execution plan. Because evaluation is lazy, Spark sees the full DAG first: it can **pipeline** `map` and `filter` into one pass, and `take(1)` reads only the first partition. Real query optimization such as **predicate push-down** happens for **DataFrames** through Catalyst, not for RDDs.

### 2.5 Resilience: lineage + immutability ⭐

![Lineage recovery](assets/diagrams/16_lineage_recovery.png)
<sub>✏️ [edit](assets/diagrams/16_lineage_recovery.excalidraw)</sub>

- **Lineage** = the recorded chain of transformations from the source to this RDD.
- **Immutability** guarantees the parents haven't changed, so replaying the lineage gives exactly the same partition.
- Only the **lost partition** is recomputed, not the whole dataset.

| System | Fault tolerance by |
|---|---|
| HDFS | **Replication** (store copies) |
| Spark | **Lineage + immutability** (recompute) |

> 🎤 **Interview explanation:** Spark doesn't replicate data for fault tolerance; it records **lineage**, how each partition was derived from its parents. If an executor dies, **only the lost partitions are recomputed** by replaying those steps, and because RDDs are **immutable** the replay gives exactly the same result. HDFS replicates; Spark recomputes.

### 2.6 DAG vs Lineage graph

| | Lineage graph | DAG |
|---|---|---|
| Scope | History of **one** RDD | The **whole job**: all RDDs, transformations, **stages** |
| Purpose | Fault tolerance, debugging | Execution planning and optimization |
| See it | `print(rdd.toDebugString().decode())` | Spark UI → *DAG Visualization* |

Lineage is the **foundation** the DAG is built from.

> 💡 **Tip:** to keep the Spark UI (port 4040) alive after a script finishes so you can inspect the DAG, add `from sys import stdin; stdin.readline()` at the end. Press Enter to exit.

> 🎤 **Interview explanation:** **Lineage** is the dependency history of a single RDD, used for recovery; you can print it with `toDebugString()`. The **DAG** is the execution plan for a whole job: all the RDDs, cut into stages at shuffle boundaries, which you see in the Spark UI. Lineage is the raw material the DAG is built from.

### 🎤 Interview explanation: the whole topic

> **Q: "What is an RDD, and what makes it resilient?"**
>
> "An RDD is Spark's core abstraction: an **immutable** collection split into **partitions** distributed across the executors' memory. You build RDDs with **transformations**, which are lazy and only add steps to the DAG, and you trigger execution with **actions** like `count` or `save`. It's *resilient* because Spark records the **lineage**, the chain of transformations that produced each partition. If an executor dies, Spark recomputes just the lost partitions from their parents instead of keeping replicas. Immutability is what makes that replay safe."

**Likely follow-ups**

- **Why is lazy evaluation useful?**  
  Spark sees the whole plan first, so it can pipeline narrow steps in one pass and read only what the action needs (e.g. `take(1)`).
- **Lineage vs DAG?**  
  Lineage = how one RDD was derived (used for recovery). DAG = the whole job's execution plan, cut into stages.
- **How does this compare to HDFS fault tolerance?**  
  HDFS replicates data (copies); Spark recomputes it (lineage).

### ✅ Key takeaways
- RDD = **DIIR**; 1 HDFS block → 1 partition.
- Transformations are **lazy** (they build the DAG); **actions** run it.
- Laziness enables **pipelining** and reading only what's needed. True predicate push-down is a **DataFrame** feature.
- Fault tolerance = **recompute from lineage**, not copies.

[⬆ Back to contents](#contents)

---

## 3. Spark Architecture & Spark on YARN

> **Course:** Weeks 4, 7–9 · **Book:** Ch 15 "How Spark Runs on a Cluster", Ch 16 "Developing Spark Applications", Ch 17 "Deploying Spark", Ch 18 "Monitoring and Debugging"

**In one line:** every Spark application = **one Driver** (the brain) + **many Executors** (the muscle). A cluster manager such as YARN provides the machines they run on.

### 3.1 Driver & Executors ⭐

![Driver and executors](assets/diagrams/17_driver_executors.png)
<sub>✏️ [edit](assets/diagrams/17_driver_executors.excalidraw)</sub>

| Process | Job |
|---|---|
| **Driver** | Runs your `main` code; builds the DAG; splits it into tasks; **schedules** them on executors and **monitors** them |
| **Executor** | Runs tasks on its partitions; **caches** data; reports back to the driver |

> 📘 **Book insight (Ch 15):** an executor is **dedicated to one application**. Executors are not shared between Spark apps, which is why two apps can't share cached data directly.

> 🎤 **Interview explanation:** Every Spark application has **one driver and many executors**. The **driver** runs the main program, turns the code into a DAG, splits it into tasks, and schedules and monitors them. **Executors** are processes on worker nodes that run the tasks, hold cached data and report back. Executors belong to **one application only**.

### 3.2 Entry point: SparkSession vs SparkContext

- **SparkContext (`sc`)**: the original entry point, for the **RDD** API.
- **SparkSession (`spark`)**, Spark 2.0+: the **umbrella** entry point. It contains the SparkContext, SQL, Hive support and more, and the driver uses it to track executors and their status.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("my-app")
         .master("yarn")              # "local[*]" on your laptop
         .enableHiveSupport()
         .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("ERROR")               # WARN (default) · INFO · ERROR · FATAL
```

**Two ways to run code:** interactive (`pyspark`, `spark-shell`, notebooks) or submit a job (`spark-submit my_job.py`).

> 🎤 **Interview explanation:** **SparkContext** is the original entry point for the RDD API and the connection to the cluster. Since Spark 2.0, **SparkSession** is the unified entry point: it wraps the SparkContext and adds SQL, DataFrames and Hive support. Today I create a SparkSession and use `spark.sparkContext` when I need RDDs.

### 3.3 Deploy modes: where does the Driver live? ⭐

![Deploy modes](assets/diagrams/18_deploy_modes.png)
<sub>✏️ [edit](assets/diagrams/18_deploy_modes.excalidraw)</sub>

| Mode | Driver runs on | Use for |
|---|---|---|
| **Client** | Your client / gateway machine | Dev, notebooks: you see output live |
| **Cluster** | **Inside the YARN Application Master** | **Production**: survives your laptop closing |
| **Local** | Driver + executors in **one JVM**, no cluster | Learning, unit tests |

**Executors always run on the cluster**; only the driver moves.

> 💡 **Week 6 recap:** the course also calls client mode **interactive** and cluster mode **non-interactive**. In client mode the application depends on the client/gateway machine: **if that machine or your session goes down, the application dies with it**. In cluster mode the code is packaged and submitted with `spark-submit --deploy-mode cluster`, so it keeps running independently, which is why production jobs use cluster mode.

> 📘 **Book insight (Ch 15):** in client mode the driver is far from the executors, and **every task result and scheduling message crosses the network** between your machine and the cluster. Another reason production jobs run in cluster mode.

> 🎤 **Interview explanation:** The deploy mode decides **where the driver runs**. In **client mode** it runs on the machine that submitted the job (an edge node or notebook), which suits development because you see output directly. In **cluster mode** it runs inside the **YARN Application Master**, which is what production uses. Executors always run on the cluster; **local mode** runs everything in one JVM for testing.

### 3.4 Spark on YARN: step by step (client mode)

![Spark on YARN client mode](assets/diagrams/19_spark_yarn_client.png)
<sub>✏️ [edit](assets/diagrams/19_spark_yarn_client.excalidraw)</sub>

1. You start `spark-shell` / a notebook → a **SparkSession** (and the **Driver**) is created locally.
2. The request goes to the **YARN Resource Manager**.
3. The RM creates a container on a Node Manager and launches an **Application Master**.
4. The AM **negotiates** executor containers with the RM.
5. The RM creates the containers on Node Managers and informs the AM.
6. The AM launches **executor** processes in those containers.
7. From now on the **Driver and Executors talk directly**; YARN is out of the loop.

**Cluster mode:** identical, except the **Driver runs inside the AM** instead of on your machine.

> 📘 **Book insight (Ch 15), the life of an application:**
> **Outside** Spark: client request → launch driver → driver requests executors → execution → completion (executors released).
> **Inside** Spark: your code → **logical plan** → **physical plan** → **jobs** → **stages** → **tasks**. That inside view is the next file.

> 🎤 **Interview explanation:** When I start Spark on YARN in client mode, the **driver** starts locally and asks the **Resource Manager** for an application. The RM launches an **Application Master** in a container, the AM negotiates **executor containers**, and Node Managers start the executors. From then on the **driver talks to the executors directly**. In cluster mode the only difference is that the driver runs inside the AM.

### 3.5 YARN's moving parts: who does what ⭐

![YARN job flow](assets/diagrams/44_yarn_job_flow.png)
<sub>✏️ [edit](assets/diagrams/44_yarn_job_flow.excalidraw)</sub>

Hadoop has three core components: **HDFS** for storage (NameNode + DataNodes), **MapReduce** for processing, and **YARN** ("Yet Another Resource Negotiator") for resource management. Spark replaces MapReduce but keeps using HDFS and YARN.

| YARN piece | Runs on | Job |
|---|---|---|
| **Resource Manager (RM)** | Master node, one per cluster | Owns the cluster's total CPU and memory; decides which application gets which containers |
| **Node Manager (NM)** | Every worker node | Launches and monitors the containers on its own machine; reports health to the RM |
| **Container** | Worker node | A slice of one machine's resources, e.g. *2 GB RAM + 1 vcore*. Executors and the AM run inside containers |
| **Application Master (AM)** | One container, **one per application** | A "local manager" for one application: asks the RM for more containers and tracks its tasks |

**What happens when an application is submitted** (the generic Hadoop flow from class, e.g. `hadoop jar my.jar`):

1. The request goes to the **Resource Manager**.
2. The RM picks a Node Manager and has it start a **container**.
3. An **Application Master** starts inside that container.
4. The AM asks the **NameNode** where the input file's blocks live, so it can request containers **close to the data** (data locality).
5. The AM negotiates more containers from the RM, e.g. two containers of 2 GB / 1 core on worker 1 and one of 1 GB / 1 core on worker 2.
6. The Node Managers on those workers launch the containers and keep monitoring them.

Twenty running applications means twenty Application Masters: each app manages itself, so the RM doesn't become a bottleneck.

**Mapping this to Spark:** in **cluster mode** the Spark **driver runs inside the AM container**, so the AM effectively *is* the driver. In **client mode** the driver stays on the gateway node and the AM is only a small launcher that requests executor containers.

> ⚠️ **Correction:** the class notes say "the Application Master is the driver". That's true for **cluster mode** only. In client mode (notebooks, `pyspark` shell) the driver runs on the gateway machine, and the AM just asks YARN for executors on its behalf.

**The lab cluster, in numbers** (from the Resource Manager UI in class):

| Item | Value |
|---|---|
| Worker nodes | 3, each with 64 GB RAM, of which ~50 GB is given to YARN |
| Cluster total | **151 GB** memory, **90 vcores** |
| Smallest container YARN will hand out | `<memory: 1024 MB, vCores: 1>` |
| Largest container | `<memory: 8192 MB, vCores: 4>` |

Asking for a 12 GB executor on this cluster would fail, because no single container can be bigger than 8 GB. That is why executor sizing (see [Performance Tuning §2](03_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced)) always starts from the container limits.

> 💡 **YARN as an operating system:** YARN shares one cluster among many teams. The **Capacity Scheduler** splits it into queues, e.g. 60% for *sales* and 40% for *marketing*, so one team's heavy job can't starve the other.

> 📘 **Book insight (Ch 17 "Deploying Spark"):** Spark can run on several cluster managers: its own standalone manager, **YARN**, Kubernetes (and the older Mesos). Spark code doesn't change between them; only the `--master` setting and how resources are requested do. YARN is the natural choice when you already run Hadoop, because it gives you data locality with HDFS.

> 🎤 **Interview explanation:** YARN has a **Resource Manager** on the master that owns all cluster resources, and a **Node Manager** on every worker that launches and monitors **containers**, which are slices of CPU and memory. Each application gets its own **Application Master** in a container; it asks the NameNode where the data lives and requests containers near that data from the RM. For Spark in cluster mode, the driver runs inside the AM; in client mode the driver stays on the gateway and the AM only requests executors.

### 3.6 Uber mode (a MapReduce idea worth knowing)

**Definition:** in **uber mode**, a job that is *very small* runs entirely **inside the Application Master's own container**, instead of asking YARN for more containers. Allocating new containers takes seconds, which is wasted time for a tiny job.

YARN uses uber mode only when all of these hold (from the Week 8 FAQ):

| Check | Default limit |
|---|---|
| Uber mode switched on | `mapreduce.job.ubertask.enable = true` |
| Map tasks | ≤ 9 |
| Reduce tasks | 0 or 1 |
| Input size | ≤ one HDFS block (128 MB) |
| Resources | The work fits inside the AM's container |

> ⚠️ **Precision:** the property names start with `mapreduce.`, and that's the clue: **uber mode is a MapReduce feature**. Spark on YARN doesn't use it. A Spark application always has a driver and asks for executors (even a tiny one). The closest Spark equivalent for small work is **local mode** (`master("local[*]")`).

> 🎤 **Interview explanation:** Uber mode is a MapReduce-on-YARN optimization: if a job is tiny (a few map tasks, at most one reducer, input under one block), the Application Master runs the tasks inside its own container, which avoids the cost of allocating new containers. It's a MapReduce feature, not a Spark one; for small Spark work you'd use local mode instead.

### 3.7 Watching your application: Resource Manager UI, Spark UI & History Server

| Tool | Shows | Available |
|---|---|---|
| **Resource Manager UI** (YARN, port 8088 by default) | Every application on the cluster: status, queue, memory and vcores used | While the cluster runs |
| **Spark UI** (driver, port 4040 by default) | One application in detail: Jobs, Stages, **Storage** (cached data), Environment, **Executors**, **SQL** (query plans) | **Only while the application is running** |
| **Spark History Server** | The same Spark UI pages, rebuilt from event logs | **After the application finishes** (`spark.stop()`) |

A running application doesn't appear in the History Server until it is stopped, and a stopped application has no live Spark UI. So you use the **Spark UI while it runs** and the **History Server afterwards**. In class, the Spark UI was reached through the Resource Manager UI by clicking the application's *ApplicationMaster* link.

**Dynamic allocation** (enabled on the lab cluster): an application starts with a minimum number of executors (lab: 2) and Spark **adds executors when tasks are waiting and removes idle ones**, up to a maximum (lab: 10). When `orders_df.count()` ran on the 1.1 GB file, the Executors tab showed new executors joining to finish the 9 tasks faster. The switches are `spark.dynamicAllocation.enabled`, `spark.dynamicAllocation.minExecutors` and `spark.dynamicAllocation.maxExecutors`.

> ⚠️ **Correction to my notes:** I wrote that "for every **job**, 2 executors are kicked off". The minimum applies to the **application**: executors stay allocated across all of its jobs, and Spark only scales between min and max as the backlog of tasks grows or executors sit idle.

> 🔗 Static vs dynamic allocation, with the settings and the shuffle-file catch, is covered in full in [§3.8](#38-static-vs-dynamic-resource-allocation-).

> 💡 **Lab tip:** the course's lab exposes the UIs through an SSH tunnel and the FoxyProxy browser extension (`ssh -ND 2222 <user>@<gateway>`). The Week 7 FAQ adds a simpler route: open the Resource Manager link the lab provides and click through to your application. Week 9 suggests a cleaner way to explore the Spark UI: the free **Databricks Community Edition** (one small cluster; the Spark UI opens from the cluster's drop-down menu).

> 📘 **Book insight (Ch 18 "Monitoring and Debugging"):** the History Server only works if the application wrote **event logs** while it ran: set `spark.eventLog.enabled=true` and `spark.eventLog.dir` to a shared location. When a job is slow, the book's routine is: check the **Jobs** tab for the slow job, drill into its **Stages** for skewed or slow tasks, then look at the **Executors** tab for memory, GC time and spills.

> 🎤 **Interview explanation:** I use three tools. The **Resource Manager UI** shows every application on the YARN cluster and how much memory and vcores each uses. The **Spark UI** shows one running application in depth: jobs, stages, cached data in the Storage tab, executors and SQL plans. Once the application stops, its Spark UI disappears and I use the **History Server**, which rebuilds the same pages from event logs. With dynamic allocation on, the Executors tab also shows executors being added and removed as load changes.

### 3.8 Static vs dynamic resource allocation ⭐

There are two ways for an application to get its executors.

| | **Static allocation** | **Dynamic allocation** |
|---|---|---|
| How | You fix the resources up front: number of executors, cores per executor, memory per executor | Spark grows and shrinks the number of executors **while the application runs** |
| Executors | Held for the **whole application**, busy or idle | Between a **min** and a **max**, following the workload |
| Good for | Predictable production jobs with tight deadlines | Shared clusters, notebooks, jobs with uneven stages |
| Downside | Idle executors waste cluster capacity | Ramp-up delay; executors with cached data can't be released |

**Requesting static resources** (dynamic allocation switched off), in code as in the class notebook:

```python
spark = SparkSession.builder \
    .config("spark.dynamicAllocation.enabled", "false") \
    .config("spark.executor.instances", "2") \
    .config("spark.executor.cores", "2") \
    .config("spark.executor.memory", "2g") \
    .master("yarn").getOrCreate()

spark.sparkContext.defaultParallelism   # 4 = 2 executors × 2 cores
```

or with `spark-submit` flags (`--num-executors 2 --executor-cores 2 --executor-memory 2G --conf spark.dynamicAllocation.enabled=false`).

![Dynamic allocation timeline](assets/diagrams/62_dynamic_allocation.png)
<sub>✏️ [edit](assets/diagrams/62_dynamic_allocation.excalidraw)</sub>

**How dynamic allocation decides** (defaults checked on Spark 3.5):

- **Scale up:** when tasks have been waiting for **1 s** (`schedulerBacklogTimeout`), Spark requests 1 more executor; if they are still waiting a second later (`sustainedSchedulerBacklogTimeout`), it requests 2, then 4, then 8, never above `maxExecutors`.
- **Scale down:** an executor idle for **60 s** (`executorIdleTimeout`) is returned to YARN, never below `minExecutors`.

| Property | Default | Meaning |
|---|---|---|
| `spark.dynamicAllocation.enabled` | `false` (the lab cluster turns it on) | Switch |
| `spark.dynamicAllocation.minExecutors` | `0` | Floor (lab: 2) |
| `spark.dynamicAllocation.maxExecutors` | unlimited | Ceiling (lab: 10). **Always set it on a shared cluster** |
| `spark.dynamicAllocation.initialExecutors` | = `minExecutors` | Count at startup; `--num-executors`, if given, becomes the starting count |
| `spark.dynamicAllocation.executorIdleTimeout` | `60s` | Idle time before release |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout` | infinite | Executors holding **cached data** are never released by default |
| `spark.dynamicAllocation.shuffleTracking.enabled` | `true` | Keeps executors whose shuffle files are still needed |

**The catch: shuffle files.** Executors write shuffle output to their local disk and the next stage reads it from there. Before Spark can remove an executor, those files must stay available. Spark does this with either the **external shuffle service** (`spark.shuffle.service.enabled=true`, a NodeManager add-on on YARN that serves the files after the executor is gone) or **shuffle tracking** (Spark 3.0+, on by default: executors holding needed shuffle files simply aren't released).

> ⚠️ **Correction (course summary):** it says static allocation leaves resources idle, and "to overcome this limitation, spark-submit can be used". `spark-submit` is only a **launcher**: it can start an application with static *or* dynamic allocation. What removes idle resources is **dynamic allocation**. `spark-submit` is simply the production way to pass either kind of resource request.

> 💡 Dynamic allocation changes **how many** executors you have; their **size** still comes from `--executor-cores` and `--executor-memory`, so [executor sizing](03_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced) still applies. Databricks **autoscaling** is a different, cluster-level feature that adds and removes worker **machines**.

> 🎤 **Interview explanation:** With static allocation I fix the number, cores and memory of executors and the application holds them until it ends, even when idle. Dynamic allocation scales executors at runtime: when tasks wait about a second it requests 1, then 2, 4, 8 more up to `maxExecutors`, and releases executors idle for 60 seconds down to `minExecutors`. Because executors hold shuffle files, it needs the external shuffle service or Spark 3's shuffle tracking. I use dynamic allocation on shared clusters and always cap `maxExecutors`; for strict-deadline jobs static allocation avoids the ramp-up.

### 3.9 `spark-submit`: launching applications on a cluster ⭐

**Definition:** `spark-submit` is the command-line tool that **packages your program with its settings and launches it on a cluster**: it starts the driver and the cluster manager provides the executors.

**Why it's needed:** notebooks are for developing logic, interactively and in client mode. Once the code works, it's saved as a `.py` file and run on a schedule (e.g. by Airflow) with nobody watching. `spark-submit` does what the notebook did for you:

1. **Picks the cluster** (`--master yarn`, `k8s://…`, `local[*]`). The same code runs anywhere.
2. **Picks where the driver runs** (`--deploy-mode client` or `cluster`, see [§3.3](#33-deploy-modes-where-does-the-driver-live-)).
3. **Requests resources** before anything starts.
4. **Ships dependencies** (`--py-files`, `--jars`, `--packages`, `--files`).
5. **Sets up the environment** (Hadoop/YARN config, classpath) and starts the driver JVM, plus the Python process for PySpark.

![spark-submit flow](assets/diagrams/63_spark_submit_flow.png)
<sub>✏️ [edit](assets/diagrams/63_spark_submit_flow.excalidraw)</sub>

**The class's commands** (`prog1.py` reads `orders_1gb.csv`, prints the partition count and runs a `group by`):

```bash
# Client mode: results print in your terminal
spark3-submit \
  --master yarn \
  --num-executors 3 \
  --executor-cores 4 \
  --executor-memory 2G \
  --conf spark.dynamicAllocation.enabled=false \
  prog1.py

# Cluster mode: the driver runs on a worker node, so output goes to the YARN logs
spark3-submit \
  --deploy-mode cluster \
  --master yarn \
  --num-executors 3 --executor-cores 4 --executor-memory 2G \
  --driver-memory 2G --driver-cores 2 \
  --conf spark.dynamicAllocation.enabled=false \
  --verbose \
  prog1.py
```

| Option | Meaning |
|---|---|
| `--master` | Cluster manager: `yarn`, `k8s://…`, `spark://host:7077`, `local[*]` |
| `--deploy-mode` | `client` (default; driver on the machine you submit from) or `cluster` (driver inside the cluster) |
| `--num-executors`, `--executor-cores`, `--executor-memory` | Static resource request |
| `--driver-memory`, `--driver-cores` | Driver size (default 1 GB). Must be set here, not in code: the driver JVM is already running when your code executes |
| `--conf key=value` | Any Spark property |
| `--py-files` / `--jars` / `--packages` / `--files` | Dependencies to ship to every node |
| `--verbose` | Prints the final configuration, useful to check which values won |

**Where settings come from**, highest priority first (verified in class, and as the book describes):

1. **In the code**: `SparkSession.builder.config(...)` / `SparkConf`
2. **`spark-submit`** flags and `--conf`
3. **`spark-defaults.conf`**, cluster-wide defaults (lab: `/etc/spark3/conf/spark-defaults.conf`)

Because code wins, a common practice is to **keep resource settings out of the code** (no hard-coded `.master()` or memory) and pass them through `spark-submit`, so the same script can run small in dev and large in production.

**Script checklist:** create the session with `getOrCreate()`, read arguments from `sys.argv`, call `spark.stop()` at the end. In cluster mode, `print()` output goes to the YARN container logs: `yarn logs -applicationId <id>`. Finished applications appear in the **History Server**.

> 💡 **Lab specifics (Week 9 FAQ):** on the course cluster, `spark-submit` runs Spark 2 and **`spark3-submit`** runs Spark 3 (or prefix with `SPARK_MAJOR_VERSION=3`); only Spark 3 applications show up in the Spark 3 History Server. The boilerplate also sets `spark.shuffle.useOldFetchProtocol=true`, a compatibility switch for the lab's older shuffle service that fixes "Job aborted due to stage failure" errors there. It isn't something you'd normally set.

> 📘 **Book insight (Ch 16 "Developing Spark Applications"):** the book recommends developing logic interactively, then packaging it as a script or JAR launched with `spark-submit`, and keeping environment-specific settings (master, resources) **outside** the code so the same application can be deployed unchanged. It also lists the same order of precedence: properties set directly on `SparkConf` come first, then `spark-submit` flags, then `spark-defaults.conf`.

> 🎤 **Interview explanation:** `spark-submit` is Spark's launcher. I pass the script or JAR, the cluster manager with `--master`, client or cluster mode with `--deploy-mode`, resources like executors, cores and memory, and dependencies with `--py-files` or `--packages`. It sets up the environment, starts the driver, and the cluster manager provides executors. It's needed because production jobs run on a schedule in cluster mode, and some settings like driver memory must be fixed before the JVM starts. For precedence: code beats `spark-submit`, which beats `spark-defaults.conf`, so I keep resources out of the code.

### 🎤 Interview explanation: the whole topic

> **Q: "What happens when you submit a Spark application on YARN?"**
>
> "Every Spark application has one **driver** and many **executors**. The driver runs my main code, builds the DAG and schedules tasks; executors run the tasks and cache data. On YARN, `spark-submit` asks the Resource Manager for an Application Master. The AM requests executor containers, YARN launches executors in them, and from then on the driver talks to the executors directly. In **client mode** the driver runs on my gateway machine, which suits notebooks and debugging. In **cluster mode** it runs inside the AM on the cluster, which is what we use in production."

**Likely follow-ups**

- **SparkSession vs SparkContext?**  
  SparkContext is the RDD-level entry point; SparkSession (2.0+) wraps it together with SQL/Hive and is the single entry point today.
- **What if an executor dies?**  
  The driver reschedules its tasks elsewhere and lost partitions are recomputed from lineage (cached data on it must be rebuilt).
- **What if the driver dies?**  
  The application fails, because the driver holds the plan and scheduling state. In cluster mode YARN can retry the AM attempt.
- **Who is the Application Master in Spark?**  
  In cluster mode the driver runs inside the AM container. In client mode the driver is on the gateway node and the AM only requests executors.
- **Does Spark use uber mode?**  
  No. Uber mode is a MapReduce optimization; Spark always runs a driver plus executors (use local mode for small work).
- **Where do you see a finished application's jobs?**  
  In the Spark History Server, as long as event logging was enabled. The live Spark UI exists only while the app runs.
- **Static vs dynamic allocation?**  
  Static holds a fixed set of executors for the whole application; dynamic scales between min and max with the task backlog and needs the external shuffle service or shuffle tracking.
- **Which wins: a config in code or in `spark-submit`?**  
  Code, then `spark-submit`, then `spark-defaults.conf`.
- **Why can't I set driver memory in my PySpark code?**  
  The driver JVM is already running when the code executes, so pass `--driver-memory` to `spark-submit`.

### ✅ Key takeaways
- **1 Driver + N Executors** per application; executors are private to that app.
- Client mode = driver on the gateway (dev); cluster mode = driver in the YARN AM (prod).
- YARN only hands out containers; once executors are up, driver ↔ executors talk directly.
- YARN = **Resource Manager** (cluster-wide) + **Node Managers** (per worker) + one **Application Master** per app; containers are bounded by YARN's min/max size.
- Uber mode is a MapReduce feature, not Spark's.
- Spark UI while running → History Server after `spark.stop()`; dynamic allocation adds and removes executors with load.
- Static allocation = fixed executors for the whole app; dynamic = scales between min/max (1 s backlog → request; 60 s idle → release).
- `spark-submit` = launcher: master, deploy mode, resources, dependencies. Precedence: code > `spark-submit` > `spark-defaults.conf`.

[⬆ Back to contents](#contents)

---

## 4. Execution: Narrow/Wide, Jobs, Stages & Tasks

> **Course:** Weeks 4, 7 · **Book:** Ch 2 (transformations), Ch 15 "How Spark Runs on a Cluster" (stages, tasks, pipelining, shuffle persistence)

**In one line:** every **action** becomes a **job**; each job is cut into **stages** at every **shuffle**; each stage runs **one task per partition**.

### 4.1 Narrow vs Wide transformations ⭐

![Narrow vs wide](assets/diagrams/20_narrow_vs_wide.png)
<sub>✏️ [edit](assets/diagrams/20_narrow_vs_wide.excalidraw)</sub>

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
3. For lookups, use a **broadcast variable** instead of a join (see [Shared Variables](#8-shared-variables-broadcast--accumulators)).

> 🎤 **Interview explanation:** In a **narrow** transformation (`map`, `filter`) each output partition depends on just **one** input partition, so no data moves and Spark pipelines the steps in memory. In a **wide** transformation (`reduceByKey`, `groupByKey`, `join`, `repartition`) an output partition needs data from **many** partitions, so Spark must **shuffle** across the network and write shuffle files to disk. Wide transformations are the expensive ones.

### 4.2 Job → Stage → Task ⭐⭐

![Job stage task](assets/diagrams/21_job_stage_task.png)
<sub>✏️ [edit](assets/diagrams/21_job_stage_task.excalidraw)</sub>

| Concept | Formula (memorize!) |
|---|---|
| **Jobs** | = number of **actions** |
| **Stages** | = number of **wide transformations + 1** (for a simple chain) |
| **Tasks** | = number of **partitions** (in each stage) |
| **Shuffles** | = stages − 1 |

> 💡 Some actions launch hidden extra jobs. For example `sortBy`/`sortByKey` first run a quick **sampling job** to decide range boundaries, so you may see one more job in the UI than expected.

> 🎤 **Interview explanation:** Spark's execution hierarchy: **each action creates a job**; each job is split into **stages at shuffle boundaries**, so stages = wide transformations + 1; and **each stage runs one task per partition** in parallel. So two actions on a pipeline with one `reduceByKey` over 8 partitions gives two jobs of two stages with 8 tasks each, minus any stages Spark can skip.

### 4.3 Stages in detail

![Word count stages](assets/diagrams/22_stages_wordcount.png)
<sub>✏️ [edit](assets/diagrams/22_stages_wordcount.excalidraw)</sub>

- A **stage** = a group of tasks that can run **without a shuffle**. Spark cuts the DAG at every **shuffle boundary**.
- **ShuffleMapStage**: the narrow work before a shuffle. Its output is written to local disk as **shuffle files** (in DataFrame plans this appears as an `Exchange`).
- **ResultStage**: reads the shuffled data and produces the final result.
- Stages run **one after another**; tasks **within** a stage run **in parallel**.

> 📘 **Book insight (Ch 15), shuffle persistence:** because shuffle files stay on disk, if you run **another action** on the same data, Spark **reuses** them instead of redoing the earlier stages. In the Spark UI those stages show as **"skipped"**. This automatic reuse is *not* the same as caching (see [Caching](#7-caching--persistence)).

> 📘 **Book insight (Ch 15, 19), how many partitions?** A common rule of thumb is **2–3 tasks per CPU core** in the cluster. Too few partitions leaves cores idle; far too many adds scheduling overhead and tiny files.

> 🎤 **Interview explanation:** A **stage** is a set of tasks that run without a shuffle. The stage before a shuffle is a **ShuffleMapStage** that writes shuffle files to local disk; the final stage is the **ResultStage** that reads them and produces the result. Stages run in sequence; tasks within a stage run in parallel. Because shuffle files persist, a second action can reuse them, which shows up as **skipped stages** in the UI.

### 4.4 Worked example: how many tasks does `df.distinct().count()` run? ⭐

![distinct count stages](assets/diagrams/54_distinct_count_stages.png)
<sub>✏️ [edit](assets/diagrams/54_distinct_count_stages.excalidraw)</sub>

The class ran `orders_df.distinct().count()` on `orders_1gb.csv` (1.1 GB, 25.8 million rows) and read the answer off the Spark UI:

| Stage | Tasks | What each task does |
|---|---|---|
| 1. Read + local distinct | **9** (1.1 GB ÷ 128 MB ≈ 9 blocks → 9 partitions) | Reads one partition and removes duplicates **within it** (a "map-side" distinct) so less data has to move |
| 2. Shuffle + global distinct | **200** (`spark.sql.shuffle.partitions`, default 200) | Receives all copies of the same row (rows are routed by hash) and keeps one; then counts its unique rows |
| 3. Final count | **1** | Adds up the 200 partial counts into one number for the driver |

So the flow is **9 tasks → 200 tasks → 1 task**. Two things to notice:

- **Any wide transformation on a DataFrame produces 200 shuffle partitions by default**, whether your data is 2 MB or 2 TB. Tune `spark.sql.shuffle.partitions` to the data size.
- The local distinct in stage 1 is what makes this cheap: each 128 MB partition collapsed to just 68,883 unique rows before the shuffle.

> 💡 **Why the numbers in your own UI may differ:** depending on the Spark version and plan, the final count is sometimes folded into the 200-task stage (the Week 7 FAQ counts 9 + 200 = 209 tasks). On Spark 3.x, **Adaptive Query Execution (AQE)** is on by default and **coalesces** small shuffle partitions after the shuffle, so you may see far fewer than 200 tasks, e.g. a single partition for a tiny result. That's also why two shuffles in one query don't always add up to 200 + 200 tasks. The Week 9 FAQ adds two more reasons a `groupBy` may not show 200 tasks: nothing runs until an action, and `show()` only computes enough to display a few rows.

> 🎤 **Interview explanation:** For `distinct().count()` on a 1.1 GB file, Spark first runs one task per input partition, 9 here, and each does a local distinct to shrink the data. Then it shuffles by row hash into 200 partitions, the default `spark.sql.shuffle.partitions`, where each task finishes the global distinct and counts its rows. A final single task adds the partial counts. So it's roughly 9, then 200, then 1 task. On Spark 3, AQE may coalesce those 200 shuffle partitions into fewer.

### 🎤 Interview explanation: the whole topic

> **Q: "How does Spark turn my code into jobs, stages and tasks?"**
>
> "Each **action** creates a **job**. Spark splits the job's DAG into **stages** wherever a **shuffle** is needed, i.e. at every wide transformation like `reduceByKey`, `join` or `repartition`. Inside a stage, narrow transformations such as `map` and `filter` are pipelined, and Spark runs **one task per partition**, all in parallel. So jobs equal actions, stages equal wide transformations plus one, and tasks equal partitions. Shuffles write to disk and move data across the network, so the main tuning goal is fewer and smaller shuffles."

**Likely follow-ups**

- **Narrow vs wide?**  
  Narrow: each output partition depends on one input partition (no shuffle). Wide: depends on many (shuffle, new stage).
- **How would you reduce shuffling?**  
  Filter early, use reduceByKey/aggregateByKey instead of groupByKey, and broadcast small tables instead of joining.
- **What are 'skipped stages' in the UI?**  
  Shuffle output already on disk from an earlier job is reused, so those stages don't run again.
- **Why 200 tasks after a shuffle?**  
  `spark.sql.shuffle.partitions` defaults to 200 for DataFrames; tune it to the data size (AQE can coalesce it automatically in Spark 3).

### ✅ Key takeaways
- Narrow = no shuffle, pipelined in memory · Wide = shuffle to disk + a new stage.
- **Jobs = actions · Stages = wide + 1 · Tasks = partitions.**
- Shuffle files are reused automatically across actions ("skipped stages").
- DataFrame shuffles default to **200** partitions; `distinct().count()` on 9 input partitions ≈ 9 → 200 → 1 tasks.

[⬆ Back to contents](#contents)

---

## 5. Key RDD Operations & Pair RDDs

> **Course:** Week 4 · **Book:** Ch 12 "Resilient Distributed Datasets", Ch 13 "Advanced RDDs" (key-value aggregations)

**In one line:** know which operations **shuffle**, which return to the **driver**, and always prefer **`reduceByKey`** over **`groupByKey`**.

### 5.1 Word count, the "hello world"

```python
rdd    = spark.sparkContext.textFile("/data/input.txt")    # Stage 1 begins
words  = rdd.flatMap(lambda line: line.split(" "))         # narrow
pairs  = words.map(lambda w: (w.lower(), 1))               # narrow → pair RDD
counts = pairs.reduceByKey(lambda x, y: x + y)             # WIDE → Stage 2
counts.saveAsTextFile("/data/output")                      # ACTION → Job 1
```

> 🎤 **Interview explanation:** Word count shows the whole model: `textFile` reads lines, `flatMap` splits them into words, `map` makes `(word, 1)` pairs, `reduceByKey` sums the counts per word, and the action saves the result. Everything up to `map` is **one stage**; `reduceByKey` introduces a **shuffle and a second stage**.

### 5.2 `parallelize()`: test logic on small data

```python
nums = sc.parallelize(range(1, 11), numSlices=4)   # any Python iterable
nums.getNumPartitions()                            # → 4
```
🏭 **Industry practice:** develop on a small `parallelize()` sample, then swap in `textFile(...)` for the real TB-scale data.

> 🎤 **Interview explanation:** `parallelize` turns a **local Python collection on the driver** into a distributed RDD, optionally with a chosen number of partitions. It's mainly used to **test logic on small samples** before pointing the same code at real data with `textFile` or a DataFrame reader.

### 5.3 Pair RDDs

An RDD of **2-element tuples**, e.g. `("hello", 1)`. `reduceByKey`, `groupByKey`, `sortByKey` and `join` work **only** on pair RDDs.
⚠️ A pair RDD is not a Python `dict`: a dict has unique keys, a pair RDD can repeat them.

> 🎤 **Interview explanation:** A **pair RDD** is an RDD of **key-value tuples**. It unlocks the by-key operations (`reduceByKey`, `groupByKey`, `sortByKey`, `join`) that partition and aggregate by key. Unlike a Python dict, **keys can repeat** across the RDD.

### 5.4 `reduce()` vs `reduceByKey()` ⭐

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

> 🎤 **Interview explanation:** `reduce` is an **action**: it combines all elements into **one value** and returns it to the driver. `reduceByKey` is a **wide transformation** on a pair RDD: it combines values **per key** and returns a new **distributed RDD**, so processing can continue in parallel.

### 5.5 `reduceByKey()` vs `groupByKey()` ⭐⭐

![reduceByKey vs groupByKey](assets/diagrams/23_rbk_vs_gbk.png)
<sub>✏️ [edit](assets/diagrams/23_rbk_vs_gbk.excalidraw)</sub>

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

> 🎤 **Interview explanation:** Both group data by key, but `reduceByKey` does a **map-side combine** first, aggregating within each partition before the shuffle, so far less data crosses the network. `groupByKey` ships **every value** and builds the full list on one executor, which can cause **out-of-memory** errors on skewed keys. I default to `reduceByKey`, or `aggregateByKey` when the result type differs.

### 5.6 Other operations you'll use daily

| Operation | Type | Note |
|---|---|---|
| `countByValue()` | Action | = `map((x,1))` + `reduceByKey`, but returns a **dict on the driver**: no more parallel processing. Use it only for small final results |
| `sortByKey(ascending=False)` | Wide | Sorts by key only |
| `sortBy(lambda x: x[1], ascending=False)` | Wide | Sorts by **any** expression → more flexible |
| `take(n)` | Action | Safe peek at the data |
| `collect()` | Action | Brings **all** data to the driver → OOM risk. ❌ avoid in production |
| `saveAsTextFile(path)` | Action | ✅ Write big results to HDFS/S3 instead of collecting |

**Python `map`/`reduce` vs Spark's:** both are **higher-order functions** (they take a function as input). Python's run on **one machine**; Spark's run **distributed**.

> 🎤 **Interview explanation:** A few rules of thumb. `countByValue` is handy but returns a **dict to the driver**, so only use it for small results. `sortBy` sorts by any expression, `sortByKey` only by key. `take(n)` is the safe way to peek. `collect()` brings **everything to the driver** and can crash it, so in production I **write results out** instead.

### 🎤 Interview explanation: the whole topic

> **Q: "What's the difference between reduceByKey and groupByKey?"**
>
> "Both are wide transformations on pair RDDs, but `reduceByKey` combines values **on each partition before the shuffle**, like a MapReduce combiner, so only one partial result per key per partition crosses the network. `groupByKey` ships **every** value and builds the full list on one executor. That means more network I/O, and out-of-memory errors when a key is skewed. So I use `reduceByKey`, or `aggregateByKey` when the output type differs, for example (sum, count) for averages. I'd only use `groupByKey` when I truly need all the values together and each key has few of them."

**Likely follow-ups**

- **reduce vs reduceByKey?**  
  `reduce` is an action returning one value to the driver; `reduceByKey` is a transformation returning an RDD with one value per key.
- **Why avoid collect()?**  
  It pulls the whole dataset into driver memory and can crash it. Use `take(n)` or write the output out.
- **countByValue vs map + reduceByKey?**  
  `countByValue` is an action returning a dict on the driver, fine for small final results. `reduceByKey` keeps the result distributed for further processing.

### ✅ Key takeaways
- `reduce` = action (one value); `reduceByKey` = wide transformation (per key).
- **Prefer `reduceByKey` / `aggregateByKey` over `groupByKey`.**
- Never `collect()` big data; use `take()` or write it out.

[⬆ Back to contents](#contents)

---

## 6. Partitioning: parallelism, `repartition()` & `coalesce()`

> **Course:** Week 4 · **Book:** Ch 13 "Advanced RDDs" (coalesce, repartition, custom partitioning), Ch 19 "Performance Tuning"

**In one line:** partitions = units of parallelism. Use **`repartition`** to increase or balance them (full shuffle), and **`coalesce`** to reduce them cheaply (no full shuffle).

### 6.1 How many partitions do I have?

| Function | Meaning |
|---|---|
| `sc.defaultParallelism` | Default partition count for `parallelize()`; usually = **total cores** in the cluster |
| `sc.defaultMinPartitions` | Minimum for `textFile()` = `min(defaultParallelism, 2)`, so **usually 2** |
| `rdd.getNumPartitions()` | Partitions in this RDD |

**Example:** a 1 GB HDFS file → 1024 / 128 = **8 blocks → 8 partitions**. A 50 MB file is 1 block, but you'll see **2 partitions** because of `defaultMinPartitions`.
💡 Split size depends on the filesystem: **HDFS = 128 MB**, **local FS = 32 MB**.

> 🎤 **Interview explanation:** The initial partition count comes from the **input**: files on HDFS get **one partition per block**, with a default minimum of **two** for `textFile`, and `parallelize` uses `defaultParallelism`, typically the total cores. You check it with `getNumPartitions()`. A good target is **2–3 tasks per CPU core**.

### 6.2 `repartition()` vs `coalesce()` ⭐

![repartition vs coalesce](assets/diagrams/24_repartition_vs_coalesce.png)
<sub>✏️ [edit](assets/diagrams/24_repartition_vs_coalesce.excalidraw)</sub>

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

> 🎤 **Interview explanation:** `repartition` does a **full shuffle** and can increase or decrease the count, giving **evenly sized** partitions, so I use it to add parallelism or fix skew. `coalesce` only **reduces** partitions by merging existing ones on the same executor **without a full shuffle**, so it's cheap. I typically use it before writing output to avoid many small files.

### 🎤 Interview explanation: the whole topic

> **Q: "What's the difference between repartition and coalesce, and how many partitions should I have?"**
>
> "`repartition(n)` does a **full shuffle** and can increase or decrease the number of partitions, giving evenly sized ones. I use it to raise parallelism or fix skew. `coalesce(n)` only **decreases** partitions by merging existing ones on the same executor, without a full shuffle. It's much cheaper, so I use it before writing output to avoid lots of small files. A good starting point is 2–3 tasks per CPU core in the cluster. The initial partition count comes from the input splits (one per HDFS block, minimum two for `textFile`)."

**Likely follow-ups**

- **Is coalesce narrow or wide?**  
  Narrow by default; `coalesce(n, shuffle=True)` behaves like repartition and is wide.
- **How do you handle data skew?**  
  Repartition, use a custom partitioner, or 'salt' hot keys (add a random suffix, aggregate, then aggregate again).
- **What decides the initial partitions?**  
  Input splits (HDFS blocks) for files; `defaultParallelism` for `parallelize()`.

### ✅ Key takeaways
- HDFS blocks decide the starting partition count (minimum 2 for `textFile`).
- `repartition` = full shuffle, even sizes · `coalesce` = local merge, cheap, decrease only.
- Aim for roughly **2–3 tasks per core**; fix skew with `repartition` or a custom partitioner.

[⬆ Back to contents](#contents)

---

## 7. Caching & Persistence

> **Course:** Week 4 (DataFrames & tables: Week 7, see Spark SQL §10) · **Book:** Ch 19 "Performance Tuning" (temporary data storage / caching)

**In one line:** every action re-runs the DAG from the start. **`cache()` / `persist()`** keep an RDD you reuse, so the next action reads it instead of recomputing it.

### 7.1 The problem: multiple actions

```python
rdd2 = rdd1.map(...).filter(...)    # expensive
rdd2.count()                        # Job 1: runs the whole DAG
rdd2.take(5)                        # Job 2: runs the whole DAG AGAIN
```

| Reused automatically? | |
|---|---|
| ✅ **Shuffle files** | Output of a shuffle is on disk; later actions reuse it ("**skipped stages**" in the UI) |
| ❌ **Narrow results** | Recomputed every time, unless you `cache()` / `persist()` |

![Why cache](assets/diagrams/25_cache_flow.png)
<sub>✏️ [edit](assets/diagrams/25_cache_flow.excalidraw)</sub>

> 🎤 **Interview explanation:** Every **action re-executes the DAG** from the source. Spark automatically reuses **shuffle files** (that's why stages show as *skipped*), but anything computed by narrow transformations is **recomputed each time**. If an expensive dataset feeds several actions, that's wasted work unless you cache it.

### 7.2 `cache()` vs `persist()`

| | `cache()` | `persist(level)` |
|---|---|---|
| Where | Memory only (RDD default `MEMORY_ONLY`) | You choose: memory, disk, both, serialized, replicated |
| Relation | `cache()` = `persist()` with the default level | More flexible |

- Both are **lazy**: they only *mark* the RDD. The data is stored the **first time an action computes it**.
- Remove it with `rdd.unpersist()`. When memory is full, Spark evicts **least recently used (LRU)** partitions.

```python
from pyspark import StorageLevel
rdd2.persist(StorageLevel.MEMORY_AND_DISK)
```

> 🎤 **Interview explanation:** `cache()` is `persist()` with the **default level**, memory-only for RDDs; `persist()` lets you **choose the level**. Both are **lazy**: data is stored the first time an action computes it, and `unpersist()` frees it. I cache right **after the expensive steps** and only when the data is reused by **more than one action**.

### 7.3 Storage levels

| Level | Where | When |
|---|---|---|
| `MEMORY_ONLY` | RAM | **RDD default**; fastest. Partitions that don't fit are **recomputed** when needed |
| `MEMORY_AND_DISK` | RAM, spill to disk | Data may not fit in memory, and recomputing is expensive |
| `MEMORY_ONLY_SER` / `MEMORY_AND_DISK_SER` | Serialized | Saves memory, costs CPU (Scala/Java) |
| `DISK_ONLY` | Disk | Memory very limited |
| `OFF_HEAP` | Outside the JVM heap | Less garbage collection; needs configuration |
| `*_2`, `DISK_ONLY_3` | + 2 or 3 replicas | Faster recovery if an executor dies |

> ⚠️ **Correction:** my notes say Spark "silently skips caching" when memory is short. More precisely, **only the partitions that don't fit** are skipped and later **recomputed** from lineage. That's why `MEMORY_AND_DISK` is often safer.

> 💡 **PySpark detail:** Python RDD data is always stored **serialized** (pickled), so the `_SER` variants make no difference there. **DataFrame** `cache()` defaults to **memory-and-disk**, not memory-only.

> 📘 **Book insight (Ch 19), when caching helps vs hurts:** caching is worth it when the **same dataset is reused** many times, e.g. interactive exploration or iterative ML that loops over the same data. It is **not free**: storing data costs memory (which competes with execution memory) plus serialization time. Caching something used only once just slows the job down. Cache **after** the expensive steps, and `unpersist()` when you're done.

> 🎤 **Interview explanation:** Storage levels trade speed against memory and safety. **MEMORY_ONLY** is fastest, but partitions that don't fit are recomputed. **MEMORY_AND_DISK** spills them to disk instead. **Serialized** levels save memory at a CPU cost, **DISK_ONLY** is for tight memory, and the **_2** variants replicate for faster recovery. When unsure, I use MEMORY_AND_DISK.

> 🔗 **Continued for DataFrames and tables:** Week 7 went much deeper into caching with DataFrames and Spark tables: what the Storage tab shows, why a cache sometimes isn't used, `CACHE TABLE`, `REFRESH TABLE` and the five `StorageLevel` flags. See [Spark SQL §10: Caching DataFrames & Spark Tables](02_Spark_SQL_and_DataFrames.md#10-caching-dataframes--spark-tables).

### 🎤 Interview explanation: the whole topic

> **Q: "When would you cache an RDD or DataFrame, and what's the difference between cache and persist?"**
>
> "Every action recomputes the DAG from the source, so if the same expensive dataset is used by two or more actions (iterative algorithms, or several reports from one cleaned dataset), I cache it after the expensive steps. `cache()` is just `persist()` with the default level, which is memory-only for RDDs. `persist()` lets me pick memory-and-disk, disk-only, serialized or replicated levels. Both are lazy: data is stored the first time an action computes it. I `unpersist()` when I'm done, because cached data competes with execution memory."

**Likely follow-ups**

- **What if the data doesn't fit in memory?**  
  With MEMORY_ONLY the partitions that don't fit aren't cached and are recomputed when needed; MEMORY_AND_DISK spills them to disk instead.
- **Is caching ever harmful?**  
  Yes. Caching data used once wastes memory and time, and can cause spills or GC pressure.
- **Doesn't Spark reuse anything automatically?**  
  Shuffle files, yes ('skipped stages'). Narrow results, no.

### ✅ Key takeaways
- Cache only data reused by **2+ actions**; cache it **after** the expensive transformations.
- `cache()` = `persist(MEMORY_ONLY)` for RDDs; prefer `MEMORY_AND_DISK` when unsure.
- Shuffle files are reused automatically; narrow results are not.

[⬆ Back to contents](#contents)

---

## 8. Shared Variables: Broadcast & Accumulators

> **Course:** Week 4 · **Book:** Ch 14 "Distributed Shared Variables"

**In one line:** **broadcast** = ship read-only data to every executor **once**; **accumulator** = let executors **add** to a value that only the driver **reads**.

Normally every task gets its own copy of any variable used in a function, and changes never come back to the driver. Shared variables fix both problems.

| | Broadcast | Accumulator |
|---|---|---|
| Direction | Driver → executors | Executors → driver |
| Executors can | **Read** only | **Add** only |
| Copies | **One per executor** (not one per task) | **One** value on the driver |
| Typical use | Lookup tables, small join tables, stop-word lists | Counters and sums: bad records, blank lines |

### 8.1 Broadcast variables

![Broadcast variable](assets/diagrams/26_broadcast_variable.png)
<sub>✏️ [edit](assets/diagrams/26_broadcast_variable.excalidraw)</sub>

```python
boring = {"the", "a", "is", "of"}
bc = sc.broadcast(boring)                              # create on the driver
clean = words.filter(lambda w: w not in bc.value)      # read with .value
```

> ⚠️ **Syntax fix:** `.value` is a **property**, not a method. For a dict use `bc.value[key]` or `bc.value.get(key)`, **not** `bc.value(key)`.

> 📘 **Book insight (Ch 14):** without broadcasting, a variable referenced in a closure is serialized and **sent with every single task**. With thousands of tasks, a 50 MB lookup table means gigabytes of network traffic. A broadcast is sent **once per executor** and cached there, then reused by every task and across actions.

> 🎤 **Interview explanation:** A **broadcast variable** is **read-only** data that the driver sends to **each executor once**, instead of shipping it with every task. It's ideal for lookup tables or reference data used inside transformations. You create it with `sc.broadcast()` and read it with `.value`.

### 8.2 Broadcast join (map-side join) ⭐

![Broadcast join](assets/diagrams/27_broadcast_join.png)
<sub>✏️ [edit](assets/diagrams/27_broadcast_join.excalidraw)</sub>

- **Normal join:** both sides are shuffled so matching keys meet. Wide, new stage, expensive.
- **Broadcast join:** copy the **small** table to every executor and join with a simple `map` lookup. **No shuffle**. Same idea as Hive's map-side join.

```python
customers = dict(customers_rdd.collect())          # small → {cust_id: name}
bc_cust = sc.broadcast(customers)
joined = orders_rdd.map(lambda o: (o[0], o[2], bc_cust.value.get(o[2])))
```

> 💡 With DataFrames Spark does this **automatically** for tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB default), or when you force it with `broadcast(df)`.

> 🎤 **Interview explanation:** A **broadcast join** avoids shuffling a big table. When one side is **small**, Spark copies it in full to every executor, and each partition of the big table does a **local lookup**, so there's **no shuffle and no extra stage**. DataFrames do it automatically below a size threshold (10 MB by default), or you can hint it with `broadcast()`.

### 8.3 Accumulators

![Accumulator](assets/diagrams/28_accumulator.png)
<sub>✏️ [edit](assets/diagrams/28_accumulator.excalidraw)</sub>

```python
blank_lines = sc.accumulator(0)

def check(line):
    if line.strip() == "":
        blank_lines.add(1)

rdd.foreach(check)            # foreach is an ACTION
print(blank_lines.value)      # read on the driver only
```

> 📘 **Book insight (Ch 14), the exactly-once rule:** Spark guarantees each task updates an accumulator **exactly once only inside actions**. Inside **transformations** (e.g. `map`), a task that is retried, re-run by speculative execution, or recomputed for a second action **adds again**, so the count can be inflated. Use accumulators in `foreach`, or treat transformation-side counts as approximate. In Scala/Java you can also give an accumulator a **name** so it appears in the Spark UI.

> 🎤 **Interview explanation:** An **accumulator** is a shared counter that tasks can only **add to**; only the **driver reads** the final value. It's useful for metrics such as counting bad records. Spark guarantees **exactly-once** updates only inside **actions** like `foreach`; inside transformations, retried or recomputed tasks can **double-count**.

### 🎤 Interview explanation: the whole topic

> **Q: "What are broadcast variables and accumulators?"**
>
> "They're Spark's two kinds of shared variables. A **broadcast variable** is read-only data the driver sends **once per executor** instead of with every task, typically a lookup table. It also enables a **broadcast join**: when one side of a join is small, copy it to every executor and look it up locally, which avoids shuffling the big table. An **accumulator** goes the other way: tasks can only **add** to it and only the driver can read the total, which makes it handy for counters like bad records. Updates are guaranteed exactly once only inside actions; inside transformations, retries can double-count."

**Likely follow-ups**

- **When does Spark broadcast-join automatically?**  
  With DataFrames, when a table is under `spark.sql.autoBroadcastJoinThreshold` (10 MB default). You can force it with `broadcast(df)`.
- **Can executors read an accumulator?**  
  No. Tasks only add; the value is read on the driver.
- **Why not just use a normal Python variable?**  
  Each task gets its own copy and changes never return to the driver. Large variables are also re-sent with every task.

### ✅ Key takeaways
- Broadcast = read-only, **once per executor** → use it for lookups and small-table joins.
- Broadcast join removes the shuffle entirely when one side is small.
- Accumulators: executors add, the driver reads; reliable only when updated inside **actions**.

[⬆ Back to contents](#contents)

---
