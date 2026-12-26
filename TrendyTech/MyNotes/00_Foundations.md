# 00 · Foundations: Big Data, HDFS, YARN & MapReduce

> [📒 Index](README.md) · [01 · Spark Core & RDDs](01_Spark_Core_and_RDDs.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Background for Spark. These topics are kept short and focus on the ideas Spark reuses: blocks → partitions, data locality, shuffle, combiner, YARN containers.

## Contents

- [1. Big Data & Data Engineering Basics](#1-big-data--data-engineering-basics)
- [2. HDFS – Distributed Storage](#2-hdfs--distributed-storage)
- [3. YARN – Resource Management](#3-yarn--resource-management)
- [4. MapReduce – and why it was replaced](#4-mapreduce--and-why-it-was-replaced)

---

## 1. Big Data & Data Engineering Basics

> **Course:** Week 1

**In one line:** big data is too large for one machine, so we spread both **storage** and **compute** across a **cluster**.

### 1.1 What makes data "big"? The 5 V's

| V | Meaning | Example |
|---|---|---|
| **Volume** | Too large for one machine | Petabytes of sensor or social media data |
| **Variety** | Structured, semi-structured, unstructured | DB tables · CSV/JSON/XML · images, logs, video |
| **Velocity** | Speed at which new data arrives | iPhones sold in the last hour during a sale |
| **Veracity** | Quality / correctness | Missing or malformed records |
| **Value** | Business insight we can extract | Decisions driven by the data |

> 🎤 **Interview explanation:** When I say big data, I mean data that breaks a single machine on at least one of the 5 V's: **volume** (too big), **velocity** (arrives too fast) or **variety** (structured, semi-structured and unstructured). **Veracity** and **value** remind us that the data must be trustworthy and useful. In practice, if one server can't store or process it in time, it's a big data problem.

### 1.2 Monolithic vs Distributed

| | Monolithic | Distributed |
|---|---|---|
| Shape | One big machine | A **cluster** of ordinary machines (nodes) |
| Scaling | **Vertical**: bigger CPU or RAM | **Horizontal**: add more nodes |
| Limit | Hardware ceiling; 2× cost ≠ 2× speed | Near-linear scaling |
| Failure | One box down = everything down | Designed to survive node failures |

A **resource** = **CPU cores** (compute) + **RAM** (memory) + **disk** (storage).

> 🎤 **Interview explanation:** A monolithic system scales **vertically**: you buy a bigger machine, which hits a hardware ceiling, costs more per unit of performance and is a single point of failure. A distributed system scales **horizontally**: you add commodity nodes, get near-linear growth and survive node failures. Hadoop and Spark are built on the distributed model.

### 1.3 Stages of a data pipeline

![Data pipeline stages](assets/diagrams/01_de_workflow.png)
<sub>✏️ [edit](assets/diagrams/01_de_workflow.excalidraw)</sub>

> 🎤 **Interview explanation:** A typical pipeline has five stages: **sources** like databases, APIs and logs; **ingestion** in batch or streaming; **storage** in a data lake or warehouse; **processing** with tools like Spark, dbt or SQL; and **serving** to BI, ML or APIs. Spark usually sits in the processing stage, but it can also handle ingestion.

### 1.4 Schema on Write vs Schema on Read

| | Schema on **Write** | Schema on **Read** |
|---|---|---|
| Schema checked | While **writing** | While **reading** |
| Typical system | OLTP DBs, data warehouses (Redshift, Snowflake) | Data lakes (S3 + Athena, HDFS + Hive) |
| Strength | Clean, trusted data | Ingest **any** data fast, worry about structure later |
| Weakness | Slow to onboard new data | Bad data found only at query time |

> 💡 **Analogy:** schema on write is a **library**: a book is catalogued before it goes on a shelf. Schema on read is a **storage room**: throw the boxes in, check what's inside when you open one.

> 🎤 **Interview explanation:** **Schema on write** validates the structure as data is loaded, so warehouses like Redshift or Snowflake give clean, fast queries but are slow to onboard new sources. **Schema on read** stores raw data first and applies the schema at query time, as in a data lake queried with Athena or Hive. That's flexible, but bad data only surfaces when someone queries it.

### 1.5 Serverless vs Serverful (Managed)

| | Serverless | Serverful (Managed / Dedicated) |
|---|---|---|
| Resources | None dedicated | Dedicated, always-on cluster |
| Pricing | **Pay as you go** | **Fixed**, based on configuration |
| Use when | Light or ad-hoc workloads; performance not critical | Heavy, frequent jobs; predictable performance needed |
| Examples | **Athena** (~$5 per TB scanned), Synapse Serverless | **Redshift**, Synapse Dedicated pools |

> 💡 Because Athena bills by data **scanned**, storing data as **compressed, partitioned Parquet** cuts both cost and run time. Athena then reads only the columns and partitions a query needs.

> 🎤 **Interview explanation:** **Serverless** means no dedicated cluster and you pay per use. Athena, for example, charges by data scanned, which suits ad-hoc or light workloads. **Serverful** (managed) means a dedicated cluster like Redshift, with a fixed cost and predictable performance for heavy, frequent jobs. With Athena, Parquet plus partitioning lowers the bill because less data is scanned.

### 🎤 Interview explanation: the whole topic

> **Q: "What is big data, and why can't we just use one big server?"**
>
> "Big data is data we can't store or process on one machine in reasonable time, usually described by the 5 V's: volume, variety, velocity, veracity and value. Scaling one server up (vertical scaling) hits a hardware and cost ceiling, and that server is a single point of failure. So we scale **out**: a cluster of ordinary machines where both storage and compute are distributed, and adding nodes adds capacity almost linearly. That's the idea behind Hadoop, and Spark builds on it."

**Likely follow-ups**

- **Vertical vs horizontal scaling?**  
  Vertical = a bigger machine (limited, expensive, single point of failure). Horizontal = more machines (near-linear, fault tolerant).
- **Schema on read vs schema on write?**  
  Write: validated on load (warehouses, clean and fast queries). Read: structure applied at query time (data lakes, flexible ingestion).
- **When would you pick Athena over Redshift?**  
  Athena (serverless, pay per TB scanned) for ad-hoc or light queries; Redshift (dedicated cluster) for heavy, frequent workloads that need predictable performance.

### ✅ Key takeaways
- Big data ⇒ **distributed** storage + compute, scaled **horizontally**.
- Data lakes use **schema on read**; warehouses use **schema on write**.
- Serverless = pay per use; managed = fixed cost, predictable performance.

[⬆ Back to contents](#contents)

---

## 2. HDFS – Distributed Storage

> **Course:** Week 2

**In one line:** HDFS splits files into **128 MB blocks**, stores **3 copies** of each across DataNodes, and keeps the "where is what" map on the **NameNode**.

> Why this matters for Spark: when Spark reads from HDFS, **1 block → 1 RDD partition → 1 task**. Block size directly controls Spark's parallelism.

### 2.1 Architecture: Master / Slave

![HDFS architecture](assets/diagrams/02_hdfs_architecture.png)
<sub>✏️ [edit](assets/diagrams/02_hdfs_architecture.excalidraw)</sub>

- **NameNode (master)** holds the **metadata**, also called *block mapping info*: which blocks make up a file and which DataNodes hold them, plus permissions (`rwx` = `4 2 1` for **u**ser / **g**roup / **o**thers).
- **DataNodes (slaves)** store the actual blocks.
- The client asks the NameNode **where** the blocks are, then reads or writes them **directly** on the DataNodes.
- 📖 **Analogy:** a 1000-page book. The **index page** is the NameNode; the **pages** are the DataNodes.

**Blocks:** 64 MB in Hadoop v1 and 128 MB in v2+. A 500 MB file → 128 + 128 + 128 + **116** MB = **4 blocks** (the last block takes only the space it needs).

> 🎤 **Interview explanation:** HDFS is **master–slave**. The **NameNode** holds only metadata: which blocks make up each file, where they live, and the permissions. **DataNodes** store the actual 128 MB blocks. A client asks the NameNode where the blocks are, then reads or writes them **directly** on the DataNodes, so data never flows through the NameNode.

### 2.2 Why 128 MB? ⭐

![Block size trade-off](assets/diagrams/03_block_size.png)
<sub>✏️ [edit](assets/diagrams/03_block_size.excalidraw)</sub>

Block size and the number of blocks work against each other. Too small overloads the NameNode with metadata; too large kills parallelism. 128 MB is the balance point.

> 🎤 **Interview explanation:** Block size is a trade-off. Small blocks create millions of metadata entries and overload the NameNode's memory; very large blocks mean few blocks and therefore little parallelism. **128 MB** balances the two, and in Spark it also means each partition, and therefore each task, processes about 128 MB.

### 2.3 Fault tolerance

| Failure | Handled by |
|---|---|
| **DataNode** dies | **Heartbeats** (every 3 s) + **replication factor 3**. Under-replicated blocks are re-copied to healthy nodes |
| **NameNode** dies | **Checkpointing** + **High Availability** (Standby NN, Journal Nodes) |
| NameNode **overloaded** | **Federation** |

> ⚠️ **Correction:** my notes say a DN is marked dead after *10 missed heartbeats*. The real Hadoop default is about **10.5 minutes** without a heartbeat. The long timeout prevents a short network blip from triggering a re-replication storm.

> 🎤 **Interview explanation:** HDFS handles three kinds of trouble differently. A **DataNode failure** is detected through missed heartbeats, and its blocks are re-replicated from the surviving copies. A **NameNode failure** is covered by checkpointing plus a hot standby (HA). A NameNode that's simply **overloaded** is scaled out with Federation.

#### 2.3.1 FsImage, Edit Logs & Checkpointing ⭐

| File | What | DB analogy |
|---|---|---|
| **FsImage** | Snapshot of the whole namespace | Full backup |
| **Edit Logs** | Every change **since** the snapshot | Write-ahead log (WAL) |

Latest state = FsImage + replayed Edit Logs. Merging them is heavy work, so the **Secondary/Standby NN** does it in the background. That merge is **checkpointing**.

![Checkpointing](assets/diagrams/04_checkpointing.png)
<sub>✏️ [edit](assets/diagrams/04_checkpointing.excalidraw)</sub>

> ⚠️ **Correction:** my notes say "every 30 seconds". The default is **every 1 hour** or **after 1 million transactions**, whichever comes first.

> 🎤 **Interview explanation:** The NameNode keeps two files: the **FsImage**, a snapshot of the namespace, and the **edit log**, every change since that snapshot, like a database WAL. Replaying a huge edit log on restart would be slow, so a Secondary or Standby NameNode periodically merges them into a fresh FsImage. That merge is **checkpointing**, by default every hour or every million transactions.

#### 2.3.2 High Availability: Quorum Journal Nodes

If the FsImage and Edit Logs live in one shared folder, that folder becomes a single point of failure. The fix is a **quorum** (odd number) of Journal Nodes.

![NameNode HA](assets/diagrams/05_namenode_ha.png)
<sub>✏️ [edit](assets/diagrams/05_namenode_ha.excalidraw)</sub>

> ⚠️ **Correction:** Hadoop 3 allows **several Standby** NameNodes, but still only **one Active** NN per namespace. Several *active* NNs exist only with Federation.

> 🎤 **Interview explanation:** For **high availability** there's an **Active** and a **Standby** NameNode. The active writes every edit to a quorum of **Journal Nodes** (usually 3 or 5), and an edit is committed once a **majority** confirms it. The standby continuously reads those edits, so it's always in sync, and **ZooKeeper** triggers automatic failover within seconds if the active dies. DataNodes report to both.

#### 2.3.3 Federation: scaling the NameNode

![Federation](assets/diagrams/06_federation.png)
<sub>✏️ [edit](assets/diagrams/06_federation.excalidraw)</sub>

> 🎤 **Interview explanation:** **Federation** solves scale, not failure. Instead of one NameNode holding all the metadata in memory, several **independent NameNodes each own part of the namespace**, say `/sales` and `/hr`, while sharing the same pool of DataNodes. Each can still have its own HA standby.

### 2.4 Rack awareness

A **rack** = servers sharing one switch and power supply, so the whole rack can fail together.

![Rack awareness](assets/diagrams/07_rack_awareness.png)
<sub>✏️ [edit](assets/diagrams/07_rack_awareness.excalidraw)</sub>

| Strategy | Problem |
|---|---|
| All copies on one rack | Rack dies → data lost |
| All copies on different racks | Every write crosses racks → slow |
| ✅ **Balanced** (default) | 2 copies on one rack + 1 on another |

> 🎤 **Interview explanation:** **Rack awareness** is the replica placement policy. The first copy goes on the writer's node, the second on a node in a **different rack**, and the third on another node in that **second rack**. You survive the loss of a whole rack while paying for only **one cross-rack transfer** per write.

### 2.5 Erasure coding (Hadoop 3)

Stores **parity blocks** instead of full copies; a lost block is mathematically **rebuilt** from the rest.

![Erasure coding](assets/diagrams/08_erasure_coding.png)
<sub>✏️ [edit](assets/diagrams/08_erasure_coding.excalidraw)</sub>

> 💡 Erasure coding saves storage but costs CPU to rebuild and loses data locality, so it's used for **cold** data. Hot data keeps 3× replication.

> 🎤 **Interview explanation:** **Erasure coding** in Hadoop 3 replaces full copies with **parity**. With RS-6-3, six data blocks get three parity blocks, so the storage overhead drops from **200% to 50%**, and any three lost blocks can be rebuilt. The cost is CPU to reconstruct and less data locality, so it's used for **cold data**; hot data keeps 3× replication.

### 2.6 Other must-know terms

- **Gateway / Edge node** ⭐: the secure, client-facing entry point. Users log in here, never directly to the NameNode or DataNodes. (In the course lab we log in to the gateway node.)
- **Speculative execution** ⭐: launches a **duplicate** of a slow ("straggler") task on another node. Whichever copy finishes first wins; the other is killed.
  > ⚠️ My notes call this "delegation". The original task actually keeps running alongside the backup copy. Spark has the same feature: `spark.speculation` (off by default).
- **Config files:** `core-site.xml` (common settings, e.g. NN address) · `hdfs-site.xml` (replication, block size) · `mapred-site.xml` (MapReduce) · `yarn-site.xml` (YARN).

```bash
hadoop fs -ls /                               # same as: hdfs dfs -ls /
hadoop fs -mkdir -p /user/<me>/dir1/dir2
hadoop fs -put local.txt /user/<me>/data      # local → HDFS
hadoop fs -get /user/<me>/data/file.txt .     # HDFS  → local
hadoop fs -cp data/bigLog.txt datanew         # HDFS  → HDFS
```

> 🎤 **Interview explanation:** Three terms come up often. The **edge/gateway node** is the secure entry point where users log in and submit jobs, instead of touching master nodes. **Speculative execution** runs a backup copy of a straggler task and keeps whichever finishes first (Spark supports it too). And the core **config files** are `core-site`, `hdfs-site`, `mapred-site` and `yarn-site.xml`.

### 🎤 Interview explanation: the whole topic

> **Q: "Explain the HDFS architecture and how it handles failures."**
>
> "HDFS is master–slave. Files are split into 128 MB blocks, and each block is replicated three times across **DataNodes**. The **NameNode** stores only metadata: which blocks make up a file and where they live. A client asks the NameNode for block locations, then reads directly from the DataNodes. DataNodes send heartbeats; if one goes silent, the NameNode re-replicates its blocks elsewhere. The NameNode itself is protected by checkpointing (FsImage + edit logs) and by High Availability: a standby NameNode kept in sync through a quorum of Journal Nodes, with ZooKeeper doing automatic failover."

**Likely follow-ups**

- **Why 128 MB blocks?**  
  Smaller blocks overload NameNode metadata; larger blocks reduce parallelism. 128 MB balances the two.
- **HA vs Federation?**  
  HA = a standby NameNode for *failure*. Federation = several active NameNodes splitting the namespace for *scale*.
- **What is rack awareness?**  
  Replica placement across racks: 2 copies on one rack, 1 on another. Survives a rack failure with only one cross-rack write.
- **Why does this matter for Spark?**  
  1 HDFS block → 1 RDD partition → 1 task, so block layout drives Spark's parallelism and data locality.

### ✅ Key takeaways
- NN = metadata, DN = data; the client reads data **directly** from DNs.
- 128 MB blocks × replication 3; block count drives Spark's partition count.
- NN failure → checkpointing + HA (Journal Node quorum); NN overload → Federation.

[⬆ Back to contents](#contents)

---

## 3. YARN – Resource Management

> **Course:** Weeks 2–3 · **Book:** Ch 15 (cluster managers)

**In one line:** YARN (*Yet Another Resource Negotiator*) decides **who gets how much CPU and RAM** on the cluster. Spark asks YARN for its executors.

### 3.1 Hadoop v1 and why it broke

In v1, one **JobTracker** (master) did resource negotiation, scheduling **and** monitoring for **every** job. **TaskTrackers** (one per DataNode) just ran the tasks.

| v1 problem | Cause |
|---|---|
| **Scalability** | Beyond about **4,000 nodes** the JobTracker became the bottleneck |
| **Under-utilization** | **Fixed** map slots and reduce slots: map jobs waited while reduce slots sat idle |
| **MapReduce only** | No other engine could run on the cluster |

> 🎤 **Interview explanation:** In Hadoop 1 a single **JobTracker** did resource management, scheduling and monitoring for every job, so it became a bottleneck at around **4,000 nodes**. Resources were split into **fixed map and reduce slots**, so one kind sat idle while the other was overloaded. And the cluster could **only run MapReduce**.

### 3.2 Hadoop v2: YARN splits the work

| Responsibility | Hadoop v1 | Hadoop v2 (YARN) |
|---|---|---|
| Scheduling | JobTracker | **Resource Manager (RM)**: master |
| Monitoring | JobTracker | **Application Master (AM)**: **one per application** |
| Task execution | TaskTracker | **Node Manager (NM)**: slave, one per node |
| Resource unit | Fixed slots | **Container** = memory + CPU, any size |

![YARN job flow](assets/diagrams/09_yarn_job_flow.png)
<sub>✏️ [edit](assets/diagrams/09_yarn_job_flow.excalidraw)</sub>

**How YARN fixes v1:** the RM only schedules, and one AM per app monitors (instead of one JobTracker for everything). It can run Spark, Tez and others, not just MR. Containers are flexible, so the cluster is fully used.

> 🎤 **Interview explanation:** YARN splits the JobTracker's job. The **Resource Manager** only schedules resources cluster-wide. Each application gets its own **Application Master** to negotiate containers and monitor its tasks. A **Node Manager** on every machine launches and watches **containers**, flexible bundles of CPU and memory. That design is what lets Spark run on a Hadoop cluster.

### 3.3 Uber mode (Uberization)

If a job is small enough to fit inside the **AM's own container**, the AM runs the tasks itself instead of requesting more containers. That saves container start-up time.

> 💡 Off by default (`mapreduce.job.ubertask.enable=false`). "Small" by default means fewer than 10 maps, at most 1 reducer, and input under one block.

> 📘 **Book insight (Ch 15):** be careful with the word "driver" or "master". The **cluster manager** (e.g. YARN) has its *own* master (the RM) and workers (NMs), which are **machines**. Spark's **driver** and **executors** are **processes** that run *inside* the containers the cluster manager hands out. Two separate layers of master/worker.

> 🎤 **Interview explanation:** **Uber mode** is an optimization for tiny MapReduce jobs. If a job is small enough, the Application Master runs the tasks **inside its own container** instead of asking YARN for new ones, which saves container start-up time. It's off by default.

### 🎤 Interview explanation: the whole topic

> **Q: "What is YARN, and how does an application get resources?"**
>
> "YARN is Hadoop's resource manager. It splits the old JobTracker's job into three roles: the **Resource Manager** schedules cluster resources, one **Application Master** per application negotiates containers and monitors its tasks, and a **Node Manager** on each machine launches and watches the containers. A container is a slice of CPU and memory. When I submit an app, the RM starts its AM in a container, the AM asks the RM for more containers, and the tasks (or, for Spark, the executors) run inside them."

**Likely follow-ups**

- **What problems did YARN solve?**  
  JobTracker scalability (around 4K nodes), fixed map/reduce slots wasting resources, and MapReduce-only clusters.
- **What is a container?**  
  A bundle of memory + CPU cores on one node, allocated by the RM.
- **What is uber mode?**  
  A tiny MR job runs inside the AM's own container instead of requesting new ones.

### ✅ Key takeaways
- **RM** = scheduling · **AM** = monitoring (1 per app) · **NM** = execution · **container** = CPU + RAM.
- Spark on YARN = Spark's driver and executors live in YARN containers (see [Spark Architecture](02_Spark_on_a_Cluster.md#1-spark-architecture--deploy-modes)).

[⬆ Back to contents](#contents)

---

## 4. MapReduce – and why it was replaced

> **Course:** Week 3

**In one line:** MapReduce processes data in parallel with **map → shuffle/sort → reduce**, but it writes to **disk** between every job, and that's exactly what Spark fixes.

> Why learn this for Spark: shuffle, partitioner, combiner and data locality are the **same ideas** inside Spark. `reduceByKey` is basically "MapReduce with a combiner".

### 4.1 Principle of data locality ⭐

> **Move the code to the data, not the data to the code.**

A mapper runs on each DataNode that holds a block of the input. Shipping KBs of code is far cheaper than shipping GBs of data.

> 🎤 **Interview explanation:** **Data locality** means moving the computation to the data, not the data to the computation. The framework schedules each mapper on a node that already stores its block, so only a few KB of code cross the network instead of GBs of data. Spark uses the same idea through each partition's **preferred locations**.

### 4.2 The full flow ⭐

![MapReduce flow](assets/diagrams/10_mapreduce_flow.png)
<sub>✏️ [edit](assets/diagrams/10_mapreduce_flow.excalidraw)</sub>

| Step | Does what |
|---|---|
| **Map** | Applies logic per record. Gives **parallelism** |
| **Partition** | Chooses the reducer for each key, via a **consistent** hash (`hash(key) % reducers`) |
| **Combiner** | Optional **local reduce** on the mapper node → less network traffic |
| **Shuffle** | Moves mapper output over the **network** to the reducers |
| **Sort** | Groups the same keys together on the reducer |
| **Reduce** | Final aggregation → output in HDFS (`_SUCCESS` + `part-r-00000`) |

> 🎤 **Interview explanation:** A MapReduce job has two phases. In the **map phase**, each block is read as key-value records, the mapper transforms them, a **partitioner** hashes each key to a reducer, and an optional **combiner** pre-aggregates locally. Then the **shuffle** moves the data across the network, it's **sorted** so equal keys are grouped, and **reducers** write the final output to HDFS.

### 4.3 Counting mappers & reducers ⭐

| Quantity | Equals |
|---|---|
| Mappers | No. of **blocks** (input splits) |
| Mappers in parallel | Up to the no. of **nodes / containers** |
| Reducers | **You decide**. Default = **1** |
| Partitions | No. of **reducers** |

> ⚠️ **Correction:** my notes say reducers default to 0. The default is **1**. Setting **0** is a deliberate choice for jobs that need no aggregation (e.g. a filter); then shuffle and sort are **skipped** and the mapper output is the final output.

If the reducer is a bottleneck, first push more work to the mappers (they run in parallel), then add reducers.

> 🎤 **Interview explanation:** The number of **mappers** equals the number of input splits, roughly one per block, and how many run at once depends on the available containers. The number of **reducers** is set by the developer (default 1) and equals the number of output partitions. Setting it to **zero** gives a map-only job that skips shuffle and sort.

### 4.4 Combiner: use with caution ⚠️

A combiner is safe only if the function is **associative** `(A+B)+C = A+(B+C)` **and commutative** `A+B = B+A`.

| Operation | Safe? |
|---|---|
| sum, count, max, min | ✅ |
| average | ❌ `avg(avg(1,2), avg(3)) = 2.25`, but `avg(1,2,3) = 2` |

> 💡 **Fix for average:** emit `(sum, count)` pairs and divide only in the reducer. Spark computes averages the same way internally.

> 🎤 **Interview explanation:** A **combiner** is a mini-reducer on the mapper side that cuts shuffle traffic. It's only correct when the operation is **associative and commutative**, like sum, count, min or max. Average isn't, because an average of averages is wrong, so you emit `(sum, count)` pairs and divide at the end.

### 4.5 Why Spark replaced MapReduce

1. **Slow:** every job reads from and writes to **disk**.
2. **Hard to code:** many lines of Java even for a word count.
3. **Batch only**, no interactive mode, and you must force every problem into map → reduce.

![MR vs Spark disk I/O](assets/diagrams/11_mr_vs_spark_io.png)
<sub>✏️ [edit](assets/diagrams/11_mr_vs_spark_io.excalidraw)</sub>

> 🎤 **Interview explanation:** MapReduce writes to HDFS after every job, so a pipeline of *n* jobs costs about **2n disk round trips**. It's also verbose to code, batch-only and not interactive. Spark keeps intermediate data **in memory** and optimizes the **whole DAG**, which is why it replaced MapReduce as the compute engine.

### 🎤 Interview explanation: the whole topic

> **Q: "Walk me through a MapReduce job."**
>
> "Input is split, one split per block, and a **mapper** runs on the node that holds each block (data locality). Mappers emit key-value pairs; a **partitioner** hashes each key to pick a reducer, and an optional **combiner** pre-aggregates locally. Then the **shuffle** moves the data over the network, it's **sorted** so equal keys are grouped, and **reducers** aggregate it and write to HDFS. The weakness is that every job writes to disk, so chained jobs are slow. That's the main thing Spark improves."

**Likely follow-ups**

- **When is a combiner unsafe?**  
  When the function isn't associative and commutative, e.g. average. Emit (sum, count) instead.
- **Can you have zero reducers?**  
  Yes, for map-only jobs such as filters. Shuffle and sort are then skipped.
- **Why is Spark faster?**  
  It keeps intermediate data in memory and optimizes the whole DAG lazily, instead of 2 disk I/Os per MR job.

### ✅ Key takeaways
- Map gives **parallelism**; reduce gives **aggregation**; the shuffle in between is the expensive part.
- Combiners (and Spark's `reduceByKey`) need associative + commutative functions.
- A chain of n MR jobs means **2n** disk I/Os; Spark keeps intermediate data in **memory**.

[⬆ Back to contents](#contents)

---

**Next:** [01 · Spark Core & RDDs](01_Spark_Core_and_RDDs.md) →
