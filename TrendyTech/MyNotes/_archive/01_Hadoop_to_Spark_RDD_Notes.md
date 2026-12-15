# From Hadoop to Spark RDDs: My Study Notes

> **Course:** TrendyTech – Ultimate Big Data Masters Program (Weeks 1–4)
> **Sources:** my handwritten notes, plus the course summaries in `..\weeks\week1-4\notes`, plus extra explanations added while studying
> **Last updated:** 2026-12-13

### How to read these notes

- The notes follow one story: **why** we needed Hadoop, **how** Hadoop works, **what was wrong** with it, and **how Spark fixes it**. Read them top to bottom the first time, then use the Cheat Sheet (Section 13) for revision.
- 💡 **Deep dive** boxes add detail that goes beyond the course.
- ⚠️ **Correction** boxes mark places where my handwritten notes were simplified or not fully accurate.
- ⭐ marks interview favourites.
- The diagrams are written in **Mermaid**. They render automatically on GitHub and in Obsidian. In VS Code, install the *"Markdown Preview Mermaid Support"* extension and open the preview (`Ctrl+Shift+V`).

---

## Table of Contents

0. [The Big Picture](#0-the-big-picture)
1. [Data Engineering Foundations](#1-data-engineering-foundations)
2. [HDFS – Distributed Storage](#2-hdfs--distributed-storage)
3. [YARN – Resource Management](#3-yarn--resource-management)
4. [MapReduce – Distributed Compute (the old way)](#4-mapreduce--distributed-compute-the-old-way)
5. [Apache Spark – Introduction](#5-apache-spark--introduction)
6. [RDD – The Heart of Spark Core](#6-rdd--the-heart-of-spark-core)
7. [Spark Architecture & Spark on YARN](#7-spark-architecture--spark-on-yarn)
8. [Narrow vs Wide Transformations, Jobs, Stages & Tasks](#8-narrow-vs-wide-transformations-jobs-stages--tasks)
9. [Important RDD Operations](#9-important-rdd-operations)
10. [Partitions: Parallelism, repartition() & coalesce()](#10-partitions-parallelism-repartition--coalesce)
11. [Caching & Persistence](#11-caching--persistence)
12. [Shared Variables: Broadcast & Accumulator](#12-shared-variables-broadcast--accumulator)
13. [Cheat Sheet & Revision](#13-cheat-sheet--revision)
14. [Interview Questions](#14-interview-questions)
15. [Glossary](#15-glossary)

---

## 0. The Big Picture

Every big data system has to solve **three** problems. Hadoop answered them with three components; Spark replaces only the compute part.

```mermaid
flowchart TB
    subgraph Problem["Three problems of Big Data"]
        P1["Where do I STORE huge data?"]
        P2["How do I PROCESS it fast?"]
        P3["Who MANAGES the cluster's CPU and RAM?"]
    end
    subgraph Hadoop["Hadoop answer"]
        H1["HDFS<br/>distributed storage"]
        H2["MapReduce<br/>distributed compute"]
        H3["YARN<br/>resource manager"]
    end
    subgraph Modern["Modern answer"]
        M1["HDFS / S3 / ADLS / GCS"]
        M2["Apache Spark"]
        M3["YARN / Kubernetes / Mesos / Standalone"]
    end
    P1 --> H1 --> M1
    P2 --> H2 --> M2
    P3 --> H3 --> M3
```

> 🔑 **Key idea:** Spark is a **plug-and-play compute engine**. It brings no storage and no resource manager of its own, so it needs two partners: **storage** (local disk, HDFS, S3 and so on) and a **resource manager** (YARN, Kubernetes, Mesos).

---

## 1. Data Engineering Foundations

### 1.1 Monolithic vs Distributed systems

| | Monolithic | Distributed |
|---|---|---|
| Shape | One big machine | A cluster of many ordinary machines (nodes) |
| Scaling | **Vertical**: add more CPU or RAM to the same box | **Horizontal**: add more nodes |
| Limit | Hardware ceiling; 2× cost ≠ 2× performance | Close to linear scaling |
| Failure | One machine down means the whole system is down | Built to survive node failures |

Big data = data described by the **5 V's**: **Volume, Variety** (structured, semi-structured, unstructured), **Velocity, Veracity** (quality) and **Value**.

### 1.2 The data engineering workflow (stages of a data pipeline)

```mermaid
flowchart LR
    A["1. Sources<br/>DBs, APIs, logs, IoT"] --> B["2. Ingestion<br/>batch / streaming"]
    B --> C["3. Storage<br/>Data Lake / DWH"]
    C --> D["4. Processing<br/>Spark, dbt, SQL"]
    D --> E["5. Serving<br/>BI, ML, APIs"]
```

### 1.3 Schema on Write vs Schema on Read

| | Schema on **Write** | Schema on **Read** |
|---|---|---|
| When is the schema checked? | While **writing** the data | While **reading** the data |
| Typical system | OLTP databases, OLAP data warehouses (Redshift, Snowflake) | Data Lakes (S3 + Athena, HDFS + Hive) |
| Pros | Clean, trusted data; fast queries | Ingest **anything** quickly without worrying about structure |
| Cons | Slow to onboard new or changing data | Bad data is found only at query time |

> 💡 **Analogy:** Schema on write is a **library** where a book must be catalogued before it goes on the shelf. Schema on read is a **storage room** where you throw boxes in and work out what's inside when you open one.

### 1.4 Serverless vs Serverful (Managed / Dedicated)

| | Serverless | Serverful (Managed) |
|---|---|---|
| Resources | No dedicated resources | Dedicated resources (a cluster that is always on) |
| Pricing | **Pay as you go** (per query or per data scanned) | **Fixed**, based on the resource configuration |
| Use when | Performance is not critical, workload is light or ad hoc | Predictable performance is needed, heavy or frequent jobs |
| Examples | **Amazon Athena** (about **$5 per TB scanned**), Synapse Serverless | **Amazon Redshift**, Synapse Dedicated pools |

> 💡 **Deep dive, Athena cost:** Athena charges by data **scanned**, so storing data as **compressed, partitioned Parquet** cuts the bill heavily. Athena reads only the columns and partitions it needs. AWS's own example shows a query falling from $15 to $1.25 after compression plus a columnar format. ([AWS Athena pricing](https://aws.amazon.com/athena/pricing/))

---

## 2. HDFS – Distributed Storage

### 2.1 Architecture: Master / Slave

```mermaid
flowchart TB
    Client["Client"] -->|"1. Where is file1?"| NN["NameNode (Master)<br/>stores METADATA<br/>(block mapping info)"]
    NN -->|"2. Blocks are on DN1, DN3, DN4"| Client
    Client -->|"3. Read blocks directly"| DN1
    Client --> DN3
    Client --> DN4
    subgraph DataNodes["DataNodes (Slaves) store ACTUAL DATA"]
        DN1["DN1<br/>B1 B3"]
        DN2["DN2<br/>B2"]
        DN3["DN3<br/>B1 B2"]
        DN4["DN4<br/>B3 B4"]
    end
    DN1 -. "heartbeat every 3 s" .-> NN
    DN2 -.-> NN
    DN3 -.-> NN
    DN4 -.-> NN
```

- A file is split into **blocks**. Block size: **64 MB in Hadoop v1** and **128 MB in v2 and later**.
  - Example: a 500 MB file becomes 128 + 128 + 128 + 116 MB, so **4 blocks**. (The last block uses only the space it needs.)
- The **NameNode (NN)** holds the **metadata**, also called **block mapping info**: which block of which file lives on which DataNode. It also tracks permissions (the `rwx` = `4 2 1` bits for **u**ser, **g**roup, **o**thers).
- **DataNodes (DN)** store the actual blocks.
- The **client always talks to the NameNode first**, then reads or writes the blocks **directly** on the DataNodes. Data never flows through the NN.
- 📖 **Analogy:** a 1000-page book. The **index page** is the NameNode; the **pages** are the DataNodes.

### 2.2 Why 128 MB? (block size trade-off) ⭐

Number of blocks ∝ 1 / block size, so the block size works **against** the number of blocks.

```mermaid
flowchart LR
    S["Block size too SMALL"] --> S1["Many blocks"] --> S2["Huge metadata<br/>NameNode overburdened"]
    L["Block size too LARGE"] --> L1["Few blocks"] --> L2["Little parallelism<br/>cluster under-utilized"]
    S2 --> B["Balance point = 128 MB"]
    L2 --> B
```

### 2.3 DataNode failure: Heartbeat + Replication

- Every DN sends a **heartbeat** to the NN every **3 seconds**.
- If the heartbeats stop (the course says *after 10 consecutive misses*), the NN marks the DN as **dead**.
- **Fault tolerance = replication factor** (default **3**). The NN sees that the blocks on the dead DN are now **under-replicated** and copies them onto other healthy DNs.

> ⚠️ **Correction / detail:** in real Hadoop, the default "dead node" timeout is about **10.5 minutes** (`2 × heartbeat.recheck.interval + 10 × heartbeat interval`), not 30 seconds. The default avoids triggering huge re-replication storms because of a short network blip.

### 2.4 NameNode failure: FsImage, Edit Logs & Checkpointing ⭐

If the NN dies, **nobody knows where any block is**, so the whole cluster is useless. In Hadoop v1 the NN was a **Single Point of Failure (SPOF)**; v2 fixed that.

The NN keeps its metadata in **two files**:

| File | What it is | Database analogy |
|---|---|---|
| **FsImage** | A **snapshot** of the whole in-memory filesystem at a moment in time | A full **backup** |
| **Edit Logs** | Every change (transaction) **since** that snapshot | **WAL** (write-ahead log) |

Latest state = **FsImage + replay of the Edit Logs**. Merging them is slow and CPU-heavy, so a **separate node** does it in the background. That merging process is called **Checkpointing**.

```mermaid
sequenceDiagram
    participant NN as Active NameNode
    participant SF as Shared Storage
    participant SNN as Secondary / Standby NN
    NN->>SF: write every change to Edit Logs
    loop every checkpoint period
        SNN->>SF: fetch FsImage + Edit Logs
        SNN->>SNN: merge them into a NEW FsImage (checkpointing)
        SNN->>SF: upload latest FsImage
        Note over SF: old Edit Logs are flushed (truncated)
    end
```

> ⚠️ **Correction:** my notes say checkpointing runs "every 30 seconds". The Hadoop defaults are **every 1 hour** (`dfs.namenode.checkpoint.period = 3600`) **or** after **1 million transactions** (`dfs.namenode.checkpoint.txns`), whichever comes first. The course may use a smaller number for illustration.

### 2.5 NameNode High Availability (HA) – Quorum Journal Nodes

Problem: if the FsImage and Edit Logs sit in **one shared folder**, that folder becomes the new SPOF.

Solution: a **quorum of Journal Nodes** (usually 3 or 5, always an odd number).

```mermaid
flowchart LR
    ANN["Active NN"] -->|"writes edits"| J1["JournalNode 1"]
    ANN --> J2["JournalNode 2"]
    ANN --> J3["JournalNode 3"]
    J1 --> SBN["Standby NN<br/>reads edits, stays in sync,<br/>does the checkpointing"]
    J2 --> SBN
    J3 --> SBN
    ZK["ZooKeeper<br/>detects failure"] -. "automatic failover" .-> SBN
    DN["DataNodes"] -->|"heartbeats + block reports to BOTH"| ANN
    DN --> SBN
```

- An edit counts as written once a **majority** (quorum) of Journal Nodes confirm it, so the system survives the loss of a minority.
- If the Active NN dies, the Standby is **already up to date** and takes over within seconds.

> ⚠️ **Correction:** my notes say *"Hadoop v3 allows multiple **active** NN"*. More precisely, Hadoop 3 allows **multiple Standby** NameNodes, but there is still **only one Active** NN per namespace. Several *active* NNs exist only with **Federation** (next section), where each one owns a different part of the namespace.

### 2.6 NameNode Scalability – Federation

As the cluster grows, the metadata outgrows one NN's RAM. **Federation** splits the namespace across **several independent NameNodes**, each owning a different part of it (for example `/sales` and `/hr`), while they share the same DataNodes.

```mermaid
flowchart TB
    NN1["NameNode 1<br/>namespace /sales"] --- Pool["Shared pool of DataNodes"]
    NN2["NameNode 2<br/>namespace /hr"] --- Pool
    NN3["NameNode 3<br/>namespace /logs"] --- Pool
```

**Memory hook**

| Failure / limit | Solved by |
|---|---|
| DataNode failure | Replication factor |
| NameNode failure | Secondary / Standby NN + Journal Node quorum (**HA**) |
| NameNode overload | **Federation** |

### 2.7 Rack Awareness

A **rack** is a group of servers sharing one network switch and power supply, so a whole rack can fail together. **Rack awareness** is the NameNode's decision-making about **which racks** get each replica.

| Strategy | Problem |
|---|---|
| All copies on the **same** rack | Rack dies, so the data is lost |
| All copies on **different** racks | Every write crosses racks: slow and expensive |
| ✅ **Balanced** (Hadoop default) | **2 copies on one rack, 1 copy on another** |

> 💡 **Deep dive, the exact default placement:** replica 1 goes on the **writer's node**; replica 2 goes on a node in a **different rack**; replica 3 goes on a **different node in the same rack as replica 2**. Only **one** cross-rack transfer happens per write (cheaper), yet the data survives a full rack failure. Rack awareness is also used to pick nodes for speculative execution.

### 2.8 Erasure Coding (Hadoop 3)

Replication ×3 costs **200% extra storage**. **Erasure coding** stores **parity blocks** instead of full copies, and any missing or corrupt block can be **mathematically regenerated** from the remaining data and parity blocks.

```mermaid
flowchart LR
    subgraph Rep["Replication x3"]
        R["6 data blocks → 18 blocks stored<br/>overhead = 200%"]
    end
    subgraph EC["Erasure Coding RS-6-3"]
        E["6 data blocks + 3 parity blocks → 9 stored<br/>overhead = 50%<br/>survives loss of any 3 blocks"]
    end
```

> 💡 The trade-off: erasure coding saves storage but costs **CPU** to rebuild and loses **data locality**. It is used for **cold or archival data**; hot data still uses replication.

### 2.9 Other HDFS / Hadoop concepts

**Important config files**

| File | Configures |
|---|---|
| `core-site.xml` | Common settings, for example `fs.defaultFS` (the NameNode address) |
| `hdfs-site.xml` | HDFS: replication factor, block size, NN/DN directories |
| `mapred-site.xml` | MapReduce settings |
| `yarn-site.xml` | YARN Resource Manager / Node Manager settings |

**Gateway / Edge node** ⭐
- A **secure entry point** into the cluster: users log in here, never directly to the NameNode or DataNodes.
- Serves client requests **without giving direct access** to the cluster (client-facing node). In the course lab we log in to the gateway node.

**Speculative execution** ⭐
- One slow machine (a "straggler") can hold back a whole job. Hadoop launches a **duplicate copy** of that slow task on another machine (picked using rack awareness).
- **Whichever copy finishes first wins**; the other one is killed.

> ⚠️ **Precision:** my notes say "delegation" of the slow task. In fact the original task **keeps running**; a **backup copy** runs in parallel. Spark has the same feature (`spark.speculation`, off by default).

**HDFS commands** = Linux commands prefixed by `hadoop fs` or `hdfs dfs`:

```bash
hadoop fs -ls /
hadoop fs -mkdir -p /user/<me>/dir1/dir2
hadoop fs -put localfile.txt /user/<me>/data       # local  → HDFS
hadoop fs -get /user/<me>/data/file.txt .          # HDFS   → local
hadoop fs -cp  data/bigLog.txt datanew             # HDFS   → HDFS (copy)
hadoop fs -mv  data/bigLog.txt newfolder           # HDFS   → HDFS (move)
```

---

## 3. YARN – Resource Management

**YARN = Yet Another Resource Negotiator.** It decides **who gets how much CPU and RAM** on the cluster.

### 3.1 Hadoop v1: why it broke

In v1 the compute side had two processes:

- **JobTracker (master)** did **everything**: resource negotiation, scheduling **and** monitoring of **all** jobs.
- **TaskTracker (slave, one per DN)** ran tasks and reported to the JobTracker.

| v1 problem | Why |
|---|---|
| 1. **Scalability** | Beyond about **4,000 DataNodes** the JobTracker became a bottleneck: one master doing everything for every job |
| 2. **Resource under-utilization** | **Fixed** numbers of Map slots and Reduce slots. Heavy map jobs waited for map slots while reduce slots sat idle |
| 3. **Only MapReduce** | The cluster could not run anything except MR |

### 3.2 Hadoop v2: YARN splits the JobTracker's work

| | Hadoop v1 | Hadoop v2 (YARN) |
|---|---|---|
| Scheduling | JobTracker | **Resource Manager (RM)**, the master |
| Monitoring | JobTracker | **Application Master (AM)**: **one per application** |
| Task execution | TaskTracker | **Node Manager (NM)**, the slave, one per node |
| Unit of resources | Fixed map/reduce slots | **Containers** = a bundle of **memory + CPU**, any size |

### 3.3 How a job runs on YARN ⭐

```mermaid
sequenceDiagram
    participant C as Client
    participant RM as Resource Manager
    participant NM1 as Node Manager 1
    participant AM as App Master (in a container on NM1)
    participant NM2 as Node Managers 2..n
    C->>RM: 1. Run my application
    RM->>NM1: 2. Create a container and start an App Master
    NM1->>AM: launch AM
    AM->>RM: 3. Negotiate: I need N containers
    RM-->>AM: container IDs + host names
    AM->>NM2: 4. Launch tasks in those containers
    NM2-->>AM: progress / status (AM does end-to-end monitoring)
```

### 3.4 How YARN fixes the v1 limitations

1. **Scalability:** the RM only **schedules**; each application's AM **monitors** its own tasks. The work is spread out, with one AM per job instead of one JobTracker for all jobs.
2. **Not only MR:** YARN can run **Spark, Tez, Giraph** and others on the same cluster.
3. **No fixed slots:** **containers** can be any size of memory or CPU, so cluster utilization is **maximized**.

### 3.5 Uber mode (Uberization)

If a job is **small enough to fit inside the AM's own container**, the AM does **not** ask the RM for more containers. It runs the tasks **itself**, which saves the cost of starting new containers.

> 💡 It is off by default (`mapreduce.job.ubertask.enable=false`). "Small" by default means fewer than 10 maps, at most 1 reducer, and input smaller than one block.

---

## 4. MapReduce – Distributed Compute (the old way)

MapReduce is a **programming paradigm** for distributed processing. Both phases take **(key, value)** pairs and produce **(key, value)** pairs.

```
(k, v) ──► MAP ──► (k, v) ──► REDUCE ──► (k, v)
             └ parallelism        └ aggregation
```

### 4.1 Principle of Data Locality ⭐

> **Move the code to the data, not the data to the code.**

When a job is submitted, a **mapper runs on each DataNode where a block of the input lives**, so the data is processed on the machine that stores it. Shipping a few KB of code is much cheaper than shipping GBs of data over the network.

### 4.2 The full MapReduce flow ⭐

```mermaid
flowchart LR
    subgraph MapPhase["MAP PHASE (runs in parallel on each DN)"]
        RR["Record Reader<br/>block → (k,v)"] --> M["Mapper"] --> P["Partitioner<br/>hash(key) % reducers"] --> CB["Combiner<br/>local mini-reduce"]
    end
    subgraph ReducePhase["REDUCE PHASE"]
        SH["Shuffle<br/>move data over network"] --> ST["Sort<br/>group same keys"] --> RD["Reducer<br/>final aggregation"]
    end
    CB --> SH
    RD --> OUT["Output in HDFS<br/>_SUCCESS + part-r-00000"]
```

| Step | What it does |
|---|---|
| **Map** | Applies your logic to each record. Gives **parallelism** |
| **Partition** | With more than one reducer, decides **which reducer** gets each key. Default: a **hash function** (like `mod`). It is **consistent**: the same key always goes to the same reducer |
| **Combiner** | An optional **local reduce on the mapper node**, so less data crosses the network |
| **Shuffle** | **Moves** mapper output across the **network** to the reducer nodes (done automatically by the framework) |
| **Sort** | On the reducer, **groups values of the same key together**: `(hi,1),(hi,1),(hello,1)` becomes `(hi,[1,1]), (hello,[1])` |
| **Reduce** | Aggregates each group into the final output |

### 4.3 Counting mappers & reducers ⭐

| Quantity | Equals |
|---|---|
| No. of **mappers** | No. of **data blocks** (input splits) |
| No. of mappers **running in parallel** | Up to the no. of **DataNodes** (more precisely, the available containers) |
| No. of **reducers** | **Developer-controlled** (default = **1**) |
| No. of **partitions** | No. of **reducers** |

> ⚠️ **Correction:** one of my notes says reducers "Default: 0". The default is **1** (`mapreduce.job.reduces=1`). **0** is something **you choose** for jobs that need no aggregation.

- **Reducer is the bottleneck?** First try moving logic to the **mapper** side (mappers run in parallel). If it is still slow, **increase the number of reducers**.
- **No aggregation needed** (for example a simple filter)? Set reducers to **0**. Mapper output becomes the final output, and **shuffle and sort are skipped** entirely.

### 4.4 Combiner – use with caution ⚠️

A combiner is only safe when the reduce function is:

- **Associative:** grouping doesn't matter, `(A+B)+C = A+(B+C)`
- **Commutative:** order doesn't matter, `A+B = B+A`

| Operation | Combiner safe? |
|---|---|
| sum, count, max, min | ✅ Yes |
| **average** | ❌ No! `avg(avg(1,2), avg(3)) = avg(1.5, 3) = 2.25`, but `avg(1,2,3) = 2` |

> 💡 **Trick for average:** let the combiner emit `(sum, count)` pairs, then compute `total_sum / total_count` in the reducer. This is exactly how Spark computes averages internally.

### 4.5 Challenges of MapReduce → why Spark was born

1. **Poor performance:** lots of **disk I/O**. Every MR job reads from disk and writes back to disk.
2. **Hard to write:** many lines of Java even for a word count.
3. **Batch only:** no real-time streaming.
4. **No interactive mode**, and you are forced to think in map → reduce terms for every problem.

```mermaid
flowchart LR
    subgraph MR["MapReduce chain of n jobs = 2n disk I/Os"]
        D1[("HDFS")] --> J1["MR1"] --> D2[("HDFS")] --> J2["MR2"] --> D3[("HDFS")] --> J3["MRn"] --> D4[("HDFS")]
    end
```

```mermaid
flowchart LR
    subgraph SP["Spark = about 2 disk I/Os"]
        S1[("HDFS")] -->|"read once"| R1["RDD1"] --> R2["RDD2"] --> R3["RDD3"] -->|"write once"| S2[("HDFS")]
    end
```

---

## 5. Apache Spark – Introduction

> **Definition:** Apache Spark is an **open-source, unified analytics engine** for **large-scale data processing**. It runs fast, **distributed** computation for **batch and real-time** workloads, using **in-memory** processing.
>
> **Short version:** Spark is a **General Purpose**, **In-memory**, **Compute Engine**.

### 5.1 The three words explained

| Word | Meaning |
|---|---|
| **General purpose** | In Hadoop you needed a different tool per task: **Pig** for ETL, **Hive** for queries, **Mahout** for ML, and all of them ran MR underneath. Spark does ETL, SQL, streaming, ML and graphs **with one style of coding** |
| **In-memory** | Data is read from disk **once**, kept in **RAM** between steps, and written **once** at the end |
| **Compute engine** | Spark **only computes**. It **replaces MapReduce**, not HDFS or YARN |

### 5.2 Spark needs two partners (plug and play)

```mermaid
flowchart TB
    Spark["Apache Spark<br/>compute engine"]
    Spark --> St["1. Storage<br/>Local FS, HDFS, S3, ADLS Gen2, GCS"]
    Spark --> RM["2. Resource Manager<br/>YARN, Kubernetes, Mesos, Standalone"]
```

### 5.3 Apache Spark vs Databricks

- **Apache Spark** is the open-source engine.
- **Databricks** is a **company** (founded by Spark's creators) that sells Spark **on the cloud** (AWS, Azure, GCP) with extras: an optimized Spark runtime, cluster management, **Delta Lake**, collaborative notebooks and built-in security.

### 5.4 Spark's API layers ⭐

```mermaid
flowchart TB
    subgraph Higher["Higher-level APIs (Structured)"]
        SQL["Spark SQL / DataFrames"]
        SS["Structured Streaming"]
        ML["MLlib"]
        GX["GraphX"]
    end
    Core["Spark Core API = RDDs"]
    Higher --> Core
```

| API | Ease | Flexibility |
|---|---|---|
| **RDD** | Hardest | Most flexible |
| **DataFrame** | Medium | Medium |
| **Spark SQL** | Easiest | Least flexible |

> 💡 **Why learn RDDs first?** DataFrames and SQL are **compiled down to RDDs** internally. Concepts like partitions, shuffles, stages, lineage and caching are easiest to understand at the RDD level, and they explain *why* your DataFrame job is slow.

---

## 6. RDD – The Heart of Spark Core

### 6.1 What is an RDD?

**RDD = Resilient Distributed Dataset**, the **basic unit of data** in Spark Core.

| Letter | Meaning |
|---|---|
| **R**esilient | Can **recover** from failures by **recomputing** lost parts |
| **D**istributed | Split into **partitions** spread across the **RAM** of many machines |
| **D**ataset | A collection of records |

Plus two more properties: **Immutable** (never changed in place) and **In-memory**.

> **Memory hook: "DIIR"** = **D**istributed, **I**n-memory, **I**mmutable, **R**esilient.

### 6.2 HDFS block ↔ RDD partition

```mermaid
flowchart LR
    subgraph HDFS["HDFS (on DISK)"]
        B1["Block 1"]
        B2["Block 2"]
        B3["Block 3"]
        B4["Block 4"]
    end
    subgraph RDD["RDD (in RAM)"]
        P1["Partition 1"]
        P2["Partition 2"]
        P3["Partition 3"]
        P4["Partition 4"]
    end
    B1 --> P1
    B2 --> P2
    B3 --> P3
    B4 --> P4
```

- When reading from HDFS: **1 block → 1 partition** (1:1 mapping).
- All the partitions of one logical file together form **one RDD**.
- **HDFS blocks are spread across disks; RDD partitions are spread across memory (RAM).**

### 6.3 Two types of operations ⭐

| | **Transformation** | **Action** |
|---|---|---|
| What it does | Builds a new RDD from an existing one | Triggers execution and returns a result |
| Returns | **Another RDD** | A **local value**: Python list, dict, number, or a write to storage |
| When it runs | **Lazily**: it is only recorded in the DAG | **Immediately**: runs the whole DAG |
| Examples | `map, filter, flatMap, reduceByKey, groupByKey, join, distinct` | `collect, count, take, reduce, countByValue, saveAsTextFile` |

```python
rdd1 = sc.textFile("hdfs:///data/file.txt")   # transformation (lazy), nothing runs yet
rdd2 = rdd1.map(lambda x: x.upper())          # transformation (lazy), added to DAG
rdd3 = rdd2.filter(lambda x: "ERROR" in x)    # transformation (lazy), added to DAG
rdd3.collect()                                # ACTION → now ALL the steps above execute
```

### 6.4 DAG – Directed Acyclic Graph

Every transformation adds a node to a **DAG**, which is Spark's **execution plan**.

- **Directed:** data flows one way.
- **Acyclic:** no loops, so it never goes back to an earlier step.

```mermaid
flowchart LR
    A["textFile"] --> B["map"] --> C["filter"] --> D["collect()<br/>ACTION triggers all"]
```

### 6.5 Why are transformations lazy? ⭐

Because Spark sees the **whole plan before running anything**, it can execute it smartly:

**Example 1:** load a 2 GB file and print only the first line.
- Eager approach: read all 2 GB, then print one line. Wasteful.
- Lazy Spark: sees `take(1)` at the end and reads **only the first partition**.

**Example 2:** load a 2 GB file → `map` → `filter` → print the result.
- Spark **pipelines** `map` and `filter` together: each record goes through map then filter in **one pass**, without building a full intermediate dataset in between.

> ⚠️ **Correction (important):** my notes call this behaviour **"predicate push-down"** and say Spark *"rearranges the transformation steps"*. For **RDDs** that is not accurate:
> - Spark **cannot see inside your lambda functions**, so it does **not reorder** RDD transformations. What it does is **pipelining** (fusing narrow transformations into one stage) and reading **only the partitions an action needs**.
> - **Real predicate push-down** is an optimization of the **DataFrame / Spark SQL Catalyst optimizer**. It moves a `filter` as early as possible, even **into the data source** (for example Parquet or JDBC), so less data is read at all. It also reorders joins. You will meet it properly when studying DataFrames.

### 6.6 Resilience: Immutability + Lineage ⭐

How does Spark survive a node dying mid-job? It does **not** replicate the data like HDFS. It **remembers how each RDD was built** and recomputes the lost partition.

```mermaid
flowchart LR
    F[("HDFS file")] --> R1["rdd1<br/>textFile"] --> R2["rdd2<br/>map"] --> R3["rdd3<br/>filter"]
    R3 -. "partition P3 lost (node died)" .-> X["Recompute ONLY P3:<br/>read block 3 → map → filter"]
```

- **Lineage graph** = the recorded chain of transformations that produced an RDD from its parents.
- **Immutability** guarantees the parents haven't changed, so replaying the lineage gives **exactly** the same result.

| System | Fault tolerance via |
|---|---|
| HDFS | **Replication** (store copies) |
| Spark | **Lineage graph + immutability** (recompute) |

### 6.7 DAG vs Lineage graph

| | Lineage graph | DAG |
|---|---|---|
| Describes | **History** of how **one** RDD was derived from its parents | The **whole job's** execution plan: all RDDs, transformations, **stages** and dependencies |
| Used for | **Fault tolerance** and RDD recovery, debugging | **Execution and optimization**, spotting bottlenecks |
| See it with | `rdd.toDebugString()` | Spark UI → *DAG Visualization* |
| Relationship | Lineage is the **foundation** the DAG is built from; each stage in the DAG has its own lineage | |

---

## 7. Spark Architecture & Spark on YARN

### 7.1 Driver & Executors (master / slave) ⭐

Each Spark **application** gets **one Driver** and **a bunch of Executors**.

```mermaid
flowchart LR
    D["DRIVER (master)<br/>analyzes the code, builds the DAG,<br/>splits work into tasks,<br/>schedules + monitors"]
    D --> E1["Executor 1<br/>runs tasks<br/>caches partitions"]
    D --> E2["Executor 2"]
    D --> E3["Executor n"]
```

| Process | Responsibility |
|---|---|
| **Driver** | **Analyzing**, **distributing** work as tasks, **scheduling** and **monitoring** |
| **Executor** | **Executing tasks locally** on its machine and holding cached data |

### 7.2 Entry point: SparkContext vs SparkSession

- **SparkContext (`sc`)** is the original entry point for the **low-level RDD API**.
- **SparkSession (`spark`)**, from Spark 2.0 onwards, is an **umbrella** entry point that holds every context: `spark.sparkContext`, SQL, Hive support and so on. It is the data structure in which the **driver keeps all info, including executor locations and status**.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("my-app")
         .master("yarn")              # or "local[*]" on your laptop
         .enableHiveSupport()
         .getOrCreate())

sc = spark.sparkContext               # low-level RDD entry point
sc.setLogLevel("ERROR")               # WARN (default), INFO, ERROR, FATAL ...
```

### 7.3 Two ways to run Spark code

| Way | Tool |
|---|---|
| **Interactive** | `pyspark` / `spark-shell` / Jupyter notebook (session already created) |
| **Submit a job** | `spark-submit my_job.py` |

### 7.4 Execution modes: where does the Driver live? ⭐

**Executors always run on the cluster.** Only the **Driver's location** changes.

| Mode | Driver runs on | Use for |
|---|---|---|
| **Client** | The **client / gateway machine** | Dev, testing, interactive notebooks (you see output live) |
| **Cluster** | **Inside the YARN Application Master** container on the cluster | **Production** (survives your laptop closing) |
| **Local** | Driver and executors in **one JVM** on one machine, no cluster | Learning and unit tests |

### 7.5 Spark on YARN, Client mode, step by step

```mermaid
sequenceDiagram
    participant Cl as Client (spark-shell, Driver lives here)
    participant RM as YARN Resource Manager
    participant AM as App Master (container on a Node Manager)
    participant EX as Executors (containers on Node Managers)
    Cl->>Cl: 1. SparkSession created (Driver starts locally)
    Cl->>RM: 2. Request goes to YARN RM
    RM->>AM: 3. Create a container and launch the App Master
    AM->>RM: 4. Negotiate resources (containers)
    RM-->>AM: 5. Containers created on Node Managers
    AM->>EX: 6. Launch executor processes in those containers
    Cl-->>EX: 7. Driver and Executors now talk DIRECTLY
```

**Cluster mode:** the only difference is that the **Driver runs inside the Application Master** instead of on the client machine. The AM starts the Driver as soon as its container is created, then negotiates executor containers with the RM.

---

## 8. Narrow vs Wide Transformations, Jobs, Stages & Tasks

### 8.1 Narrow vs Wide ⭐

```mermaid
flowchart LR
    subgraph Narrow["NARROW: no shuffle"]
        a1["P1"] --> b1["P1'"]
        a2["P2"] --> b2["P2'"]
        a3["P3"] --> b3["P3'"]
    end
    subgraph Wide["WIDE: shuffle"]
        c1["P1"] --> d1["P1'"]
        c1 --> d2["P2'"]
        c2["P2"] --> d1
        c2 --> d2
        c3["P3"] --> d1
        c3 --> d2
    end
```

| | Narrow | Wide |
|---|---|---|
| Data needed | Only **its own partition** | Data from **many partitions** |
| Shuffle | ❌ No | ✅ Yes (network + disk), so **expensive** |
| Parallel? | Fully parallel per partition | Must wait for all upstream partitions |
| Examples | `map, filter, flatMap, distinct*, sample, union, coalesce` | `groupByKey, reduceByKey, join, repartition, sortByKey, distinct` |

> \* `distinct()` actually **does** shuffle (it needs all copies of a value in one place), so treat it as **wide**, although some lists file it under narrow.

**Golden rules** ⭐
1. **Minimize shuffling**, which means minimizing wide transformations.
2. **Filter early, shuffle late:** apply `filter`/`map` first to shrink the data, and do wide transformations **as late as possible**.
3. For lookups, use **broadcast variables** instead of joins where possible (Section 12).

### 8.2 Job → Stage → Task ⭐⭐

```mermaid
flowchart TB
    App["Application"] --> J1["Job 1<br/>one per ACTION"]
    App --> J2["Job 2"]
    J1 --> S1["Stage 1<br/>cut at shuffle boundaries"]
    J1 --> S2["Stage 2"]
    S1 --> T1["Task<br/>one per PARTITION"]
    S1 --> T2["Task"]
    S1 --> T3["Task"]
    S2 --> T4["Task"]
    S2 --> T5["Task"]
```

| Concept | Formula (memorize!) |
|---|---|
| No. of **jobs** | = No. of **actions** |
| No. of **stages** | = No. of **wide transformations + 1** |
| No. of **tasks** (per stage) | = No. of **partitions** |

> 💡 **Nuance:** some actions launch extra hidden jobs. For example `sortBy`/`sortByKey` runs a quick sampling job to decide partition ranges, so don't be surprised to see one more job in the Spark UI.

### 8.3 Stages in detail

- A **stage** is a set of **tasks that can run in parallel without a shuffle**. Spark **cuts the DAG into stages at every shuffle boundary** (every wide transformation).
- With *n* wide transformations you see **n + 1 stages**.
- Two kinds:
  - **ShuffleMapStage (SMS):** the narrow work before a shuffle (`map`, `filter` …). Its output is written to disk as **shuffle files**.
  - **ResultStage (shuffle reduce stage):** reads the shuffled data and produces the final result.
- Stages run **sequentially**: a stage must finish before the next begins. **Tasks within a stage run in parallel** across workers.
- 2 stages ⇒ **1 shuffle** between them.

```mermaid
flowchart LR
    subgraph Stage1["Stage 1: ShuffleMapStage"]
        A["textFile"] --> B["flatMap"] --> C["map (word,1)"]
    end
    subgraph Stage2["Stage 2: ResultStage"]
        D["reduceByKey"] --> E["collect"]
    end
    C -- "SHUFFLE<br/>written to disk (exchange)" --> D
```

> 💡 The shuffle output written to local disk is sometimes called the **exchange** (in DataFrame plans you will literally see `Exchange`). The next stage **reads it from disk**.

---

## 9. Important RDD Operations

### 9.1 Word count, the "hello world" of big data

```python
rdd = spark.sparkContext.textFile("/data/input.txt")      # Stage 1 starts
words  = rdd.flatMap(lambda line: line.split(" "))        # narrow
pairs  = words.map(lambda w: (w.lower(), 1))              # narrow → Pair RDD
counts = pairs.reduceByKey(lambda x, y: x + y)            # WIDE → Stage 2 begins
counts.saveAsTextFile("/data/output")                     # ACTION → Job 1
```

### 9.2 `parallelize()`: an RDD from a local collection

```python
nums = sc.parallelize(range(1, 11), numSlices=4)   # list / range / numpy array / any iterable
nums.getNumPartitions()                            # → 4
```

- Creates an RDD from data **inside the Driver program**.
- `numSlices` (optional) sets the number of partitions; otherwise `sc.defaultParallelism` is used.
- 🏭 **Industry practice:** build and test your logic on a **small parallelized sample**, then swap in the real `textFile(...)` for the TB-scale data.

### 9.3 Pair RDD

An RDD whose elements are **2-element tuples**: `("hello", 1), ("hi", 1), ("bye", 1)`.

- `reduceByKey`, `groupByKey`, `sortByKey` and `join` work **only on pair RDDs**.
- ⚠️ A pair RDD is **not** a Python dict: a dict has **distinct keys**, a pair RDD can repeat keys.

### 9.4 `reduce()` vs `reduceByKey()` ⭐

| | `reduce()` | `reduceByKey()` |
|---|---|---|
| Type | **Action** | **Wide transformation** |
| Input | Any RDD | **Pair RDD** |
| Output | **One local value** | A new **RDD**: one result **per key** |
| Role | The **final** step that concludes the process | An **intermediate** step; you can keep processing in parallel |

```python
sc.parallelize(range(0, 11)).reduce(lambda x, y: x + y)        # → 55 (action)
sc.parallelize([("a",1),("b",1),("a",1)]).reduceByKey(lambda x,y: x+y)  # → RDD[("a",2),("b",1)]
```

### 9.5 `reduceByKey()` vs `groupByKey()` ⭐⭐ (classic interview question)

Both are wide transformations on pair RDDs, but:

```mermaid
flowchart TB
    subgraph RBK["reduceByKey: combine BEFORE shuffle"]
        r1["Node1: (a,1)(a,1)(b,1)"] --> r1c["local: (a,2)(b,1)"]
        r2["Node2: (a,1)(b,1)(b,1)"] --> r2c["local: (a,1)(b,2)"]
        r1c --> rs["shuffle: 4 records<br/>→ (a,3)(b,3)"]
        r2c --> rs
    end
    subgraph GBK["groupByKey: shuffle EVERYTHING"]
        g1["Node1: (a,1)(a,1)(b,1)"] --> gs["shuffle: 6 records<br/>→ (a,[1,1,1]) (b,[1,1,1])"]
        g2["Node2: (a,1)(b,1)(b,1)"] --> gs
    end
```

| | `reduceByKey` | `groupByKey` |
|---|---|---|
| Local aggregation on each node first? | ✅ Yes, a **map-side combine** (like the MR **combiner**) | ❌ No |
| Data shuffled | Small | **All** records |
| Risk | Low | **OutOfMemory** errors: all values of a key must fit on one executor, which is deadly with skewed keys |
| Function requirement | Must be **associative + commutative** | None |

> ✅ **Rule:** prefer `reduceByKey` (or `aggregateByKey`); avoid `groupByKey` on large data.

### 9.6 `countByValue()`

```python
words.countByValue()     # → {'big': 2, 'data': 2, ...}  a Python dict on the DRIVER
```

- An **action** that equals `map((x,1)) + reduceByKey` in one line.
- ⚠️ The result lands on the **driver** (local), so **no further parallel processing** is possible.
  - Final small result → `countByValue()` ✅
  - Need more distributed processing → `map` + `reduceByKey` ✅

### 9.7 `sortBy()` vs `sortByKey()`

```python
counts.sortByKey(ascending=False)                    # sort only by the key
counts.sortBy(lambda x: x[1], ascending=False)       # sort by ANY expression → more flexible
```

### 9.8 `collect()` vs `saveAsTextFile()`

- `collect()` brings **all** data to the driver, which can cause **OutOfMemory** on huge results. Avoid it in **production**.
- In production, write the result to HDFS or S3 instead: `rdd.saveAsTextFile("<path>")`.
- For a quick look use `take(n)` instead of `collect()`.

### 9.9 Python's `map` / `reduce` vs Spark's

- Python's `map()` and `functools.reduce()` are **higher-order functions** (they take a function as input) that run on **one machine**.
- Spark's `rdd.map()` and `rdd.reduce()` look the same but run **distributed across the cluster**.

```python
from functools import reduce
reduce(lambda x, y: x + y, [5, 7, 8, 2])     # single machine → 22
sc.parallelize([5, 7, 8, 2]).reduce(lambda x, y: x + y)   # cluster → 22
```

---

## 10. Partitions: Parallelism, `repartition()` & `coalesce()`

### 10.1 Useful partition functions

| Function | Meaning |
|---|---|
| `sc.defaultParallelism` | Default no. of partitions for `parallelize()`. Typically = **total cores across all nodes** |
| `sc.defaultMinPartitions` | Minimum partitions for `textFile()` when none is given. = `min(defaultParallelism, 2)`, **usually 2** |
| `rdd.getNumPartitions()` | How many partitions this RDD has |

Example: a 1 GB file in HDFS gives 1024/128 = **8 blocks**, so **8 partitions**. A 50 MB file is 1 block, but you'll see **2 partitions** because of `defaultMinPartitions`.

> 💡 Block size depends on the filesystem: **HDFS = 128 MB**, **local file system = 32 MB** splits.

### 10.2 `repartition()` vs `coalesce()` ⭐

```mermaid
flowchart LR
    subgraph REP["repartition(2): FULL shuffle"]
        a["P1"] --> x["New P1"]
        a --> y["New P2"]
        b["P2"] --> x
        b --> y
        c["P3"] --> x
        c --> y
        d["P4"] --> x
        d --> y
    end
    subgraph COA["coalesce(2): merge locally"]
        e["P1"] --> u["New P1"]
        f["P2"] --> u
        g["P3"] --> v["New P2"]
        h["P4"] --> v
    end
```

| | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| Direction | **Increase or decrease** | **Decrease only** (by default) |
| Shuffle | **Always full shuffle** → wide | **Merges partitions on the same worker**, no full shuffle → narrow |
| Partition sizes | **Even / balanced** | May be **uneven** |
| Goal | **Even partitioning**, more parallelism, fixing skew after a `filter` | **Reduce shuffling overhead** when shrinking |
| `coalesce(n, shuffle=True)` | — | Behaves like `repartition` → **wide** |

**When to use which**
- After a heavy `filter` leaves 1000 tiny partitions, use **`coalesce(50)`** before writing to avoid thousands of small files.
- Too few partitions so the cluster is under-utilized, or the data is skewed: use **`repartition(200)`**.

---

## 11. Caching & Persistence

### 11.1 The problem: multiple actions recompute everything

```python
rdd2 = rdd1.map(...).filter(...)    # expensive
rdd2.count()                        # Job 1: runs the whole DAG from the start
rdd2.take(5)                        # Job 2: runs the whole DAG AGAIN from the start
```

Each **action** is an independent job that re-executes the DAG **from the beginning**, unless something can be reused.

**What Spark reuses automatically, without cache:**
- **Shuffle files.** The output of a ShuffleMapStage is written to disk. A later action that needs the same shuffle **reuses** those files; in the Spark UI the earlier stages show as **"skipped"**.

**What it does *not* reuse automatically:**
- Narrow transformation results. To keep those, you must explicitly `cache()` or `persist()`.

### 11.2 `cache()` vs `persist()`

```mermaid
flowchart LR
    A["rdd1 (from HDFS)"] --> B["rdd2 = expensive map/filter<br/>.cache()"]
    B --> C["action 1: count()<br/>computes rdd2 AND stores it"]
    B --> D["action 2: take(5)<br/>reads rdd2 from cache: fast"]
```

| | `cache()` | `persist(level)` |
|---|---|---|
| Storage | **Memory only** (RDD default = `MEMORY_ONLY`) | You choose **where** (memory, disk, both), **how** (serialized or not), and **replication** |
| Flexibility | Fixed | Flexible: `persist()` with no argument = `cache()` |

- Both are **lazy**: they only **mark** the RDD. The actual caching happens the **first time an action computes it**.
- `rdd.unpersist()` removes it from the cache.
- When cache memory is full, Spark evicts the **Least Recently Used (LRU)** partitions.

```python
from pyspark import StorageLevel
rdd2.persist(StorageLevel.MEMORY_AND_DISK)
```

### 11.3 Storage levels

| Level | Where | Notes |
|---|---|---|
| `MEMORY_ONLY` | RAM | **Default for RDD `cache()`**. Fastest. Partitions that don't fit are **not cached** and get **recomputed** when needed |
| `MEMORY_AND_DISK` | RAM, spills extra to disk | Safe choice when data might not fit in memory |
| `MEMORY_ONLY_SER` / `MEMORY_AND_DISK_SER` | RAM (+ disk), **serialized** | Saves memory, costs CPU to deserialize (Scala/Java) |
| `DISK_ONLY` | Disk | Slowest; only when memory is very limited |
| `OFF_HEAP` | Outside the JVM heap | Less garbage collection, needs careful configuration |
| `*_2`, `DISK_ONLY_3` | Same + **2 or 3 replicas** on different executors | Better **fault tolerance** |
| `NONE` | — | Not cached |

> ⚠️ **Precision:** my notes say that if memory is not enough, Spark "silently skips" caching. More exactly, **only the partitions that don't fit** are skipped and later **recomputed** from lineage. That is why `MEMORY_AND_DISK` is often the better choice.
>
> 💡 **PySpark detail:** in Python, RDD data is always stored **serialized** (pickled), so the `_SER` variants make no difference there. For **DataFrames**, `df.cache()` defaults to **memory-and-disk**, not memory-only.

**When to cache?** ✅ When the same RDD or DataFrame is used by **2 or more actions** (for example iterative ML, or many reports from one cleaned dataset). ❌ Not for data used once, since caching then just wastes memory.

---

## 12. Shared Variables: Broadcast & Accumulator

Normally every task gets its **own copy** of any variable used in a function, and updates **don't come back** to the driver. Shared variables solve both problems.

| | **Broadcast variable** | **Accumulator** |
|---|---|---|
| Direction | Driver → Executors | Executors → Driver |
| Executors can | **Read only** | **Add only** ("write only") |
| Copies | **One copy per executor/node** (not per task) | **Single** shared value on the driver |
| Typical use | Lookup tables, small datasets for joins, stop-word lists | Counters, sums: e.g. "how many blank lines?" |

### 12.1 Broadcast variable

```mermaid
flowchart LR
    D["Driver<br/>bc = sc.broadcast(b)"] --> W1["Worker 1<br/>Executor: [b] tasks 1..n"]
    D --> W2["Worker 2<br/>Executor: [b] tasks 1..n"]
    D --> W3["Worker 3<br/>Executor: [b] tasks 1..n"]
```

A **read-only** variable **cached on each worker node** once, instead of being shipped with every task. This avoids sending the same data over the network many times.

```python
boring_words = {"the", "a", "is", "of"}
bc = sc.broadcast(boring_words)                             # creation

final = words.filter(lambda w: w not in bc.value)           # usage: .value
```

> ⚠️ **Syntax fix:** in PySpark `.value` is a **property**, not a method. If the broadcast holds a dict, use `bc.value[key]` (or `bc.value.get(key)`), **not** `bc.value(key)`.

### 12.2 Broadcast join (map-side join) ⭐

**Normal RDD join:** both datasets are **shuffled** so that matching keys land on the same node. That makes it a **wide** transformation with a new stage.

```mermaid
flowchart TB
    subgraph Normal["Normal join: shuffle BOTH sides"]
        O["orders 1 GB<br/>P1..P9 on DN1-DN4"] --> SH["SHUFFLE over network"]
        C["customers 200 MB<br/>P1, P2"] --> SH
        SH --> J["join"]
    end
    subgraph Bcast["Broadcast join: NO shuffle"]
        C2["small table<br/>customers"] -->|"copied once to every node"| N1["DN1: orders P1,P2 + customers"]
        C2 --> N2["DN2: orders P3,P4 + customers"]
        C2 --> N3["DN3: orders P5,P6 + customers"]
        C2 --> N4["DN4: orders P7..P9 + customers"]
    end
```

If one dataset is **small**, copy it **entirely** to every node that holds partitions of the large dataset. The join then becomes a simple **`map`** (lookup), with **no shuffle**. This is the same idea as the **map-side join** in Hive.

```python
customers = dict(customers_rdd.collect())        # small → {cust_id: name}
bc_cust = sc.broadcast(customers)

joined = orders_rdd.map(lambda o: (o[0], o[2], bc_cust.value.get(o[2])))
```

> 💡 With DataFrames, Spark does this **automatically** for tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB by default), and you can force it with `broadcast(df)`.

### 12.3 Accumulator

```mermaid
flowchart BT
    E1["Executor 1<br/>count: 1"] --> A["Driver<br/>ACCUMULATOR<br/>count = 4"]
    E2["Executor 2<br/>count: 2"] --> A
    E3["Executor 3<br/>count: 1"] --> A
    E4["Executor 4<br/>count: 0"] --> A
```

A **shared variable created on the driver** that tasks on many executors can **add to**, in a distributed and fault-tolerant way. Only the **driver can read** the final value, after the tasks finish.

```python
blank_lines = sc.accumulator(0)

def check(line):
    if line.strip() == "":
        blank_lines.add(1)

rdd.foreach(check)               # foreach is an ACTION
print(blank_lines.value)         # read on the driver
```

> 💡 **Deep dive (gotcha):** if you update an accumulator **inside a transformation** (like `map`) and a task is retried or re-executed (failure, speculative execution, or a second action without cache), the value can be **counted twice**. Spark guarantees exactly-once updates **only inside actions** such as `foreach`.

---

## 13. Cheat Sheet & Revision

### 13.1 One-page summary

```mermaid
flowchart TB
    subgraph Storage["HDFS"]
        a1["Blocks 128 MB, replication 3"]
        a2["NN = metadata, DN = data"]
        a3["FsImage + EditLogs → checkpointing"]
        a4["HA = JournalNode quorum, Scale = Federation"]
    end
    subgraph Resource["YARN"]
        b1["RM = scheduling"]
        b2["AM = monitoring, 1 per app"]
        b3["NM = task execution, containers"]
    end
    subgraph Compute["Spark"]
        c1["Driver + Executors"]
        c2["RDD = DIIR, lazy transformations, actions"]
        c3["Jobs = actions, Stages = wide + 1, Tasks = partitions"]
        c4["Cache / Persist, Broadcast / Accumulator"]
    end
    Storage --> Compute
    Resource --> Compute
```

### 13.2 Formulas to remember

| Thing | Formula |
|---|---|
| HDFS blocks | ⌈file size / 128 MB⌉ |
| MR mappers | = no. of blocks |
| MR partitions | = no. of reducers (default 1) |
| RDD partitions from HDFS | = no. of blocks (min 2 by default) |
| Spark jobs | = no. of actions |
| Spark stages | = no. of wide transformations + 1 |
| Spark tasks | = no. of partitions (per stage) |
| Shuffles | = no. of stages − 1 |

### 13.3 Debugging toolbox

| Want to… | Use |
|---|---|
| See lineage of an RDD | `print(rdd.toDebugString().decode())` |
| Keep the program alive so the **Spark UI (DAG)** stays open | `from sys import stdin; stdin.readline()` (press Enter to exit) |
| See finished jobs | Spark **History Server** (jobs appear after they finish) |
| Reduce log noise | `sc.setLogLevel("ERROR")` |
| Check partitions | `rdd.getNumPartitions()` |

### 13.4 Best practices ⭐

1. **Filter early, shuffle late.**
2. Prefer **`reduceByKey`** over **`groupByKey`**.
3. Use **broadcast** for small lookup tables and small-table joins.
4. Avoid **`collect()`** in production; use `take()` or `saveAsTextFile()`.
5. **Cache** only what is reused by 2 or more actions; `unpersist()` when done.
6. Use **`coalesce`** to reduce partitions, **`repartition`** to increase or balance them.
7. Use the **client** deploy mode for dev, **cluster** mode for prod.

### 13.5 My notes vs reality (corrections in one place)

| My handwritten note | More accurate version |
|---|---|
| Checkpointing every 30 s | Default: every **1 hour** or **1M transactions** |
| Hadoop v3 allows multiple **active** NNs | Multiple **standby** NNs; multiple active NNs only via **Federation** |
| DN marked dead after 10 missed heartbeats | Default dead timeout is about **10.5 minutes** |
| MR reducers default 0 | Default **1**; 0 is a deliberate choice |
| Spark "rearranges RDD steps" = predicate pushdown | RDD: **pipelining** + lazy reading. Predicate pushdown = **DataFrame Catalyst** optimization |
| Speculative execution = "delegation" | A **duplicate** task runs in parallel; the fastest copy wins |
| Not enough memory means caching is skipped | Only partitions that **don't fit** are skipped and **recomputed** |
| `a.value(id)` for broadcast | `bc.value[id]`; `.value` is a property |

---

## 14. Interview Questions

<details>
<summary><b>1. Why is the HDFS block size 128 MB?</b></summary>

Smaller blocks create too many blocks, so the NameNode metadata explodes and the NN is overloaded. Larger blocks mean fewer blocks and less parallelism, which under-utilizes the cluster. 128 MB is the balance point.
</details>

<details>
<summary><b>2. What is checkpointing in HDFS?</b></summary>

Merging the FsImage (snapshot) with the Edit Logs (changes since the snapshot) into a new FsImage. The Secondary or Standby NameNode does it periodically, so NN restarts are fast and the edit logs stay small.
</details>

<details>
<summary><b>3. How does Spark achieve fault tolerance without replication?</b></summary>

Through immutability plus the lineage graph. A lost partition is recomputed by replaying its transformations from the parent data.
</details>

<details>
<summary><b>4. Difference between a transformation and an action?</b></summary>

A transformation is lazy and returns an RDD (it only adds to the DAG). An action triggers execution of the DAG and returns a local result or writes output.
</details>

<details>
<summary><b>5. reduceByKey vs groupByKey?</b></summary>

reduceByKey does a map-side combine before the shuffle, so less data moves over the network. groupByKey shuffles every record and risks OOM. Prefer reduceByKey.
</details>

<details>
<summary><b>6. How many jobs, stages and tasks?</b></summary>

Jobs = actions. Stages = wide transformations + 1. Tasks = partitions in each stage.
</details>

<details>
<summary><b>7. repartition vs coalesce?</b></summary>

repartition does a full shuffle (wide), can increase or decrease partitions, and gives even partitions. coalesce only decreases, merges partitions locally without a full shuffle (narrow), and is cheaper.
</details>

<details>
<summary><b>8. Client mode vs cluster mode?</b></summary>

In client mode the driver runs on the client or gateway machine (good for dev and interactive work). In cluster mode the driver runs inside the YARN Application Master on the cluster (production). Executors always run on the cluster.
</details>

<details>
<summary><b>9. What is a broadcast join and when do you use it?</b></summary>

When one side is small, copy it to every executor and join with a map-side lookup, so no shuffle is needed. Use it for small dimension or lookup tables joined to big fact tables.
</details>

<details>
<summary><b>10. Why can't a combiner always be used?</b></summary>

The reduce function must be associative and commutative. Sum, count, max and min are fine; average is not, unless you emit (sum, count) pairs.
</details>

<details>
<summary><b>11. cache vs persist?</b></summary>

cache() = persist() with the default level (MEMORY_ONLY for RDDs). persist lets you choose memory, disk, serialization and replication. Both are lazy.
</details>

<details>
<summary><b>12. What problems did YARN solve?</b></summary>

JobTracker scalability (about 4K nodes), fixed map/reduce slots (under-utilization), and MR-only clusters. The RM schedules, one AM per app monitors, NMs execute, and containers are flexible.
</details>

---

## 15. Glossary

| Term | Meaning |
|---|---|
| **AM** | Application Master: one per YARN application; negotiates containers and monitors tasks |
| **Container** | A YARN bundle of CPU + memory on a node |
| **DAG** | Directed Acyclic Graph: Spark's execution plan |
| **Data locality** | Running computation where the data is stored |
| **Edge / Gateway node** | Secure, client-facing entry point to the cluster |
| **Executor** | JVM process on a worker that runs tasks and caches data |
| **Federation** | Multiple NameNodes, each owning part of the namespace |
| **FsImage** | Snapshot of the HDFS namespace |
| **Edit Log** | Log of changes since the last FsImage (like a WAL) |
| **Lineage** | Record of the transformations that built an RDD |
| **NM** | Node Manager: YARN slave on each node |
| **Partition** | A chunk of an RDD processed by one task |
| **RM** | Resource Manager: YARN master, schedules resources |
| **Shuffle** | Redistributing data across the network between stages |
| **Stage** | A group of tasks that runs without a shuffle |
| **Task** | The smallest unit of work: one partition in one stage |
| **Uber mode** | Small MR job runs inside the AM's own container |

---

*Next up in the course: Spark DataFrames and Spark SQL (structured APIs, Catalyst optimizer, real predicate pushdown).*
