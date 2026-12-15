# 01 · Spark Introduction

> **Course:** Week 3 · **Book:** Ch 1 "What Is Apache Spark?", Ch 2 "A Gentle Introduction to Spark" · [← Prev](../00_Foundations/04_MapReduce.md) · [Index](../README.md) · [Next → RDD Fundamentals](02_RDD_Fundamentals.md)

**In one line:** Spark is a **general-purpose, in-memory, distributed compute engine**. It replaces MapReduce, not HDFS or YARN.

---

## 1. Definition

> Apache Spark is an open-source **unified analytics engine** for **large-scale data processing**, running **batch and streaming** workloads with **in-memory** speed on a single machine or a cluster.

| Keyword | Meaning |
|---|---|
| **General purpose** | Hadoop needed a different tool per job (**Pig** for ETL, **Hive** for SQL, **Mahout** for ML), all running MR underneath. Spark does ETL, SQL, streaming, ML and graphs **with one style of code** |
| **In-memory** | Reads from disk **once**, keeps intermediate data in **RAM**, writes **once** |
| **Compute engine** | Only computes. It brings **no storage** and **no resource manager** |

> 📘 **Book insight (Ch 1):** the authors describe Spark around three ideas. **Unified:** one engine and one API style for many workloads. **Computing engine:** deliberately separated from storage, so it reads from wherever the data lives (HDFS, S3, Kafka, databases) instead of forcing you to move the data. **Libraries:** most of Spark's value is in its libraries (SQL, MLlib, Streaming, GraphX) built on that engine.

## 2. Plug and play: Spark needs two partners

![Spark partners](../assets/diagrams/12_spark_partners.png)
<sub>✏️ [edit](../assets/diagrams/12_spark_partners.excalidraw)</sub>

## 3. Why Spark is faster than MapReduce

- **MapReduce:** a chain of *n* jobs = **2n disk I/Os** (read + write per job).
- **Spark:** read once → transform in memory → write once.
- Plus **lazy evaluation**: Spark sees the whole plan before running, so it can optimize it (see [RDD Fundamentals](02_RDD_Fundamentals.md)).

> 💡 "In-memory" doesn't mean Spark never touches disk. **Shuffle** data is written to local disk, and data that doesn't fit in RAM spills to disk. It just avoids disk *between* steps wherever possible.

## 4. API layers ⭐

![Spark API layers](../assets/diagrams/13_spark_api_layers.png)
<sub>✏️ [edit](../assets/diagrams/13_spark_api_layers.excalidraw)</sub>

| API | Ease | Flexibility |
|---|---|---|
| **RDD** (Spark Core) | Hardest | Most flexible |
| **DataFrame** | Medium | Medium |
| **Spark SQL** | Easiest | Least flexible |

> 📘 **Book insight (Ch 4, Ch 12):** the book's advice is to use the **Structured APIs** (DataFrames / SQL) for almost everything, because the **Catalyst optimizer** can rewrite their plans. Spark can't see inside an RDD's Python lambdas, so RDD code is never optimized for you. Drop down to RDDs only when you need very fine control over physical data placement, or are maintaining legacy code. Learning RDDs first still pays off: **every DataFrame becomes RDDs underneath**, and partitions, shuffles, stages and lineage are easiest to understand at this level.

> 📘 **Python note (Ch 12):** RDDs in **PySpark** are noticeably slower than in Scala, because every record must be serialized between the JVM and Python worker processes. DataFrames avoid most of that cost. One more reason to prefer them in real projects.

## 5. Apache Spark vs Databricks

**Spark** is the open-source engine. **Databricks** is the company founded by Spark's creators; it sells Spark **on the cloud** (AWS / Azure / GCP) with extras: an optimized runtime, cluster management, **Delta Lake**, collaborative notebooks and security.

## 6. Every Spark program has three steps

```python
rdd = spark.sparkContext.textFile("/data/input")    # 1. LOAD   (from storage into memory)
result = rdd.map(...).filter(...)                   # 2. TRANSFORM (lazy)
result.saveAsTextFile("/data/output")               # 3. WRITE / ACTION (triggers execution)
```

## ✅ Key takeaways
- Spark = general purpose + in-memory + compute engine; it needs **storage + a resource manager**.
- Faster than MR because of in-memory processing **and** lazy, whole-plan optimization.
- Real projects use **DataFrames/SQL**; RDDs teach you how Spark actually works.
