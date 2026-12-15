# 01 · Big Data & Data Engineering Basics

> **Course:** Week 1 · [Index](../README.md) · [Next → HDFS](02_HDFS.md)

**In one line:** big data is too large for one machine, so we spread both **storage** and **compute** across a **cluster**.

---

## 1. What makes data "big"? The 5 V's

| V | Meaning | Example |
|---|---|---|
| **Volume** | Too large for one machine | Petabytes of sensor or social media data |
| **Variety** | Structured, semi-structured, unstructured | DB tables · CSV/JSON/XML · images, logs, video |
| **Velocity** | Speed at which new data arrives | iPhones sold in the last hour during a sale |
| **Veracity** | Quality / correctness | Missing or malformed records |
| **Value** | Business insight we can extract | Decisions driven by the data |

## 2. Monolithic vs Distributed

| | Monolithic | Distributed |
|---|---|---|
| Shape | One big machine | A **cluster** of ordinary machines (nodes) |
| Scaling | **Vertical**: bigger CPU or RAM | **Horizontal**: add more nodes |
| Limit | Hardware ceiling; 2× cost ≠ 2× speed | Near-linear scaling |
| Failure | One box down = everything down | Designed to survive node failures |

A **resource** = **CPU cores** (compute) + **RAM** (memory) + **disk** (storage).

## 3. Stages of a data pipeline

![Data pipeline stages](../assets/diagrams/01_de_workflow.png)
<sub>✏️ [edit](../assets/diagrams/01_de_workflow.excalidraw)</sub>

## 4. Schema on Write vs Schema on Read

| | Schema on **Write** | Schema on **Read** |
|---|---|---|
| Schema checked | While **writing** | While **reading** |
| Typical system | OLTP DBs, data warehouses (Redshift, Snowflake) | Data lakes (S3 + Athena, HDFS + Hive) |
| Strength | Clean, trusted data | Ingest **any** data fast, worry about structure later |
| Weakness | Slow to onboard new data | Bad data found only at query time |

> 💡 **Analogy:** schema on write is a **library**: a book is catalogued before it goes on a shelf. Schema on read is a **storage room**: throw the boxes in, check what's inside when you open one.

## 5. Serverless vs Serverful (Managed)

| | Serverless | Serverful (Managed / Dedicated) |
|---|---|---|
| Resources | None dedicated | Dedicated, always-on cluster |
| Pricing | **Pay as you go** | **Fixed**, based on configuration |
| Use when | Light or ad-hoc workloads; performance not critical | Heavy, frequent jobs; predictable performance needed |
| Examples | **Athena** (~$5 per TB scanned), Synapse Serverless | **Redshift**, Synapse Dedicated pools |

> 💡 Because Athena bills by data **scanned**, storing data as **compressed, partitioned Parquet** cuts both cost and run time. Athena then reads only the columns and partitions a query needs.

## ✅ Key takeaways
- Big data ⇒ **distributed** storage + compute, scaled **horizontally**.
- Data lakes use **schema on read**; warehouses use **schema on write**.
- Serverless = pay per use; managed = fixed cost, predictable performance.
