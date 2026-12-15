# 03 · YARN – Resource Management

> **Course:** Weeks 2–3 · **Book:** Ch 15 (cluster managers) · [← Prev](02_HDFS.md) · [Index](../README.md) · [Next → MapReduce](04_MapReduce.md)

**In one line:** YARN (*Yet Another Resource Negotiator*) decides **who gets how much CPU and RAM** on the cluster. Spark asks YARN for its executors.

---

## 1. Hadoop v1 and why it broke

In v1, one **JobTracker** (master) did resource negotiation, scheduling **and** monitoring for **every** job. **TaskTrackers** (one per DataNode) just ran the tasks.

| v1 problem | Cause |
|---|---|
| **Scalability** | Beyond about **4,000 nodes** the JobTracker became the bottleneck |
| **Under-utilization** | **Fixed** map slots and reduce slots: map jobs waited while reduce slots sat idle |
| **MapReduce only** | No other engine could run on the cluster |

## 2. Hadoop v2: YARN splits the work

| Responsibility | Hadoop v1 | Hadoop v2 (YARN) |
|---|---|---|
| Scheduling | JobTracker | **Resource Manager (RM)**: master |
| Monitoring | JobTracker | **Application Master (AM)**: **one per application** |
| Task execution | TaskTracker | **Node Manager (NM)**: slave, one per node |
| Resource unit | Fixed slots | **Container** = memory + CPU, any size |

![YARN job flow](../assets/diagrams/09_yarn_job_flow.png)
<sub>✏️ [edit](../assets/diagrams/09_yarn_job_flow.excalidraw)</sub>

**How YARN fixes v1:** the RM only schedules, and one AM per app monitors (instead of one JobTracker for everything). It can run Spark, Tez and others, not just MR. Containers are flexible, so the cluster is fully used.

## 3. Uber mode (Uberization)

If a job is small enough to fit inside the **AM's own container**, the AM runs the tasks itself instead of requesting more containers. That saves container start-up time.

> 💡 Off by default (`mapreduce.job.ubertask.enable=false`). "Small" by default means fewer than 10 maps, at most 1 reducer, and input under one block.

> 📘 **Book insight (Ch 15):** be careful with the word "driver" or "master". The **cluster manager** (e.g. YARN) has its *own* master (the RM) and workers (NMs), which are **machines**. Spark's **driver** and **executors** are **processes** that run *inside* the containers the cluster manager hands out. Two separate layers of master/worker.

## ✅ Key takeaways
- **RM** = scheduling · **AM** = monitoring (1 per app) · **NM** = execution · **container** = CPU + RAM.
- Spark on YARN = Spark's driver and executors live in YARN containers (see [Spark Architecture](../01_Spark_Core/03_Spark_Architecture.md)).
