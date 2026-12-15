# 📖 Glossary

> [Index](../README.md) · [← Interview Questions](Interview_Questions.md)

| Term | Meaning | Notes |
|---|---|---|
| **Accumulator** | Shared variable that executors add to and the driver reads | [08](../01_Spark_Core/08_Shared_Variables.md) |
| **Action** | Operation that triggers execution and returns a result | [02](../01_Spark_Core/02_RDD_Fundamentals.md) |
| **Application Master (AM)** | One per YARN app; negotiates containers and monitors tasks | [YARN](../00_Foundations/03_YARN.md) |
| **Broadcast variable** | Read-only data cached once per executor | [08](../01_Spark_Core/08_Shared_Variables.md) |
| **Checkpointing (HDFS)** | Merging FsImage + Edit Logs into a new FsImage | [HDFS](../00_Foundations/02_HDFS.md) |
| **Combiner** | Local reduce on the mapper side before the shuffle | [MR](../00_Foundations/04_MapReduce.md) |
| **Container** | A YARN bundle of CPU + memory | [YARN](../00_Foundations/03_YARN.md) |
| **DAG** | Directed Acyclic Graph: Spark's execution plan | [02](../01_Spark_Core/02_RDD_Fundamentals.md) |
| **Data locality** | Running computation where the data is stored | [MR](../00_Foundations/04_MapReduce.md) |
| **Driver** | Process that plans, schedules and monitors a Spark app | [03](../01_Spark_Core/03_Spark_Architecture.md) |
| **Edge / Gateway node** | Secure, client-facing entry point to the cluster | [HDFS](../00_Foundations/02_HDFS.md) |
| **Executor** | Process on a worker that runs tasks and caches data; private to one app | [03](../01_Spark_Core/03_Spark_Architecture.md) |
| **Federation** | Several NameNodes, each owning part of the namespace | [HDFS](../00_Foundations/02_HDFS.md) |
| **Lineage** | Chain of transformations that produced an RDD | [02](../01_Spark_Core/02_RDD_Fundamentals.md) |
| **Narrow / wide dependency** | Each output partition needs one / many input partitions | [04](../01_Spark_Core/04_Execution_Jobs_Stages_Tasks.md) |
| **Pair RDD** | RDD of (key, value) tuples | [05](../01_Spark_Core/05_RDD_Operations.md) |
| **Partition** | A chunk of an RDD processed by one task | [06](../01_Spark_Core/06_Partitioning.md) |
| **Partitioner** | Decides which partition a key goes to (Hash / Range / custom) | [06](../01_Spark_Core/06_Partitioning.md) |
| **Pipelining** | Running several narrow transformations in one pass per record | [04](../01_Spark_Core/04_Execution_Jobs_Stages_Tasks.md) |
| **Resource Manager (RM)** | YARN master that schedules cluster resources | [YARN](../00_Foundations/03_YARN.md) |
| **Shuffle** | Redistributing data across the network between stages | [04](../01_Spark_Core/04_Execution_Jobs_Stages_Tasks.md) |
| **Speculative execution** | Running a backup copy of a slow task; the first to finish wins | [HDFS](../00_Foundations/02_HDFS.md) |
| **Stage** | Group of tasks that runs without a shuffle | [04](../01_Spark_Core/04_Execution_Jobs_Stages_Tasks.md) |
| **Task** | Smallest unit of work: one partition in one stage | [04](../01_Spark_Core/04_Execution_Jobs_Stages_Tasks.md) |
| **Transformation** | Lazy operation that returns a new RDD | [02](../01_Spark_Core/02_RDD_Fundamentals.md) |
| **Uber mode** | Small MR job runs inside the AM's own container | [YARN](../00_Foundations/03_YARN.md) |
