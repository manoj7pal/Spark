# 🎯 Interview Questions

> [Index](../README.md) · [← Cheat Sheet](Cheat_Sheet.md) · [Glossary →](Glossary.md)
>
> Click a question to reveal the answer. Try answering out loud first.

## Foundations

<details><summary><b>Why is the HDFS block size 128 MB?</b></summary>

Smaller blocks → too many blocks → NameNode metadata explodes. Larger blocks → too few blocks → little parallelism. 128 MB balances the two.
</details>

<details><summary><b>What is checkpointing in HDFS?</b></summary>

Merging the FsImage (snapshot) with the Edit Logs (changes since the snapshot) into a new FsImage. The Secondary/Standby NN does it periodically, so restarts are fast and the edit logs stay small.
</details>

<details><summary><b>What problems did YARN solve?</b></summary>

JobTracker scalability (around 4K nodes), fixed map/reduce slots (under-utilization), and MR-only clusters. The RM schedules, one AM per app monitors, NMs execute, and containers are flexible.
</details>

<details><summary><b>Why can't a combiner always be used?</b></summary>

The function must be associative and commutative. Sum, count, max and min are fine; average is not, unless you emit (sum, count) pairs.
</details>

## Spark Core

<details><summary><b>How does Spark achieve fault tolerance without replication?</b></summary>

Immutability + the lineage graph. A lost partition is recomputed by replaying its transformations from the source data.
</details>

<details><summary><b>Transformation vs action?</b></summary>

A transformation is lazy and returns an RDD (it adds to the DAG). An action triggers execution and returns a local result or writes output.
</details>

<details><summary><b>Why is lazy evaluation useful?</b></summary>

Spark sees the whole plan before running anything: it pipelines narrow transformations into one pass, reads only the partitions an action needs (e.g. `take(1)`), and, for DataFrames, lets Catalyst optimize the plan.
</details>

<details><summary><b>How many jobs, stages and tasks will run?</b></summary>

Jobs = actions; stages = wide transformations + 1; tasks = partitions per stage.
</details>

<details><summary><b>reduceByKey vs groupByKey?</b></summary>

reduceByKey combines on each node before the shuffle, so less data moves. groupByKey shuffles every record and risks OOM on skewed keys. Prefer reduceByKey or aggregateByKey.
</details>

<details><summary><b>repartition vs coalesce?</b></summary>

repartition: full shuffle (wide), can increase or decrease, gives even sizes. coalesce: decrease only, merges partitions locally (narrow), cheaper.
</details>

<details><summary><b>Client vs cluster deploy mode?</b></summary>

Client mode: the driver runs on the client/gateway machine (dev, notebooks). Cluster mode: the driver runs inside the YARN Application Master (production). Executors always run on the cluster.
</details>

<details><summary><b>cache vs persist?</b></summary>

cache() = persist() with the default level (MEMORY_ONLY for RDDs). persist lets you choose memory, disk, serialization and replication. Both are lazy.
</details>

<details><summary><b>What is a broadcast join and when do you use it?</b></summary>

Copy the small table to every executor and join with a local lookup, so no shuffle is needed. Use it when one side is small (dimension tables).
</details>

<details><summary><b>Why can accumulators give wrong counts?</b></summary>

Updates inside transformations can be applied more than once when tasks are retried, speculated or recomputed. Exactly-once is guaranteed only inside actions such as foreach.
</details>

<details><summary><b>Why prefer DataFrames over RDDs in real projects?</b></summary>

The Catalyst optimizer can rewrite DataFrame/SQL plans (predicate push-down, join reordering) and skip Python serialization overhead. RDD lambdas are opaque to Spark, so they can't be optimized.
</details>
