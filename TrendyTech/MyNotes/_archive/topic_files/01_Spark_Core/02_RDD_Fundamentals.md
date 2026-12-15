# 02 · RDD Fundamentals: lazy evaluation, DAG & lineage

> **Course:** Weeks 3–4 · **Book:** Ch 2 (transformations, actions, lazy evaluation), Ch 12 "Resilient Distributed Datasets" · [← Prev](01_Spark_Introduction.md) · [Index](../README.md) · [Next → Spark Architecture](03_Spark_Architecture.md)

**In one line:** an RDD is an **immutable**, **partitioned** collection spread across the cluster's **RAM**. Spark records *how* to build it (lineage) and only runs the work when an **action** asks for a result.

---

## 1. What is an RDD?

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

## 2. HDFS block ↔ RDD partition

![Block to partition](../assets/diagrams/14_block_to_partition.png)
<sub>✏️ [edit](../assets/diagrams/14_block_to_partition.excalidraw)</sub>

- Reading from HDFS: **1 block → 1 partition** (1:1). All partitions of one file together form **one RDD**.
- **HDFS blocks are spread across disks; RDD partitions are spread across memory.**

## 3. Transformations vs Actions ⭐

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

## 4. The DAG and lazy evaluation

Every transformation adds a step to the **DAG (Directed Acyclic Graph)**, Spark's execution plan. *Directed* = data flows one way; *acyclic* = no loops.

![Lazy DAG](../assets/diagrams/15_rdd_dag.png)
<sub>✏️ [edit](../assets/diagrams/15_rdd_dag.excalidraw)</sub>

**Why lazy?** Spark sees the **whole plan** before doing any work:
- `textFile(2 GB).take(1)` reads only the **first partition**, not all 2 GB.
- `map → filter` are **pipelined**: each record goes through both in **one pass**, with no intermediate dataset built in between.

> ⚠️ **Correction (important):** my notes call this **"predicate push-down"** and say Spark *rearranges* the transformation steps. For **RDDs** that's not accurate. Spark can't see inside your lambdas, so it **never reorders** RDD transformations. What it does is **pipelining** + reading only what the action needs. **Real predicate push-down** belongs to the **DataFrame / SQL Catalyst optimizer**: it moves filters earlier, even **into the data source** (Parquet, JDBC), and reorders joins. That comes in the Spark SQL module.

## 5. Resilience: lineage + immutability ⭐

![Lineage recovery](../assets/diagrams/16_lineage_recovery.png)
<sub>✏️ [edit](../assets/diagrams/16_lineage_recovery.excalidraw)</sub>

- **Lineage** = the recorded chain of transformations from the source to this RDD.
- **Immutability** guarantees the parents haven't changed, so replaying the lineage gives exactly the same partition.
- Only the **lost partition** is recomputed, not the whole dataset.

| System | Fault tolerance by |
|---|---|
| HDFS | **Replication** (store copies) |
| Spark | **Lineage + immutability** (recompute) |

## 6. DAG vs Lineage graph

| | Lineage graph | DAG |
|---|---|---|
| Scope | History of **one** RDD | The **whole job**: all RDDs, transformations, **stages** |
| Purpose | Fault tolerance, debugging | Execution planning and optimization |
| See it | `print(rdd.toDebugString().decode())` | Spark UI → *DAG Visualization* |

Lineage is the **foundation** the DAG is built from.

> 💡 **Tip:** to keep the Spark UI (port 4040) alive after a script finishes so you can inspect the DAG, add `from sys import stdin; stdin.readline()` at the end. Press Enter to exit.

## ✅ Key takeaways
- RDD = **DIIR**; 1 HDFS block → 1 partition.
- Transformations are **lazy** (they build the DAG); **actions** run it.
- Laziness enables **pipelining** and reading only what's needed. True predicate push-down is a **DataFrame** feature.
- Fault tolerance = **recompute from lineage**, not copies.
