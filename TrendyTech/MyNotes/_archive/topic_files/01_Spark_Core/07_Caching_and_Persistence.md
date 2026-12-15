# 07 · Caching & Persistence

> **Course:** Week 4 · **Book:** Ch 19 "Performance Tuning" (temporary data storage / caching) · [← Prev](06_Partitioning.md) · [Index](../README.md) · [Next → Shared Variables](08_Shared_Variables.md)

**In one line:** every action re-runs the DAG from the start. **`cache()` / `persist()`** keep an RDD you reuse, so the next action reads it instead of recomputing it.

---

## 1. The problem: multiple actions

```python
rdd2 = rdd1.map(...).filter(...)    # expensive
rdd2.count()                        # Job 1: runs the whole DAG
rdd2.take(5)                        # Job 2: runs the whole DAG AGAIN
```

| Reused automatically? | |
|---|---|
| ✅ **Shuffle files** | Output of a shuffle is on disk; later actions reuse it ("**skipped stages**" in the UI) |
| ❌ **Narrow results** | Recomputed every time, unless you `cache()` / `persist()` |

![Why cache](../assets/diagrams/25_cache_flow.png)
<sub>✏️ [edit](../assets/diagrams/25_cache_flow.excalidraw)</sub>

## 2. `cache()` vs `persist()`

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

## 3. Storage levels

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

## ✅ Key takeaways
- Cache only data reused by **2+ actions**; cache it **after** the expensive transformations.
- `cache()` = `persist(MEMORY_ONLY)` for RDDs; prefer `MEMORY_AND_DISK` when unsure.
- Shuffle files are reused automatically; narrow results are not.
