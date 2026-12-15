# 02 · HDFS – Distributed Storage

> **Course:** Week 2 · [← Prev](01_Big_Data_and_DE_Basics.md) · [Index](../README.md) · [Next → YARN](03_YARN.md)

**In one line:** HDFS splits files into **128 MB blocks**, stores **3 copies** of each across DataNodes, and keeps the "where is what" map on the **NameNode**.

> Why this matters for Spark: when Spark reads from HDFS, **1 block → 1 RDD partition → 1 task**. Block size directly controls Spark's parallelism.

---

## 1. Architecture: Master / Slave

![HDFS architecture](../assets/diagrams/02_hdfs_architecture.png)
<sub>✏️ [edit](../assets/diagrams/02_hdfs_architecture.excalidraw)</sub>

- **NameNode (master)** holds the **metadata**, also called *block mapping info*: which blocks make up a file and which DataNodes hold them, plus permissions (`rwx` = `4 2 1` for **u**ser / **g**roup / **o**thers).
- **DataNodes (slaves)** store the actual blocks.
- The client asks the NameNode **where** the blocks are, then reads or writes them **directly** on the DataNodes.
- 📖 **Analogy:** a 1000-page book. The **index page** is the NameNode; the **pages** are the DataNodes.

**Blocks:** 64 MB in Hadoop v1 and 128 MB in v2+. A 500 MB file → 128 + 128 + 128 + **116** MB = **4 blocks** (the last block takes only the space it needs).

## 2. Why 128 MB? ⭐

![Block size trade-off](../assets/diagrams/03_block_size.png)
<sub>✏️ [edit](../assets/diagrams/03_block_size.excalidraw)</sub>

Block size and the number of blocks work against each other. Too small overloads the NameNode with metadata; too large kills parallelism. 128 MB is the balance point.

## 3. Fault tolerance

| Failure | Handled by |
|---|---|
| **DataNode** dies | **Heartbeats** (every 3 s) + **replication factor 3**. Under-replicated blocks are re-copied to healthy nodes |
| **NameNode** dies | **Checkpointing** + **High Availability** (Standby NN, Journal Nodes) |
| NameNode **overloaded** | **Federation** |

> ⚠️ **Correction:** my notes say a DN is marked dead after *10 missed heartbeats*. The real Hadoop default is about **10.5 minutes** without a heartbeat. The long timeout prevents a short network blip from triggering a re-replication storm.

### 3.1 FsImage, Edit Logs & Checkpointing ⭐

| File | What | DB analogy |
|---|---|---|
| **FsImage** | Snapshot of the whole namespace | Full backup |
| **Edit Logs** | Every change **since** the snapshot | Write-ahead log (WAL) |

Latest state = FsImage + replayed Edit Logs. Merging them is heavy work, so the **Secondary/Standby NN** does it in the background. That merge is **checkpointing**.

![Checkpointing](../assets/diagrams/04_checkpointing.png)
<sub>✏️ [edit](../assets/diagrams/04_checkpointing.excalidraw)</sub>

> ⚠️ **Correction:** my notes say "every 30 seconds". The default is **every 1 hour** or **after 1 million transactions**, whichever comes first.

### 3.2 High Availability: Quorum Journal Nodes

If the FsImage and Edit Logs live in one shared folder, that folder becomes a single point of failure. The fix is a **quorum** (odd number) of Journal Nodes.

![NameNode HA](../assets/diagrams/05_namenode_ha.png)
<sub>✏️ [edit](../assets/diagrams/05_namenode_ha.excalidraw)</sub>

> ⚠️ **Correction:** Hadoop 3 allows **several Standby** NameNodes, but still only **one Active** NN per namespace. Several *active* NNs exist only with Federation.

### 3.3 Federation: scaling the NameNode

![Federation](../assets/diagrams/06_federation.png)
<sub>✏️ [edit](../assets/diagrams/06_federation.excalidraw)</sub>

## 4. Rack awareness

A **rack** = servers sharing one switch and power supply, so the whole rack can fail together.

![Rack awareness](../assets/diagrams/07_rack_awareness.png)
<sub>✏️ [edit](../assets/diagrams/07_rack_awareness.excalidraw)</sub>

| Strategy | Problem |
|---|---|
| All copies on one rack | Rack dies → data lost |
| All copies on different racks | Every write crosses racks → slow |
| ✅ **Balanced** (default) | 2 copies on one rack + 1 on another |

## 5. Erasure coding (Hadoop 3)

Stores **parity blocks** instead of full copies; a lost block is mathematically **rebuilt** from the rest.

![Erasure coding](../assets/diagrams/08_erasure_coding.png)
<sub>✏️ [edit](../assets/diagrams/08_erasure_coding.excalidraw)</sub>

> 💡 Erasure coding saves storage but costs CPU to rebuild and loses data locality, so it's used for **cold** data. Hot data keeps 3× replication.

## 6. Other must-know terms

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

## ✅ Key takeaways
- NN = metadata, DN = data; the client reads data **directly** from DNs.
- 128 MB blocks × replication 3; block count drives Spark's partition count.
- NN failure → checkpointing + HA (Journal Node quorum); NN overload → Federation.
