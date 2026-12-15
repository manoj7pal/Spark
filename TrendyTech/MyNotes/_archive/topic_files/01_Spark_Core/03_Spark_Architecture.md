# 03 · Spark Architecture & Spark on YARN

> **Course:** Week 4 · **Book:** Ch 15 "How Spark Runs on a Cluster" · [← Prev](02_RDD_Fundamentals.md) · [Index](../README.md) · [Next → Execution](04_Execution_Jobs_Stages_Tasks.md)

**In one line:** every Spark application = **one Driver** (the brain) + **many Executors** (the muscle). A cluster manager such as YARN provides the machines they run on.

---

## 1. Driver & Executors ⭐

![Driver and executors](../assets/diagrams/17_driver_executors.png)
<sub>✏️ [edit](../assets/diagrams/17_driver_executors.excalidraw)</sub>

| Process | Job |
|---|---|
| **Driver** | Runs your `main` code; builds the DAG; splits it into tasks; **schedules** them on executors and **monitors** them |
| **Executor** | Runs tasks on its partitions; **caches** data; reports back to the driver |

> 📘 **Book insight (Ch 15):** an executor is **dedicated to one application**. Executors are not shared between Spark apps, which is why two apps can't share cached data directly.

## 2. Entry point: SparkSession vs SparkContext

- **SparkContext (`sc`)**: the original entry point, for the **RDD** API.
- **SparkSession (`spark`)**, Spark 2.0+: the **umbrella** entry point. It contains the SparkContext, SQL, Hive support and more, and the driver uses it to track executors and their status.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("my-app")
         .master("yarn")              # "local[*]" on your laptop
         .enableHiveSupport()
         .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("ERROR")               # WARN (default) · INFO · ERROR · FATAL
```

**Two ways to run code:** interactive (`pyspark`, `spark-shell`, notebooks) or submit a job (`spark-submit my_job.py`).

## 3. Deploy modes: where does the Driver live? ⭐

![Deploy modes](../assets/diagrams/18_deploy_modes.png)
<sub>✏️ [edit](../assets/diagrams/18_deploy_modes.excalidraw)</sub>

| Mode | Driver runs on | Use for |
|---|---|---|
| **Client** | Your client / gateway machine | Dev, notebooks: you see output live |
| **Cluster** | **Inside the YARN Application Master** | **Production**: survives your laptop closing |
| **Local** | Driver + executors in **one JVM**, no cluster | Learning, unit tests |

**Executors always run on the cluster**; only the driver moves.

> 📘 **Book insight (Ch 15):** in client mode the driver is far from the executors, and **every task result and scheduling message crosses the network** between your machine and the cluster. Another reason production jobs run in cluster mode.

## 4. Spark on YARN: step by step (client mode)

![Spark on YARN client mode](../assets/diagrams/19_spark_yarn_client.png)
<sub>✏️ [edit](../assets/diagrams/19_spark_yarn_client.excalidraw)</sub>

1. You start `spark-shell` / a notebook → a **SparkSession** (and the **Driver**) is created locally.
2. The request goes to the **YARN Resource Manager**.
3. The RM creates a container on a Node Manager and launches an **Application Master**.
4. The AM **negotiates** executor containers with the RM.
5. The RM creates the containers on Node Managers and informs the AM.
6. The AM launches **executor** processes in those containers.
7. From now on the **Driver and Executors talk directly**; YARN is out of the loop.

**Cluster mode:** identical, except the **Driver runs inside the AM** instead of on your machine.

> 📘 **Book insight (Ch 15), the life of an application:**
> **Outside** Spark: client request → launch driver → driver requests executors → execution → completion (executors released).
> **Inside** Spark: your code → **logical plan** → **physical plan** → **jobs** → **stages** → **tasks**. That inside view is the next file.

## ✅ Key takeaways
- **1 Driver + N Executors** per application; executors are private to that app.
- Client mode = driver on the gateway (dev); cluster mode = driver in the YARN AM (prod).
- YARN only hands out containers; once executors are up, driver ↔ executors talk directly.
