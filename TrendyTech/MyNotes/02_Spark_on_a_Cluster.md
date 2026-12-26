# 02 · Spark on a Cluster

> [📒 Index](README.md) · ← [01 · Spark Core & RDDs](01_Spark_Core_and_RDDs.md) · [03 · DataFrames & Spark SQL](03_DataFrames_and_Spark_SQL.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

How a Spark application actually runs on a cluster: the driver and executors, client vs cluster mode, how YARN hands out resources, how to watch a running application, and how to request resources and launch jobs with `spark-submit`.

## Contents

- [1. Spark Architecture & Deploy Modes](#1-spark-architecture--deploy-modes)
- [2. YARN in Depth: Resource Manager, Node Manager & Application Master](#2-yarn-in-depth-resource-manager-node-manager--application-master)
- [3. Monitoring: Resource Manager UI, Spark UI & History Server](#3-monitoring-resource-manager-ui-spark-ui--history-server)
- [4. Resource Allocation & spark-submit](#4-resource-allocation--spark-submit)

---

## 1. Spark Architecture & Deploy Modes

> **Course:** Week 4 · **Book:** Ch 15 "How Spark Runs on a Cluster"

**In one line:** every Spark application = **one Driver** (the brain) + **many Executors** (the muscle). A cluster manager such as YARN provides the machines they run on.

### 1.1 Driver & Executors ⭐

![Driver and executors](assets/diagrams/17_driver_executors.png)
<sub>✏️ [edit](assets/diagrams/17_driver_executors.excalidraw)</sub>

| Process | Job |
|---|---|
| **Driver** | Runs your `main` code; builds the DAG; splits it into tasks; **schedules** them on executors and **monitors** them |
| **Executor** | Runs tasks on its partitions; **caches** data; reports back to the driver |

> 📘 **Book insight (Ch 15):** an executor is **dedicated to one application**. Executors are not shared between Spark apps, which is why two apps can't share cached data directly.

> 🎤 **Interview explanation:** Every Spark application has **one driver and many executors**. The **driver** runs the main program, turns the code into a DAG, splits it into tasks, and schedules and monitors them. **Executors** are processes on worker nodes that run the tasks, hold cached data and report back. Executors belong to **one application only**.

### 1.2 Entry point: SparkSession vs SparkContext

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

> 🎤 **Interview explanation:** **SparkContext** is the original entry point for the RDD API and the connection to the cluster. Since Spark 2.0, **SparkSession** is the unified entry point: it wraps the SparkContext and adds SQL, DataFrames and Hive support. Today I create a SparkSession and use `spark.sparkContext` when I need RDDs.

### 1.3 Deploy modes: where does the Driver live? ⭐

![Deploy modes](assets/diagrams/18_deploy_modes.png)
<sub>✏️ [edit](assets/diagrams/18_deploy_modes.excalidraw)</sub>

| Mode | Driver runs on | Use for |
|---|---|---|
| **Client** | Your client / gateway machine | Dev, notebooks: you see output live |
| **Cluster** | **Inside the YARN Application Master** | **Production**: survives your laptop closing |
| **Local** | Driver + executors in **one JVM**, no cluster | Learning, unit tests |

**Executors always run on the cluster**; only the driver moves.

> 💡 **Week 6 recap:** the course also calls client mode **interactive** and cluster mode **non-interactive**. In client mode the application depends on the client/gateway machine: **if that machine or your session goes down, the application dies with it**. In cluster mode the code is packaged and submitted with `spark-submit --deploy-mode cluster`, so it keeps running independently, which is why production jobs use cluster mode.

> 📘 **Book insight (Ch 15):** in client mode the driver is far from the executors, and **every task result and scheduling message crosses the network** between your machine and the cluster. Another reason production jobs run in cluster mode.

> 🎤 **Interview explanation:** The deploy mode decides **where the driver runs**. In **client mode** it runs on the machine that submitted the job (an edge node or notebook), which suits development because you see output directly. In **cluster mode** it runs inside the **YARN Application Master**, which is what production uses. Executors always run on the cluster; **local mode** runs everything in one JVM for testing.

### 1.4 Spark on YARN: step by step (client mode)

![Spark on YARN client mode](assets/diagrams/19_spark_yarn_client.png)
<sub>✏️ [edit](assets/diagrams/19_spark_yarn_client.excalidraw)</sub>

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

> 🎤 **Interview explanation:** When I start Spark on YARN in client mode, the **driver** starts locally and asks the **Resource Manager** for an application. The RM launches an **Application Master** in a container, the AM negotiates **executor containers**, and Node Managers start the executors. From then on the **driver talks to the executors directly**. In cluster mode the only difference is that the driver runs inside the AM.

### 🎤 Interview explanation: the whole topic

> **Q: "What happens when you submit a Spark application on YARN?"**
>
> "Every Spark application has one **driver** and many **executors**. The driver runs my main code, builds the DAG and schedules tasks; executors run the tasks and cache data. On YARN, `spark-submit` asks the Resource Manager for an Application Master. The AM requests executor containers, YARN launches executors in them, and from then on the driver talks to the executors directly. In **client mode** the driver runs on my gateway machine, which suits notebooks and debugging. In **cluster mode** it runs inside the AM on the cluster, which is what we use in production."

**Likely follow-ups**

- **SparkSession vs SparkContext?**  
  SparkContext is the RDD-level entry point; SparkSession (2.0+) wraps it together with SQL/Hive and is the single entry point today.
- **What if an executor dies?**  
  The driver reschedules its tasks elsewhere and lost partitions are recomputed from lineage (cached data on it must be rebuilt).
- **What if the driver dies?**  
  The application fails, because the driver holds the plan and scheduling state. In cluster mode YARN can retry the AM attempt.

### ✅ Key takeaways
- **1 Driver + N Executors** per application; executors are private to that app.
- Client mode = driver on the gateway (dev); cluster mode = driver in the YARN AM (prod).
- YARN only hands out containers; once executors are up, driver ↔ executors talk directly.

[⬆ Back to contents](#contents)

---

## 2. YARN in Depth: Resource Manager, Node Manager & Application Master

> **Course:** Week 8 · **Book:** Ch 17 "Deploying Spark"

**In one line:** YARN shares one cluster among many applications: the **Resource Manager** hands out containers, **Node Managers** run them, and each application gets its own **Application Master**.

### 2.1 YARN's moving parts: who does what ⭐

![YARN job flow](assets/diagrams/44_yarn_job_flow.png)
<sub>✏️ [edit](assets/diagrams/44_yarn_job_flow.excalidraw)</sub>

Hadoop has three core components: **HDFS** for storage (NameNode + DataNodes), **MapReduce** for processing, and **YARN** ("Yet Another Resource Negotiator") for resource management. Spark replaces MapReduce but keeps using HDFS and YARN.

| YARN piece | Runs on | Job |
|---|---|---|
| **Resource Manager (RM)** | Master node, one per cluster | Owns the cluster's total CPU and memory; decides which application gets which containers |
| **Node Manager (NM)** | Every worker node | Launches and monitors the containers on its own machine; reports health to the RM |
| **Container** | Worker node | A slice of one machine's resources, e.g. *2 GB RAM + 1 vcore*. Executors and the AM run inside containers |
| **Application Master (AM)** | One container, **one per application** | A "local manager" for one application: asks the RM for more containers and tracks its tasks |

**What happens when an application is submitted** (the generic Hadoop flow from class, e.g. `hadoop jar my.jar`):

1. The request goes to the **Resource Manager**.
2. The RM picks a Node Manager and has it start a **container**.
3. An **Application Master** starts inside that container.
4. The AM asks the **NameNode** where the input file's blocks live, so it can request containers **close to the data** (data locality).
5. The AM negotiates more containers from the RM, e.g. two containers of 2 GB / 1 core on worker 1 and one of 1 GB / 1 core on worker 2.
6. The Node Managers on those workers launch the containers and keep monitoring them.

Twenty running applications means twenty Application Masters: each app manages itself, so the RM doesn't become a bottleneck.

**Mapping this to Spark:** in **cluster mode** the Spark **driver runs inside the AM container**, so the AM effectively *is* the driver. In **client mode** the driver stays on the gateway node and the AM is only a small launcher that requests executor containers.

> ⚠️ **Correction:** the class notes say "the Application Master is the driver". That's true for **cluster mode** only. In client mode (notebooks, `pyspark` shell) the driver runs on the gateway machine, and the AM just asks YARN for executors on its behalf.

**The lab cluster, in numbers** (from the Resource Manager UI in class):

| Item | Value |
|---|---|
| Worker nodes | 3, each with 64 GB RAM, of which ~50 GB is given to YARN |
| Cluster total | **151 GB** memory, **90 vcores** |
| Smallest container YARN will hand out | `<memory: 1024 MB, vCores: 1>` |
| Largest container | `<memory: 8192 MB, vCores: 4>` |

Asking for a 12 GB executor on this cluster would fail, because no single container can be bigger than 8 GB. That is why executor sizing (see [Performance Tuning §2](07_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced)) always starts from the container limits.

> 💡 **YARN as an operating system:** YARN shares one cluster among many teams. The **Capacity Scheduler** splits it into queues, e.g. 60% for *sales* and 40% for *marketing*, so one team's heavy job can't starve the other.

> 📘 **Book insight (Ch 17 "Deploying Spark"):** Spark can run on several cluster managers: its own standalone manager, **YARN**, Kubernetes (and the older Mesos). Spark code doesn't change between them; only the `--master` setting and how resources are requested do. YARN is the natural choice when you already run Hadoop, because it gives you data locality with HDFS.

> 🎤 **Interview explanation:** YARN has a **Resource Manager** on the master that owns all cluster resources, and a **Node Manager** on every worker that launches and monitors **containers**, which are slices of CPU and memory. Each application gets its own **Application Master** in a container; it asks the NameNode where the data lives and requests containers near that data from the RM. For Spark in cluster mode, the driver runs inside the AM; in client mode the driver stays on the gateway and the AM only requests executors.

### 2.2 Uber mode (a MapReduce idea worth knowing)

**Definition:** in **uber mode**, a job that is *very small* runs entirely **inside the Application Master's own container**, instead of asking YARN for more containers. Allocating new containers takes seconds, which is wasted time for a tiny job.

YARN uses uber mode only when all of these hold (from the Week 8 FAQ):

| Check | Default limit |
|---|---|
| Uber mode switched on | `mapreduce.job.ubertask.enable = true` |
| Map tasks | ≤ 9 |
| Reduce tasks | 0 or 1 |
| Input size | ≤ one HDFS block (128 MB) |
| Resources | The work fits inside the AM's container |

> ⚠️ **Precision:** the property names start with `mapreduce.`, and that's the clue: **uber mode is a MapReduce feature**. Spark on YARN doesn't use it. A Spark application always has a driver and asks for executors (even a tiny one). The closest Spark equivalent for small work is **local mode** (`master("local[*]")`).

> 🎤 **Interview explanation:** Uber mode is a MapReduce-on-YARN optimization: if a job is tiny (a few map tasks, at most one reducer, input under one block), the Application Master runs the tasks inside its own container, which avoids the cost of allocating new containers. It's a MapReduce feature, not a Spark one; for small Spark work you'd use local mode instead.

### 🎤 Interview explanation: the whole topic

> **Q: "How does YARN give a Spark application its resources?"**
>
> "YARN has a Resource Manager on the master that owns the cluster's CPU and memory, and a Node Manager on every worker that launches and monitors containers. When an application is submitted, the RM starts an Application Master in a container; the AM asks the NameNode where the data lives and requests containers close to it, and the Node Managers launch them. For Spark, executors run in those containers; in cluster mode the driver runs inside the AM, while in client mode the AM only requests executors. Container sizes are bounded by YARN's minimum and maximum, which is why executor sizing starts from those limits. Uber mode, where a tiny job runs inside the AM, is a MapReduce feature, not a Spark one."

**Likely follow-ups**

- **Who is the Application Master in Spark?**  
  In cluster mode the driver runs inside the AM container. In client mode the driver is on the gateway node and the AM only requests executors.
- **Does Spark use uber mode?**  
  No. Uber mode is a MapReduce optimization; Spark always runs a driver plus executors (use local mode for small work).

### ✅ Key takeaways
- YARN = **Resource Manager** (cluster-wide) + **Node Managers** (per worker) + one **Application Master** per app; containers are bounded by YARN's min/max size.
- Uber mode is a MapReduce feature, not Spark's.

[⬆ Back to contents](#contents)

---

## 3. Monitoring: Resource Manager UI, Spark UI & History Server

> **Course:** Weeks 7, 9 · **Book:** Ch 18 "Monitoring and Debugging"

**In one line:** the **Resource Manager UI** shows every application on the cluster, the **Spark UI** shows one running application in depth, and the **History Server** shows it again after it finishes.

### 3.1 Watching your application: Resource Manager UI, Spark UI & History Server

| Tool | Shows | Available |
|---|---|---|
| **Resource Manager UI** (YARN, port 8088 by default) | Every application on the cluster: status, queue, memory and vcores used | While the cluster runs |
| **Spark UI** (driver, port 4040 by default) | One application in detail: Jobs, Stages, **Storage** (cached data), Environment, **Executors**, **SQL** (query plans) | **Only while the application is running** |
| **Spark History Server** | The same Spark UI pages, rebuilt from event logs | **After the application finishes** (`spark.stop()`) |

A running application doesn't appear in the History Server until it is stopped, and a stopped application has no live Spark UI. So you use the **Spark UI while it runs** and the **History Server afterwards**. In class, the Spark UI was reached through the Resource Manager UI by clicking the application's *ApplicationMaster* link.

**Dynamic allocation** (enabled on the lab cluster): an application starts with a minimum number of executors (lab: 2) and Spark **adds executors when tasks are waiting and removes idle ones**, up to a maximum (lab: 10). When `orders_df.count()` ran on the 1.1 GB file, the Executors tab showed new executors joining to finish the 9 tasks faster. The switches are `spark.dynamicAllocation.enabled`, `spark.dynamicAllocation.minExecutors` and `spark.dynamicAllocation.maxExecutors`.

> ⚠️ **Correction to my notes:** I wrote that "for every **job**, 2 executors are kicked off". The minimum applies to the **application**: executors stay allocated across all of its jobs, and Spark only scales between min and max as the backlog of tasks grows or executors sit idle.

> 🔗 Static vs dynamic allocation, with the settings and the shuffle-file catch, is covered in full in [§4.1](#41-static-vs-dynamic-resource-allocation-).

> 💡 **Lab tip:** the course's lab exposes the UIs through an SSH tunnel and the FoxyProxy browser extension (`ssh -ND 2222 <user>@<gateway>`). The Week 7 FAQ adds a simpler route: open the Resource Manager link the lab provides and click through to your application. Week 9 suggests a cleaner way to explore the Spark UI: the free **Databricks Community Edition** (one small cluster; the Spark UI opens from the cluster's drop-down menu).

> 📘 **Book insight (Ch 18 "Monitoring and Debugging"):** the History Server only works if the application wrote **event logs** while it ran: set `spark.eventLog.enabled=true` and `spark.eventLog.dir` to a shared location. When a job is slow, the book's routine is: check the **Jobs** tab for the slow job, drill into its **Stages** for skewed or slow tasks, then look at the **Executors** tab for memory, GC time and spills.

> 🎤 **Interview explanation:** I use three tools. The **Resource Manager UI** shows every application on the YARN cluster and how much memory and vcores each uses. The **Spark UI** shows one running application in depth: jobs, stages, cached data in the Storage tab, executors and SQL plans. Once the application stops, its Spark UI disappears and I use the **History Server**, which rebuilds the same pages from event logs. With dynamic allocation on, the Executors tab also shows executors being added and removed as load changes.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you monitor and debug a Spark application?"**
>
> "While it runs I use the Spark UI: the Jobs and Stages tabs to find slow stages and skewed tasks, the Storage tab for cached data, the Executors tab for memory, GC time and spills, and the SQL tab for query plans. The YARN Resource Manager UI shows all applications and their resource use. Once the application stops, the live UI disappears and I use the History Server, which rebuilds the same pages from event logs, so event logging must be enabled. With dynamic allocation on, the Executors tab also shows executors joining and leaving."

**Likely follow-ups**

- **Where do you see a finished application's jobs?**  
  In the Spark History Server, as long as event logging was enabled. The live Spark UI exists only while the app runs.
- **Why is my application missing from the History Server?**  
  It's still running, or event logging (`spark.eventLog.enabled`) wasn't on. On the course lab, only Spark 3 applications appear in the Spark 3 History Server.

### ✅ Key takeaways
- Spark UI while running → History Server after `spark.stop()`; dynamic allocation adds and removes executors with load.

[⬆ Back to contents](#contents)

---

## 4. Resource Allocation & spark-submit

> **Course:** Week 9 · **Book:** Ch 16 "Developing Spark Applications", Ch 17 "Deploying Spark"

**In one line:** an application gets executors either as a **fixed set** (static) or **on demand** (dynamic), and in production it's launched with **`spark-submit`**, which carries the resource request and settings.

### 4.1 Static vs dynamic resource allocation ⭐

There are two ways for an application to get its executors.

| | **Static allocation** | **Dynamic allocation** |
|---|---|---|
| How | You fix the resources up front: number of executors, cores per executor, memory per executor | Spark grows and shrinks the number of executors **while the application runs** |
| Executors | Held for the **whole application**, busy or idle | Between a **min** and a **max**, following the workload |
| Good for | Predictable production jobs with tight deadlines | Shared clusters, notebooks, jobs with uneven stages |
| Downside | Idle executors waste cluster capacity | Ramp-up delay; executors with cached data can't be released |

**Requesting static resources** (dynamic allocation switched off), in code as in the class notebook:

```python
spark = SparkSession.builder \
    .config("spark.dynamicAllocation.enabled", "false") \
    .config("spark.executor.instances", "2") \
    .config("spark.executor.cores", "2") \
    .config("spark.executor.memory", "2g") \
    .master("yarn").getOrCreate()

spark.sparkContext.defaultParallelism   # 4 = 2 executors × 2 cores
```

or with `spark-submit` flags (`--num-executors 2 --executor-cores 2 --executor-memory 2G --conf spark.dynamicAllocation.enabled=false`).

![Dynamic allocation timeline](assets/diagrams/62_dynamic_allocation.png)
<sub>✏️ [edit](assets/diagrams/62_dynamic_allocation.excalidraw)</sub>

**How dynamic allocation decides** (defaults checked on Spark 3.5):

- **Scale up:** when tasks have been waiting for **1 s** (`schedulerBacklogTimeout`), Spark requests 1 more executor; if they are still waiting a second later (`sustainedSchedulerBacklogTimeout`), it requests 2, then 4, then 8, never above `maxExecutors`.
- **Scale down:** an executor idle for **60 s** (`executorIdleTimeout`) is returned to YARN, never below `minExecutors`.

| Property | Default | Meaning |
|---|---|---|
| `spark.dynamicAllocation.enabled` | `false` (the lab cluster turns it on) | Switch |
| `spark.dynamicAllocation.minExecutors` | `0` | Floor (lab: 2) |
| `spark.dynamicAllocation.maxExecutors` | unlimited | Ceiling (lab: 10). **Always set it on a shared cluster** |
| `spark.dynamicAllocation.initialExecutors` | = `minExecutors` | Count at startup; `--num-executors`, if given, becomes the starting count |
| `spark.dynamicAllocation.executorIdleTimeout` | `60s` | Idle time before release |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout` | infinite | Executors holding **cached data** are never released by default |
| `spark.dynamicAllocation.shuffleTracking.enabled` | `true` | Keeps executors whose shuffle files are still needed |

**The catch: shuffle files.** Executors write shuffle output to their local disk and the next stage reads it from there. Before Spark can remove an executor, those files must stay available. Spark does this with either the **external shuffle service** (`spark.shuffle.service.enabled=true`, a NodeManager add-on on YARN that serves the files after the executor is gone) or **shuffle tracking** (Spark 3.0+, on by default: executors holding needed shuffle files simply aren't released).

> ⚠️ **Correction (course summary):** it says static allocation leaves resources idle, and "to overcome this limitation, spark-submit can be used". `spark-submit` is only a **launcher**: it can start an application with static *or* dynamic allocation. What removes idle resources is **dynamic allocation**. `spark-submit` is simply the production way to pass either kind of resource request.

> 💡 Dynamic allocation changes **how many** executors you have; their **size** still comes from `--executor-cores` and `--executor-memory`, so [executor sizing](07_Performance_Tuning.md#2-executor-sizing-thin-fat--balanced) still applies. Databricks **autoscaling** is a different, cluster-level feature that adds and removes worker **machines**.

> 🎤 **Interview explanation:** With static allocation I fix the number, cores and memory of executors and the application holds them until it ends, even when idle. Dynamic allocation scales executors at runtime: when tasks wait about a second it requests 1, then 2, 4, 8 more up to `maxExecutors`, and releases executors idle for 60 seconds down to `minExecutors`. Because executors hold shuffle files, it needs the external shuffle service or Spark 3's shuffle tracking. I use dynamic allocation on shared clusters and always cap `maxExecutors`; for strict-deadline jobs static allocation avoids the ramp-up.

### 4.2 `spark-submit`: launching applications on a cluster ⭐

**Definition:** `spark-submit` is the command-line tool that **packages your program with its settings and launches it on a cluster**: it starts the driver and the cluster manager provides the executors.

**Why it's needed:** notebooks are for developing logic, interactively and in client mode. Once the code works, it's saved as a `.py` file and run on a schedule (e.g. by Airflow) with nobody watching. `spark-submit` does what the notebook did for you:

1. **Picks the cluster** (`--master yarn`, `k8s://…`, `local[*]`). The same code runs anywhere.
2. **Picks where the driver runs** (`--deploy-mode client` or `cluster`, see [§1.3](#13-deploy-modes-where-does-the-driver-live-)).
3. **Requests resources** before anything starts.
4. **Ships dependencies** (`--py-files`, `--jars`, `--packages`, `--files`).
5. **Sets up the environment** (Hadoop/YARN config, classpath) and starts the driver JVM, plus the Python process for PySpark.

![spark-submit flow](assets/diagrams/63_spark_submit_flow.png)
<sub>✏️ [edit](assets/diagrams/63_spark_submit_flow.excalidraw)</sub>

**The class's commands** (`prog1.py` reads `orders_1gb.csv`, prints the partition count and runs a `group by`):

```bash
# Client mode: results print in your terminal
spark3-submit \
  --master yarn \
  --num-executors 3 \
  --executor-cores 4 \
  --executor-memory 2G \
  --conf spark.dynamicAllocation.enabled=false \
  prog1.py

# Cluster mode: the driver runs on a worker node, so output goes to the YARN logs
spark3-submit \
  --deploy-mode cluster \
  --master yarn \
  --num-executors 3 --executor-cores 4 --executor-memory 2G \
  --driver-memory 2G --driver-cores 2 \
  --conf spark.dynamicAllocation.enabled=false \
  --verbose \
  prog1.py
```

| Option | Meaning |
|---|---|
| `--master` | Cluster manager: `yarn`, `k8s://…`, `spark://host:7077`, `local[*]` |
| `--deploy-mode` | `client` (default; driver on the machine you submit from) or `cluster` (driver inside the cluster) |
| `--num-executors`, `--executor-cores`, `--executor-memory` | Static resource request |
| `--driver-memory`, `--driver-cores` | Driver size (default 1 GB). Must be set here, not in code: the driver JVM is already running when your code executes |
| `--conf key=value` | Any Spark property |
| `--py-files` / `--jars` / `--packages` / `--files` | Dependencies to ship to every node |
| `--verbose` | Prints the final configuration, useful to check which values won |

**Where settings come from**, highest priority first (verified in class, and as the book describes):

1. **In the code**: `SparkSession.builder.config(...)` / `SparkConf`
2. **`spark-submit`** flags and `--conf`
3. **`spark-defaults.conf`**, cluster-wide defaults (lab: `/etc/spark3/conf/spark-defaults.conf`)

Because code wins, a common practice is to **keep resource settings out of the code** (no hard-coded `.master()` or memory) and pass them through `spark-submit`, so the same script can run small in dev and large in production.

**Script checklist:** create the session with `getOrCreate()`, read arguments from `sys.argv`, call `spark.stop()` at the end. In cluster mode, `print()` output goes to the YARN container logs: `yarn logs -applicationId <id>`. Finished applications appear in the **History Server**.

> 💡 **Lab specifics (Week 9 FAQ):** on the course cluster, `spark-submit` runs Spark 2 and **`spark3-submit`** runs Spark 3 (or prefix with `SPARK_MAJOR_VERSION=3`); only Spark 3 applications show up in the Spark 3 History Server. The boilerplate also sets `spark.shuffle.useOldFetchProtocol=true`, a compatibility switch for the lab's older shuffle service that fixes "Job aborted due to stage failure" errors there. It isn't something you'd normally set.

> 📘 **Book insight (Ch 16 "Developing Spark Applications"):** the book recommends developing logic interactively, then packaging it as a script or JAR launched with `spark-submit`, and keeping environment-specific settings (master, resources) **outside** the code so the same application can be deployed unchanged. It also lists the same order of precedence: properties set directly on `SparkConf` come first, then `spark-submit` flags, then `spark-defaults.conf`.

> 🎤 **Interview explanation:** `spark-submit` is Spark's launcher. I pass the script or JAR, the cluster manager with `--master`, client or cluster mode with `--deploy-mode`, resources like executors, cores and memory, and dependencies with `--py-files` or `--packages`. It sets up the environment, starts the driver, and the cluster manager provides executors. It's needed because production jobs run on a schedule in cluster mode, and some settings like driver memory must be fixed before the JVM starts. For precedence: code beats `spark-submit`, which beats `spark-defaults.conf`, so I keep resources out of the code.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you request resources for a Spark job and launch it in production?"**
>
> "I package the code as a script and launch it with `spark-submit`, giving the master, the deploy mode (cluster mode in production) and the resources. With static allocation I fix the number of executors, cores and memory, and the application holds them until it ends. With dynamic allocation Spark requests executors when tasks are waiting and releases idle ones between a minimum and maximum, which needs the external shuffle service or shuffle tracking. Settings in code beat `spark-submit` flags, which beat `spark-defaults.conf`, so I keep resources out of the code; driver memory in particular must be given to `spark-submit` because the driver JVM is already running when the code executes."

**Likely follow-ups**

- **Static vs dynamic allocation?**  
  Static holds a fixed set of executors for the whole application; dynamic scales between min and max with the task backlog and needs the external shuffle service or shuffle tracking.
- **Which wins: a config in code or in `spark-submit`?**  
  Code, then `spark-submit`, then `spark-defaults.conf`.
- **Why can't I set driver memory in my PySpark code?**  
  The driver JVM is already running when the code executes, so pass `--driver-memory` to `spark-submit`.

### ✅ Key takeaways
- Static allocation = fixed executors for the whole app; dynamic = scales between min/max (1 s backlog → request; 60 s idle → release).
- `spark-submit` = launcher: master, deploy mode, resources, dependencies. Precedence: code > `spark-submit` > `spark-defaults.conf`.

[⬆ Back to contents](#contents)

---

**Next:** [03 · DataFrames & Spark SQL](03_DataFrames_and_Spark_SQL.md) →
