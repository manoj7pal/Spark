# 03 · DataFrames & Spark SQL

> [📒 Index](README.md) · ← [02 · Spark on a Cluster](02_Spark_on_a_Cluster.md) · [04 · Reading & Writing Data](04_Reading_and_Writing_Data.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

The structured APIs you'll use in almost every real job: why DataFrames and Spark SQL are faster than RDDs, how they compare with Datasets, how SparkSession works, every way to create a DataFrame, and how DataFrames and SQL work together through temp views.

## Contents

- [1. Higher-Level APIs: why structure matters](#1-higher-level-apis-why-structure-matters)
- [2. RDD vs DataFrame vs Dataset](#2-rdd-vs-dataframe-vs-dataset)
- [3. SparkSession & SparkConf](#3-sparksession--sparkconf)
- [4. Creating DataFrames: every method and when to use it](#4-creating-dataframes-every-method-and-when-to-use-it)
- [5. DataFrames ↔ Spark SQL](#5-dataframes--spark-sql)

---

## 1. Higher-Level APIs: why structure matters
> **Course:** Week 5 · **Book:** Ch 4 "Structured API Overview", Ch 10 "Spark SQL"

**In one line:** DataFrames and Spark SQL attach a **schema** to distributed data, and that extra knowledge lets Spark **optimize** your job in ways it can't with raw RDDs.

### 1.1 RDDs have data, tables have data + metadata

An RDD is **raw data spread across partitions**, with no column names and no types. A database table has two parts:

| Part | Example (`orders`) | Where it lives |
|---|---|---|
| **Data** | `1, 2013-07-25, 11599, CLOSED` | Data files on disk |
| **Metadata / schema** | `order_id INT, order_date DATE, customer_id INT, order_status STRING` | A metastore |

A query like `select * from orders` combines the two to give a tabular result. Selecting a column that isn't in the metadata fails immediately with an `AnalysisException`, before any data is read.

> 🎤 **Interview explanation:** An RDD is just distributed data with no schema; Spark doesn't know what's inside each record. A table, or a DataFrame, pairs the **data** with **metadata**: column names and types. That's the key difference, because the schema lets Spark validate queries up front and optimize how it reads and processes the data.

### 1.2 DataFrame vs Spark table

![DataFrame vs Spark table](assets/diagrams/30_df_vs_table.png)
<sub>✏️ [edit](assets/diagrams/30_df_vs_table.excalidraw)</sub>

| | **DataFrame** | **Spark table** (Spark SQL) |
|---|---|---|
| What | RDD + schema | Data files + metadata |
| Data | In executor memory | On disk (HDFS, S3, data lake) |
| Metadata | Temporary in-memory catalog | **Metastore** (e.g. Hive metastore) |
| Lifetime | Only the current **SparkSession** | **Persistent** across sessions |
| Shareable | No, private to your session | Yes, other users and apps can query it |

> 🎤 **Interview explanation:** A **DataFrame** is temporary: its data is in memory and its schema sits in a session-level catalog, so it disappears when the SparkSession ends. A **Spark table** is persistent: data files live in storage like HDFS or S3, and the schema is registered in a metastore, so other sessions and users can query it later. Both carry a schema; the difference is persistence and sharing.

### 1.3 Why the higher-level APIs are faster than RDDs ⭐

Because Spark knows the schema, it can build and optimize a **plan** before running anything:

![Catalyst pipeline](assets/diagrams/31_catalyst_pipeline.png)
<sub>✏️ [edit](assets/diagrams/31_catalyst_pipeline.excalidraw)</sub>

- **Catalyst optimizer:** rewrites the logical plan using techniques such as **predicate push-down** (filter early, even inside the file reader), **column pruning** (read only the needed columns) and smarter join choices.
- **Tungsten engine:** stores rows in a compact **binary format** off the JVM object model and generates efficient code, so less memory and less garbage collection.
- Your high-level code is **compiled down to low-level RDD code** and sent to the executors.

> 📘 **Book insight (Ch 4):** the book walks through this exact pipeline. Your code becomes an **unresolved logical plan**; the **catalog** resolves table and column names into a **resolved logical plan**; Catalyst produces an **optimized logical plan**; Spark generates several **physical plans** and a **cost model** picks the best one, which finally runs as RDD operations. You can see the plans yourself with `df.explain(True)`.

> ⚠️ This is where the "predicate push-down" from my Spark Core notes really lives. It's a **DataFrame/SQL** optimization done by Catalyst; RDD lambdas are never reordered.

> 🎤 **Interview explanation:** With RDDs, Spark runs your functions exactly as written because it can't see inside them. With DataFrames and SQL, Spark knows the schema and the operations, so the **Catalyst optimizer** turns your code into a logical plan, optimizes it with predicate push-down, column pruning and join selection, then picks the cheapest physical plan. The **Tungsten** engine executes it with a compact binary memory format and generated code. Same logic, much less work.

### 🎤 Interview explanation: the whole topic

> **Q: "Why should we use DataFrames or Spark SQL instead of RDDs?"**
>
> "RDDs are raw distributed data with no schema, so Spark can only execute the functions exactly as written. DataFrames and Spark SQL tables carry a schema, which gives Spark context. It validates queries up front, the Catalyst optimizer rewrites the plan with predicate push-down, column pruning and better join strategies, and Tungsten runs it with a compact binary format and generated code. On top of that, the API is far simpler. So DataFrames/SQL are the default, and RDDs are only for special low-level cases."

**Likely follow-ups**

- **What's the difference between a DataFrame and a Spark table?**  
  A DataFrame is session-scoped (in-memory data, temporary catalog). A table is persistent (files in storage, schema in the metastore) and shareable.
- **What is column pruning?**  
  Reading only the columns a query uses, which is especially effective with columnar formats like Parquet and ORC.
- **How do you see what Catalyst did?**  
  `df.explain(True)` prints the parsed, analyzed, optimized and physical plans.

### ✅ Key takeaways
- Schema = context = optimization. That's the whole reason Structured APIs beat RDDs.
- DataFrame = temporary (session) · Spark table = persistent (metastore + storage).
- Catalyst optimizes the plan; Tungsten optimizes execution.

[⬆ Back to contents](#contents)

---

## 2. RDD vs DataFrame vs Dataset
> **Course:** Week 5 · **Book:** Ch 4 "Structured API Overview", Ch 11 "Datasets"

**In one line:** a **DataFrame is a Dataset of generic `Row` objects**; a **Dataset** is strongly typed (Scala/Java only). Both run on Catalyst, while RDDs don't.

### 2.1 Side-by-side comparison ⭐

![RDD vs DataFrame vs Dataset](assets/diagrams/32_rdd_df_ds.png)
<sub>✏️ [edit](assets/diagrams/32_rdd_df_ds.excalidraw)</sub>

| | **RDD** | **DataFrame** | **Dataset** |
|---|---|---|---|
| Abstraction | Distributed collection, **no schema** | Rows in **named columns** (like a table) | Collection of **strongly typed objects** |
| Type safety | None, errors at run time | Schema checked at **run time** (analysis) | Checked at **compile time** |
| Optimization | None (no Catalyst) | Catalyst + Tungsten | Catalyst + Tungsten |
| Ease of use | Low-level, manual tuning | High-level, SQL-like | High-level + typed |
| Languages | Scala, Java, Python | Scala, Java, **Python**, R | **Scala, Java only** |
| Flexibility | Any data, any logic | Structured / semi-structured | Structured, typed |

> 🎤 **Interview explanation:** RDDs are the low-level layer: flexible, but no schema and no optimizer. **DataFrames** organize data into named columns and are optimized by Catalyst and Tungsten, but column types are only checked at run time. **Datasets** add compile-time type safety by mapping rows to typed objects, and they're only available in Scala and Java. In PySpark you work with DataFrames.

### 2.2 DataFrame = `Dataset[Row]`, Dataset = `Dataset[Employee]`

| | Type | Errors found |
|---|---|---|
| **DataFrame** | `Dataset[Row]`, a **generic** row; columns can hold any supported type | At **run time** (e.g. a typo in a column name → `AnalysisException`) |
| **Dataset** | `Dataset[Employee]`, a **specific** class (via a Scala *case class*) | At **compile time**: the code won't even build |

In Scala you convert with a case class: `df.as[Employee]`.

> ⚠️ **Correction:** my notes say Datasets are slower because they use the "Java serializer". Datasets actually use **Encoders**, which also store data in Tungsten's binary format. The real cost appears when you use **typed lambdas** (`ds.map(e => ...)`): Spark has to **deserialize each row into a JVM object** to run your function, and Catalyst can't optimize inside that lambda. Column expressions on DataFrames avoid both costs.

> 🎤 **Interview explanation:** A DataFrame is just a Dataset of generic `Row` objects, so Spark checks column names and types when the query is analyzed at run time. A Dataset is bound to a specific class, like a Scala case class, so mistakes are caught at compile time. The trade-off is performance: typed lambdas on Datasets force Spark to turn binary rows into JVM objects and hide the logic from Catalyst.

### 2.3 How we got here, and why the industry uses DataFrames

| Version | Milestone |
|---|---|
| Spark **1.3** | **DataFrames** introduced: easy, high-level, optimized |
| Spark **1.6** | **Datasets** introduced to add compile-time type safety and more low-level flexibility, while still using Catalyst |
| Spark **2.0** | Merged into **one unified Structured API**: `DataFrame = Dataset[Row]` |

Why DataFrames win in practice: converting DataFrames to typed objects (or to RDDs) costs time and skips Catalyst; DataFrame column operations stay fully optimized; and **Python has no Datasets**.

> 📘 **Book insight (Ch 11):** the book recommends Datasets mainly when you need **type safety** for complex business logic in Scala, or when an operation genuinely can't be expressed with DataFrame column functions. Otherwise, DataFrames give the best performance.

> 🎤 **Interview explanation:** DataFrames came in Spark 1.3, Datasets in 1.6 to add type safety, and Spark 2.0 merged them into one Structured API where a DataFrame is a Dataset of Row. Most teams use DataFrames: they're fully optimized, available in Python, and avoid the object-conversion cost that typed Dataset operations bring.

### 🎤 Interview explanation: the whole topic

> **Q: "Compare RDDs, DataFrames and Datasets."**
>
> "All three are distributed collections, but at different levels. **RDDs** are low-level: no schema, no Catalyst, maximum flexibility. **DataFrames** add named columns and a schema, so Catalyst and Tungsten can optimize them, but types are only checked at run time. **Datasets** are strongly typed, so errors show up at compile time, but they're Scala/Java only, and typed lambdas cost performance. Since Spark 2.0 a DataFrame is simply `Dataset[Row]`. In PySpark, and in most production code, I use DataFrames."

**Likely follow-ups**

- **Can you convert between them?**  
  Yes: `df.rdd` (RDD), `spark.createDataFrame(rdd, schema)` (DataFrame), `df.as[T]` in Scala (Dataset). Converting to an RDD drops Catalyst optimizations.
- **Why doesn't PySpark have Datasets?**  
  Datasets rely on compile-time JVM types; Python is dynamically typed.
- **When would you still use RDDs?**  
  Fine control over partitioning or physical layout, unstructured data, or legacy code.

### ✅ Key takeaways
- DataFrame = `Dataset[Row]` (runtime checks) · Dataset = typed (compile-time checks, Scala/Java).
- Both use Catalyst + Tungsten; RDDs don't.
- Default choice: **DataFrames**.

[⬆ Back to contents](#contents)

---

## 3. SparkSession & SparkConf
> **Course:** Weeks 5–6 · **Book:** Ch 2 (The SparkSession), Ch 15–16 (configuring applications) · See also [Spark on a Cluster §1.2](02_Spark_on_a_Cluster.md#12-entry-point-sparksession-vs-sparkcontext)

**In one line:** `SparkSession` is the single entry point for DataFrames, SQL, Hive and streaming, and `SparkConf` is how you hand it settings.

### 3.1 SparkContext vs SparkSession

| | **SparkContext** | **SparkSession** |
|---|---|---|
| Since | Spark 1.x | Spark **2.0** |
| Purpose | Connection to the cluster, **RDD** API | **Unified** entry point: DataFrames, SQL, Hive, Structured Streaming, *and* RDDs |
| Before 2.0 you also needed | `SQLContext`, `HiveContext` | Nothing extra; it **encapsulates** them all |
| Access the other | — | `spark.sparkContext` |

> 🎤 **Interview explanation:** SparkContext was the original entry point: it represents the connection to the cluster and is used for RDDs. Before Spark 2.0 you also needed separate SQL and Hive contexts. **SparkSession**, introduced in 2.0, wraps all of them into one object, so you create a SparkSession and reach the SparkContext through it only when you need RDDs.

### 3.2 Building a session with SparkConf

```python
from pyspark import SparkConf
from pyspark.sql import SparkSession

conf = SparkConf()
conf.set("spark.app.name", "MyApp")
conf.set("spark.master", "local[*]")

spark = SparkSession.builder \
    .config(conf=conf) \
    .getOrCreate()
```

- `getOrCreate()` returns the **existing** session if there is one, otherwise it creates one. It behaves like a **singleton**: one active session per application by default.

> 📘 **Book insight (Ch 15–16), configuration precedence:** settings applied in code (`SparkConf` / `.config()`) override `spark-submit` flags, which override `spark-defaults.conf`. So for anything cluster-specific (executor counts, memory) prefer `spark-submit` flags; hard-coding them in the script makes the job less portable.

> 🎤 **Interview explanation:** I create a SparkSession with the builder pattern. I can pass settings with `.config()` or a `SparkConf` object and finish with `getOrCreate()`, which reuses an existing session if one is running, so effectively there's one session per application. For resource settings I prefer `spark-submit` flags, because code settings take precedence and hard-coding them reduces portability.

### 3.3 The course boilerplate (YARN + Hive metastore)

```python
from pyspark.sql import SparkSession
import getpass
username = getpass.getuser()

spark = SparkSession.builder \
    .config("spark.ui.port", "0") \
    .config("spark.sql.warehouse.dir", f"/user/{username}/warehouse") \
    .enableHiveSupport() \
    .master("yarn") \
    .getOrCreate()
```

| Setting | Why |
|---|---|
| `spark.ui.port = 0` | Pick any free port for the Spark UI (many users share the lab cluster) |
| `spark.sql.warehouse.dir` | Where **managed tables** store their data files (your own HDFS folder) |
| `enableHiveSupport()` | Use the **Hive metastore**, so tables and databases persist |
| `master("yarn")` | Run executors on the YARN cluster |

> 🎤 **Interview explanation:** On a Hadoop cluster, my session typically sets the master to YARN, enables Hive support so table metadata goes into the Hive metastore and persists, and sets `spark.sql.warehouse.dir` so managed tables write their data under a known HDFS path. Without Hive support, tables live in an in-memory catalog and disappear with the session.

### 3.4 Why SparkSession, when SparkContext already existed?

Two reasons, both from the course:

1. **One entry point:** SparkSession **encapsulates** SparkContext, SQLContext and HiveContext, so one object gives you RDDs, DataFrames, SQL and Hive.
2. **Isolated environments in one application:** before Spark 2.0, creating two SparkContexts in the same application caused problems. With SparkSession you can have **several sessions** in one application, each with isolated settings and views, all sharing **one SparkContext**.

> ⚠️ **Precision on `enableHiveSupport()`:** my notes say that without it "the metastore is stored temporarily in memory for that session". Without Hive support Spark uses an **in-memory catalog** that lives for the whole **application**, shared by all its sessions, not just one session. When the application stops, the table *definitions* are lost, although managed-table data files already written to the warehouse directory stay on disk.

> 🎤 **Interview explanation:** SparkContext was enough for RDDs, but each API used to need its own context. SparkSession unifies SparkContext, SQLContext and HiveContext behind one entry point. It also lets one application have several isolated sessions on top of a single SparkContext, which wasn't possible with multiple SparkContexts.

### 3.5 Multiple SparkSessions in one application ⭐

![Multiple SparkSessions](assets/diagrams/39_multiple_sparksessions.png)
<sub>✏️ [edit](assets/diagrams/39_multiple_sparksessions.excalidraw)</sub>

```python
s1 = SparkSession.builder.appName("a").getOrCreate()
s2 = SparkSession.builder.appName("b").getOrCreate()
s1 is s2                                    # True: getOrCreate returns the SAME session

s3 = s1.newSession()                        # a genuinely NEW session
s3 is s1                                    # False
s3.sparkContext is s1.sparkContext          # True: same SparkContext underneath
```

| Shared by all sessions (shared state) | Separate per session (session state) |
|---|---|
| **SparkContext**: executors, cluster connection | SQL configs (`spark.conf.set(...)`) |
| Metastore / catalog: databases, permanent tables | **Temp views** |
| Cached data | Temporary UDFs |
| **Global temp views** (`global_temp` database) | Current database (`USE db`) |

- There is **one SparkContext per application** (per driver JVM), and every session shares it.
- `spark.stop()` stops the SparkContext, and therefore **all** sessions.
- The isolated environments can share information only through a shared structure: a **global temp view** (same application, [§5.4](#54-sharing-a-view-across-sessions-global-temp-views-)) or a **table** (persistent).

> 🎤 **Interview explanation:** All SparkSessions in an application share one SparkContext, so they share the same executors, the metastore and cached data. `getOrCreate()` returns the existing session, so for a truly separate one you call `newSession()`. Each session gets its own SQL configuration, temp views, temporary UDFs and current database, which isolates settings between users or jobs in one application. Stopping any session's context stops them all.

### 🎤 Interview explanation: the whole topic

> **Q: "What is SparkSession, and how do you configure it?"**
>
> "SparkSession is the unified entry point since Spark 2.0. It wraps SparkContext, SQLContext and HiveContext, so one object gives me DataFrames, SQL, Hive tables, streaming and RDDs through `spark.sparkContext`. I build it with `SparkSession.builder`, add settings with `.config()` or a SparkConf, optionally `enableHiveSupport()` for a persistent metastore, and call `getOrCreate()`, which reuses an existing session. Resource settings usually come from `spark-submit`, because code-level config overrides it."

**Likely follow-ups**

- **Can you have more than one SparkSession?**  
  Yes, with `spark.newSession()`. They share one SparkContext but have separate SQL configs and temp views.
- **What does `enableHiveSupport()` do?**  
  Connects to a Hive metastore for persistent databases and tables, plus Hive SerDes and UDFs.
- **Order of configuration precedence?**  
  Code (`SparkConf`) > `spark-submit` flags > `spark-defaults.conf`.
- **Does `getOrCreate()` create a new session each time?**  
  No. It returns the active session if one exists; use `newSession()` for a separate one.
- **What do sessions share, and what not?**  
  Shared: SparkContext, executors, metastore, cache, global temp views. Separate: SQL conf, temp views, temp UDFs, current database.

### ✅ Key takeaways
- SparkSession = one entry point for everything; SparkContext lives inside it.
- `getOrCreate()` reuses the active session.
- Hive support + warehouse dir = persistent tables.
- One SparkContext per application; many SparkSessions can share it.
- Sessions isolate SQL conf and temp views; share via a global temp view or a table.

[⬆ Back to contents](#contents)

---

## 4. Creating DataFrames: every method and when to use it
> **Course:** Week 6 · **Book:** Ch 5 "Basic Structured Operations" (creating DataFrames), Ch 12 (interoperating between RDDs and DataFrames)

**In one line:** DataFrames come from **files** (`spark.read`), **tables and queries** (`spark.table`, `spark.sql`), **generated numbers** (`spark.range`), **local Python data** (`spark.createDataFrame`) or **existing RDDs** (`createDataFrame` / `rdd.toDF`).

### 4.1 The big picture: which method for which source

![Ways to create a DataFrame](assets/diagrams/41_df_creation_ways.png)
<sub>✏️ [edit](assets/diagrams/41_df_creation_ways.excalidraw)</sub>

| Method | Source | Use it when… |
|---|---|---|
| `spark.read.format(...).load(path)` | Files in HDFS / S3 / ADLS (CSV, JSON, Parquet, ORC, JDBC) | **Production ingestion**: almost every real pipeline starts here |
| `spark.table("db.tbl")` | Existing table or view in the catalog | You want a whole table as a DataFrame to continue with the DataFrame API |
| `spark.sql("select …")` | SQL over tables / views | The logic reads best as SQL (filters, joins, aggregations); the result is a DataFrame |
| `spark.range(n)` | Generated sequence of numbers | Test data, quick experiments, generating IDs or a date spine |
| `spark.createDataFrame(list, schema)` | A local Python list (or pandas DataFrame) on the driver | Small lookup tables, unit tests, sample data |
| `spark.createDataFrame(rdd, schema)` / `rdd.toDF(schema)` | An existing RDD | You parsed messy data with RDD code and now want DataFrame optimizations |

> ⚠️ **Correction:** my notes list `spark.read()` as returning a DataFrame. `spark.read` is a **property** that returns a **DataFrameReader**, a builder, so `spark.read(0, 8, 2)` fails (a common FAQ error). You get the DataFrame only after `.load(...)`, `.csv(...)`, `.parquet(...)` and so on.

> 🎤 **Interview explanation:** I pick the method by source. Files in storage go through `spark.read`, which is how almost every production pipeline starts. Existing tables come in with `spark.table`, or `spark.sql` when the logic is clearer in SQL, since its result is also a DataFrame. For tests and small reference data I use `spark.range` or `spark.createDataFrame` on a Python list, and when I've had to parse raw data with RDD code I convert the RDD with `createDataFrame` or `toDF`.

### 4.2 From files, tables and SQL queries

```python
df1 = spark.read.format("csv").option("header", "true").load("/public/trendytech/orders_wh/*")  # files
df2 = spark.table("itv006277_retail.orders_ext")                                          # whole table
df3 = spark.sql("select * from orders_ext where order_status = 'CLOSED'")                 # SQL result
```

- All three return a **DataFrame**, and all three are **lazy**: nothing is read until an action runs. Schema discovery can still trigger small jobs, see [Reading & Writing §1.5](04_Reading_and_Writing_Data.md#15-why-avoid-inferschema-and-why-reading-starts-jobs-).
- `spark.table(name)` and `spark.read.table(name)` are the same thing.

> 🎤 **Interview explanation:** `spark.read` builds a DataFrame from files, `spark.table` wraps an existing catalog table or view, and `spark.sql` runs a query and returns its result as a DataFrame. All three are lazy, so they only define a plan, and I can mix them freely: a DataFrame from SQL can continue with DataFrame methods and vice versa.

### 4.3 `spark.range`: generated numbers

```python
spark.range(5).show()          # 0,1,2,3,4          → one column named "id" (long)
spark.range(0, 8).show()       # 0..7               (end is exclusive)
spark.range(0, 8, 2).show()    # 0,2,4,6            (start, end, step)
spark.range(0, 1000000, 1, numPartitions=8)        # choose the number of partitions
```

Typical uses: dummy data for testing transformations, generating surrogate keys, or building a **date spine** (`range` + `date_add`) to fill gaps in time series.

> 🎤 **Interview explanation:** `spark.range` generates a distributed DataFrame with a single `id` column of longs: `range(n)` gives 0 to n−1, and I can pass start, end (exclusive), step and partitions. I use it for quick tests, generating keys, or building date spines without reading any data.

### 4.4 From a local Python list: column names and schema

```python
orders_list = [(1, '2013-07-25 00:00:00.0', 11599, 'CLOSED'),
               (2, '2013-07-25 00:00:00.0', 256,   'PENDING_PAYMENT'),
               (3, '2013-07-25 00:00:00.0', 12111, 'COMPLETE')]

# a) no schema → columns _1, _2, _3, _4 with INFERRED types (int → long, str → string)
spark.createDataFrame(orders_list)

# b) two-step: create, then name all columns with toDF (types still inferred)
spark.createDataFrame(orders_list).toDF("order_id", "order_date", "customer_id", "order_status")

# c) one-step, names only (types inferred)
spark.createDataFrame(orders_list, ["order_id", "order_date", "cust_id", "order_status"])

# d) one-step, names AND types enforced (DDL string or StructType)
spark.createDataFrame(orders_list, "order_id long, order_date string, cust_id int, order_status string")
```

| Option | Column names | Data types |
|---|---|---|
| No schema | `_1, _2, …` | Inferred |
| `.toDF(names…)` (two-step) | Yours | Inferred |
| List of names (one-step) | Yours | Inferred |
| DDL string / StructType (one-step) | Yours | **Enforced** ✅ |

- `toDF()` must receive **all** column names, in order. It's also a quick way to rename every column of any DataFrame (e.g. `_c0, _c1…` from a headerless CSV).
- With an enforced schema, a Python value of the wrong type (e.g. a string for a `long` column) raises a **`TypeError` immediately**. Read modes such as PERMISSIVE don't apply here; they only apply when reading files ([Reading & Writing §1.9](04_Reading_and_Writing_Data.md#19-read-modes-permissive-dropmalformed-failfast-)).
- You can also pass a **pandas DataFrame** to `spark.createDataFrame(pdf)`.

> 📘 **Book insight (Ch 5):** the book creates DataFrames manually from `Row` objects plus an explicit `StructType`, and stresses that the schema must match the data's types. Building small DataFrames by hand is mainly useful for **testing** transformations before running them on real data.

> 🎤 **Interview explanation:** `spark.createDataFrame` turns a local Python list into a distributed DataFrame. Without a schema the columns are `_1`, `_2` and so on, with inferred types. I can rename them in a second step with `toDF`, or pass a schema in one step: a list of names keeps inferred types, while a DDL string or StructType enforces the types too. With an enforced schema, a mismatched value fails immediately with a TypeError, because read modes only apply to file sources.

### 4.5 From an RDD: two approaches

```python
orders_rdd = spark.sparkContext.textFile("/public/trendytech/retail_db/orders/part-00000")

# RDD lines are plain strings → split and cast first
new_orders_rdd = orders_rdd.map(lambda x: (int(x.split(",")[0]), x.split(",")[1],
                                           int(x.split(",")[2]), x.split(",")[3]))

schema = "order_id long, order_date string, cust_id int, status string"

df_a = spark.createDataFrame(new_orders_rdd, schema)                    # approach 1
df_b = spark.createDataFrame(new_orders_rdd).toDF("order_id", "order_date", "customer_id", "order_status")
df_c = new_orders_rdd.toDF(schema)                                      # approach 2

back_to_rdd = df_a.rdd                                                  # DataFrame → RDD of Row objects
```

- A DataFrame is "an RDD with a structure (schema) attached", so converting is about **adding the schema**.
- `rdd.toDF()` only works **after a SparkSession exists**, which attaches the method to RDDs.

> 📘 **Book insight (Ch 12):** moving between RDDs and DataFrames is easy, but in **Python** each conversion means serializing data between the JVM and Python workers, and anything done at the RDD level skips Catalyst. Convert once: parse with RDDs only if you must, then stay in DataFrames.

> 🎤 **Interview explanation:** A DataFrame is essentially an RDD plus a schema, so converting an RDD means attaching one. If the RDD holds raw strings I first map them into tuples with the right types, then use `spark.createDataFrame(rdd, schema)`, or `createDataFrame(rdd).toDF(names)`, or `rdd.toDF(schema)`. Going back is `df.rdd`. In PySpark I minimize these conversions because each one costs serialization and loses Catalyst optimization.

### 🎤 Interview explanation: the whole topic

> **Q: "What are the different ways to create a DataFrame in Spark?"**
>
> "It depends on the source. From files I use the DataFrameReader, `spark.read.format().option().load()`, which is the production path. From the catalog I use `spark.table`, or `spark.sql`, whose result is a DataFrame too. For generated or test data there's `spark.range`, which gives one `id` column, and `spark.createDataFrame` on a Python list or pandas DataFrame. From an RDD I use `spark.createDataFrame(rdd, schema)` or `rdd.toDF(schema)`. In every case I prefer to pass an explicit schema, a DDL string or StructType, so names and types are enforced instead of inferred."

**Likely follow-ups**

- **What does `spark.read` return?**  
  A `DataFrameReader`, not a DataFrame. The DataFrame comes from `.load()` or a shortcut like `.csv()`.
- **Difference between `createDataFrame(list).toDF(...)` and `createDataFrame(list, schema)`?**  
  `toDF` only renames (types inferred, two steps). A DDL or StructType schema names *and* enforces types in one step.
- **How do you convert a DataFrame back to an RDD?**  
  `df.rdd`, which gives an RDD of `Row` objects.

### ✅ Key takeaways
- Files → `spark.read` · catalog → `spark.table` / `spark.sql` · tests → `spark.range` / `createDataFrame` · RDD → `createDataFrame` / `toDF`.
- `spark.read` is a reader (builder), not a DataFrame.
- Pass a DDL / StructType schema to enforce types; `toDF` only renames.

[⬆ Back to contents](#contents)

---

## 5. DataFrames ↔ Spark SQL
> **Course:** Weeks 5–6 · **Book:** Ch 10 "Spark SQL"

**In one line:** you can switch freely between the DataFrame API and SQL. A **temp view** turns a DataFrame into something SQL can query, and `spark.sql()` returns a DataFrame.

### 5.1 DataFrame → view: the temp-view family

![DataFrame and SQL interop](assets/diagrams/34_df_sql_interop.png)
<sub>✏️ [edit](assets/diagrams/34_df_sql_interop.excalidraw)</sub>

```python
orders_df.createOrReplaceTempView("orders")
spark.sql("select * from orders where order_status = 'CLOSED'").show()
```

| Method | Scope | If the name already exists |
|---|---|---|
| `createTempView` | Current SparkSession | ❌ Error |
| `createOrReplaceTempView` | Current SparkSession | ✅ Replaces it |
| `createGlobalTempView` | All SparkSessions in the **same application**, via the `global_temp` database | ❌ Error |
| `createOrReplaceGlobalTempView` | Same as above | ✅ Replaces it |

> ⚠️ **Correction:** the course summary says a global temp view is visible "across other applications". It's actually shared across **SparkSessions within the same Spark application**, and you query it as `global_temp.<name>`. It still disappears when the application stops. To share data across applications, create a **table**.

> 🎤 **Interview explanation:** To query a DataFrame with SQL, I register it as a **temporary view** with `createOrReplaceTempView`; it's visible only in my SparkSession and nothing is copied. A **global temp view** is visible to all sessions in the same application under the `global_temp` database. Neither is persistent; for that you need a real table.

### 5.2 Table / view → DataFrame

```python
ordersdf = spark.read.table("orders")      # or spark.table("orders")
result_df = spark.sql("select order_status, count(*) from orders group by order_status")   # also a DataFrame
```

Converting a table to a DataFrame **doesn't move or delete** the table. A permanent table stays in the metastore; a temp view stays until the session ends.

> 🎤 **Interview explanation:** Going the other way is just as easy: `spark.read.table` or `spark.table` gives me a DataFrame over a table or view, and every `spark.sql()` query already returns a DataFrame. The underlying table isn't affected, so I can mix SQL and DataFrame code in the same pipeline.

### 5.3 Same question, two syntaxes ⭐

Both styles go through the **same Catalyst optimizer and engine**, so performance is the same. From the course use case:

| Question | DataFrame API | Spark SQL |
|---|---|---|
| Top 15 customers by orders | `orders_df.groupBy("customer_id").count().sort("count", ascending=False).limit(15)` | `select customer_id, count(order_id) as count from orders group by customer_id order by count desc limit 15` |
| Orders per status | `orders_df.groupBy("order_status").count()` | `select order_status, count(order_id) as count from orders group by order_status` |
| Active customers (≥ 1 order) | `orders_df.select("customer_id").distinct().count()` → a Python int (12,405) | `select count(distinct customer_id) as active_customers from orders` → a DataFrame |
| Customers with most CLOSED orders | `orders_df.filter("order_status = 'CLOSED'").groupBy("customer_id").count().sort("count", ascending=False)` | `select customer_id, count(order_id) as count from orders where order_status = 'CLOSED' group by customer_id order by count desc` |

Rename the default `count` column with `.agg(count("*").alias("total_orders"))`.

> 💡 **Logical order of a SQL query:** `FROM → WHERE → GROUP BY → HAVING → SELECT → ORDER BY → LIMIT`. Catalyst may physically reorder steps (e.g. push filters down), and **Adaptive Query Execution (AQE)** can change the plan at run time, for example switching join strategies once it sees real data sizes.

> 🎤 **Interview explanation:** The DataFrame API and Spark SQL compile to the **same optimized plan**, so I choose by readability. SQL suits standard aggregations and analysts. The DataFrame API suits dynamic logic: loops, conditional transformations, reusable functions, and catching errors in code. A good example is counting active customers: `select("customer_id").distinct().count()` returns a number to the driver, while the SQL version returns a one-row DataFrame.

### 5.4 Sharing a view across sessions: global temp views ⭐

![Temp view vs global temp view](assets/diagrams/40_global_temp_view.png)
<sub>✏️ [edit](assets/diagrams/40_global_temp_view.excalidraw)</sub>

```python
# Session 1
orders_df.createOrReplaceTempView("orders_tv")          # session-scoped
orders_df.createOrReplaceGlobalTempView("orders_gv")    # application-scoped, in 'global_temp'

spark.sql("select count(*) from orders_tv").show()               # ✅
spark.sql("select count(*) from global_temp.orders_gv").show()   # ✅ prefix required

# Session 2 (same application)
spark2 = spark.newSession()
spark2.sql("select * from orders_tv")                   # ❌ not found: temp views are private
spark2.sql("select * from orders_gv")                   # ❌ not found: missing global_temp. prefix
spark2.sql("select * from global_temp.orders_gv").show()  # ✅
spark2.table("global_temp.orders_gv").show()              # ✅ DataFrame API

# Housekeeping
spark.sql("show tables in global_temp").show()
spark.catalog.dropTempView("orders_tv")
spark.catalog.dropGlobalTempView("orders_gv")           # affects all sessions
```

- Global temp views live in a system database called **`global_temp`**, so you **always** need the prefix, even in the session that created them.
- **No data is copied**: a view only stores the DataFrame's query plan.
- Both kinds disappear when the **application** stops.

> 🎤 **Interview explanation:** A temp view is private to the SparkSession that created it. To share a view across sessions of the same application, I use `createOrReplaceGlobalTempView`. Spark registers it in the system database `global_temp`, so every session queries it as `global_temp.view_name`. It's just a named query plan with no data copied, and it disappears when the application stops.

### 5.5 Global temp view vs managed table: why both exist

A managed table is a **heavyweight, permanent** object. Often you only need to share something **lightweight and temporary** within one running application, and a global temp view does that at almost no cost.

| | Global temp view | Managed table |
|---|---|---|
| Writes data to disk? | ❌ Only stores a query plan | ✅ Full write to the warehouse |
| Needs a metastore? | ❌ | ✅ |
| Visible to | Sessions in **this application** | Every user, job and tool with access |
| Cleanup | **Automatic** when the application stops | Manual `DROP TABLE` |
| Freshness | Re-runs the plan, so always current | Snapshot as of the write |

**How they differ in distributed processing:**

| | Global temp view | Managed table |
|---|---|---|
| Work per query | Re-executes the **full lineage** from the source, including shuffles, unless cached | Scans **precomputed files**; heavy work and shuffles happened once at write time |
| Partitions | Inherited from source + plan | From the table's files (~128 MB splits) |
| Optimization | Catalyst optimizes **end to end** (filters pushed into the source) | Partition pruning, bucketing (shuffle-free joins), table statistics for the cost-based optimizer |
| Fault tolerance | Recompute from lineage | Re-read replicated files in HDFS/S3 |

**Use a global temp view** for intermediate results shared across sessions of one application, for example notebooks attached to the same **Databricks cluster** (separate SparkSessions, one application) or JDBC connections to a **Spark Thrift Server**. Cache it if it's expensive and queried often:

```python
cleaned_df = raw_df.filter("order_status != 'CANCELED'").cache()
cleaned_df.createOrReplaceGlobalTempView("orders_clean")
```

**Use a managed (or external) table** when the data must survive the application, be shared with other applications or tools, or is expensive to compute and reused across runs.

> 🎤 **Interview explanation:** Both share data, but at different weights. A managed table writes data and metadata permanently, needs a metastore and manual cleanup, and is visible to everyone. A global temp view is a free, application-scoped name for a query plan that cleans itself up. In processing terms, the view re-executes its whole lineage on every query unless cached, while a table serves precomputed files and supports partitioning, bucketing and statistics. So I materialize a table for expensive results reused across runs, and use a cached global temp view for intermediate results shared within one application.

### 🎤 Interview explanation: the whole topic

> **Q: "When would you use Spark SQL vs the DataFrame API?"**
>
> "They're interchangeable and equally fast, because both go through Catalyst into the same execution engine. I register a DataFrame as a temp view to query it with SQL, and any `spark.sql` result is itself a DataFrame. I use SQL for straightforward querying and when working with SQL-first teammates. I use the DataFrame API when the logic is programmatic: building transformations dynamically, reusing functions, unit testing, or integrating with Python code. Temp views are session-scoped and global temp views are application-scoped; only tables persist."

**Likely follow-ups**

- **Is a temp view stored on disk?**  
  No. It's just a name for the DataFrame's plan in the session catalog.
- **Why do we need DataFrames if SQL works?**  
  Programmatic control (loops, functions, conditional logic, testing) and better IDE and type support.
- **What is AQE?**  
  Adaptive Query Execution re-optimizes the plan during execution using runtime statistics (on by default since Spark 3.2).
- **Why do we need global temp views if we have tables?**  
  To share lightweight, temporary results across sessions of one application without writing data, needing a metastore, or cleaning up.
- **Is a global temp view visible to another `spark-submit` job?**  
  No. It's application-scoped. Use a table for that.
- **Does querying a global temp view recompute data?**  
  Yes, the full lineage runs again on each query, unless the underlying DataFrame is cached.

### ✅ Key takeaways
- `createOrReplaceTempView` ⇄ `spark.read.table` / `spark.sql`.
- Temp view = session scope · global temp view = application scope (`global_temp.`) · table = persistent.
- SQL and DataFrame API → same plan, same speed.
- Global temp views: `global_temp.<name>`, shared across sessions of one application, no data copied.
- View = re-runs lineage (cache it if expensive) · table = precomputed, partitionable, persistent.

[⬆ Back to contents](#contents)

---

**Next:** [04 · Reading & Writing Data](04_Reading_and_Writing_Data.md) →
