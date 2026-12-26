# 02 · Spark SQL & DataFrames: the Structured APIs

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

The higher-level APIs you'll use in almost every real Spark job: what DataFrames, Spark SQL and Datasets are, why they're faster than RDDs, how SparkSessions work, every way to create a DataFrame, how to read data with the right schema (nested data, dates, read modes), everyday column transformations, how temp views, global temp views, managed tables and external tables work, the Spark catalog, caching DataFrames and tables, aggregations, window functions, a log-analysis case study with pivot tables, and how to write data well: save modes, partitioning and bucketing.

## Contents

- [1. Higher-Level APIs: why structure matters](#1-higher-level-apis-why-structure-matters)
- [2. RDD vs DataFrame vs Dataset](#2-rdd-vs-dataframe-vs-dataset)
- [3. SparkSession & SparkConf](#3-sparksession--sparkconf)
- [4. Creating DataFrames: every method and when to use it](#4-creating-dataframes-every-method-and-when-to-use-it)
- [5. Reading Data & Defining Schemas](#5-reading-data--defining-schemas)
- [6. Working with DataFrames](#6-working-with-dataframes)
- [7. DataFrames ↔ Spark SQL](#7-dataframes--spark-sql)
- [8. Spark Tables: databases, managed & external tables](#8-spark-tables-databases-managed--external-tables)
- [9. The Spark Catalog: metadata about your tables](#9-the-spark-catalog-metadata-about-your-tables)
- [10. Caching DataFrames & Spark Tables](#10-caching-dataframes--spark-tables)
- [11. Aggregations: simple & grouping](#11-aggregations-simple--grouping)
- [12. Window functions](#12-window-functions)
- [13. Case study: analysing server logs & pivot tables](#13-case-study-analysing-server-logs--pivot-tables)
- [14. Writing data: DataFrameWriter, partitioning & bucketing](#14-writing-data-dataframewriter-partitioning--bucketing)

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
> **Course:** Weeks 5–6 · **Book:** Ch 2 (The SparkSession), Ch 15–16 (configuring applications) · See also [Spark Core §3.2](01_Spark_Core.md#32-entry-point-sparksession-vs-sparkcontext)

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
- The isolated environments can share information only through a shared structure: a **global temp view** (same application, [§7.4](#74-sharing-a-view-across-sessions-global-temp-views-)) or a **table** (persistent).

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

- All three return a **DataFrame**, and all three are **lazy**: nothing is read until an action runs. Schema discovery can still trigger small jobs, see [§5.5](#55-why-avoid-inferschema-and-why-reading-starts-jobs-).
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
- With an enforced schema, a Python value of the wrong type (e.g. a string for a `long` column) raises a **`TypeError` immediately**. Read modes such as PERMISSIVE don't apply here; they only apply when reading files ([§5.9](#59-read-modes-permissive-dropmalformed-failfast-)).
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

## 5. Reading Data & Defining Schemas
> **Course:** Weeks 5–6 · **Book:** Ch 9 "Data Sources", Ch 5 (schemas), Ch 6 (dates, complex types)

**In one line:** read with `spark.read` (the standard `format().option().load()` form or a shortcut), and give Spark the schema yourself instead of letting it guess.

### 5.1 The DataFrameReader: standard form vs shortcuts

```python
# Standard (works for every source)
orders_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("/public/trendytech/orders_wh/*")

# Shortcut methods
spark.read.csv("/path", header=True, inferSchema=True)
spark.read.json("/path/orders.json")
spark.read.parquet("/path/ordersparquet")
spark.read.orc("/path")
spark.read.table("orders")        # an existing table or view
# also: spark.read.jdbc(...) for databases
```

| Method | Shows |
|---|---|
| `df.show(n, truncate=False)` | First *n* rows (default 20); `truncate=False` shows full values |
| `df.printSchema()` | Column names, types, nullability |

> 📘 **Book insight (Ch 9), read modes:** for malformed records you can choose `mode`: **`permissive`** (default; bad fields become `null`, the raw line can go to a `_corrupt_record` column), **`dropMalformed`** (skip bad rows) or **`failFast`** (stop at the first bad row). `failFast` is a good choice in production pipelines where bad data must not slip through silently. Full details with examples in [§5.9](#59-read-modes-permissive-dropmalformed-failfast-).

> 🎤 **Interview explanation:** Spark reads data through the **DataFrameReader**, `spark.read`. The general form is `format(...)`, `option(...)` and `load(path)`, which works for any source. There are shortcuts like `spark.read.csv`, `.json`, `.parquet`, `.orc`, `.jdbc` and `.table`. I also set a read **mode**: permissive by default, or `failFast` when bad records should stop the job.

### 5.2 File formats at a glance

| Format | Layout | Schema | Notes |
|---|---|---|---|
| **CSV** | Row-based text | None (header gives names only) | Universal but slow; needs an explicit schema |
| **JSON** | Row-based text | Self-describing (keys), types inferred | Good for semi-structured / nested data |
| **Parquet** | **Columnar**, binary, compressed | **Embedded** in the file | Spark's **default** format; best for analytics |
| **ORC** | **Columnar**, binary, compressed | Embedded | Popular in the Hive ecosystem |

> 💡 Columnar formats store each column together, so a query that needs 3 of 50 columns reads only those 3 (column pruning), and similar values compress very well. That's why Parquet works so well with Spark.

> 🎤 **Interview explanation:** CSV and JSON are row-based text formats: easy to produce, but slow to scan, and CSV carries no types. **Parquet** and ORC are **columnar**, compressed binary formats with the **schema embedded**, so Spark reads only the columns it needs and skips schema inference. Parquet is Spark's default and my choice for analytical storage.

### 5.3 Three ways to get a schema ⭐

![Schema options](assets/diagrams/33_schema_options.png)
<sub>✏️ [edit](assets/diagrams/33_schema_options.excalidraw)</sub>

| Option | How | When |
|---|---|---|
| **Infer** | `inferSchema=true`: Spark samples the data | Quick exploration only |
| **Implicit** | The file carries its own schema (Parquet, ORC, Avro) | Whenever you can choose the format |
| **Explicit** | You define it: `StructType` or a **DDL string** | CSV/JSON in production |

> 🎤 **Interview explanation:** A DataFrame can get its schema three ways. **Inferred**, where Spark scans a sample of the data and guesses the types. **Implicit**, where self-describing formats like Parquet, ORC or Avro store the schema in the file. Or **explicit**, where I define it myself with a StructType or a DDL string. In production I use implicit or explicit schemas and avoid inference.

### 5.4 Explicit schema: StructType and DDL strings

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

# a) Programmatic: StructType = a list of StructFields
orders_schema = StructType([
    StructField("order_id",     IntegerType()),
    StructField("order_date",   TimestampType()),
    StructField("customer_id",  IntegerType()),
    StructField("order_status", StringType())
])

# b) DDL string: shorter, same result
orders_ddl = "order_id INT, order_date TIMESTAMP, customer_id INT, order_status STRING"

df = spark.read.schema(orders_schema).csv("/public/trendytech/orders_wh/*", header=True)
df = spark.read.schema(orders_ddl).csv("/public/trendytech/orders_wh/*", header=True)
```

Types come from `pyspark.sql.types`: `IntegerType`, `LongType`, `DoubleType`, `StringType`, `TimestampType`, `DateType`, plus `StructType` / `ArrayType` / `MapType` for nested data.

> 🎤 **Interview explanation:** For an explicit schema I either build a `StructType` from a list of `StructField`s, each with a name, a type from `pyspark.sql.types` and nullability, or I write a **DDL string** like `"order_id INT, order_status STRING"`. Then I pass it with `spark.read.schema(...)`. The StructType form is better for nested or programmatically built schemas; the DDL string is shorter for flat ones.

### 5.5 Why avoid `inferSchema` (and why reading starts jobs) ⭐

**Problems with `inferSchema`:**
1. **Extra cost:** Spark must **scan the data** (or a sample) just to guess types, which is expensive on large files.
2. **Wrong guesses:** e.g. dates read as strings, or IDs as integers that later overflow.
3. **Schema drift:** a new file can infer differently, which makes pipelines unpredictable.

> ⚠️ **Precision:** my notes say "`spark.read` is an action, and `inferSchema` is also an action, so 2 jobs". Strictly speaking, reading is **lazy** (it returns a DataFrame and isn't an action). But to **build the schema**, Spark launches small **jobs** at read time: one to read the header line, and another to scan the data when `inferSchema=true`. That's why you see jobs in the Spark UI before calling any action. An explicit schema removes them.

> 🎤 **Interview explanation:** `inferSchema` makes Spark scan the data just to guess column types. That's an extra job that's costly on big files, the guesses can be wrong, and they can change from file to file. Reading is lazy in principle, but schema discovery triggers jobs right at read time. With an explicit schema or Parquet those jobs disappear and the types are guaranteed.

### 5.6 `samplingRatio`: inferring from a sample

```python
df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("samplingRatio", 0.01) \
    .load("/public/yelp-dataset/yelp_user.csv")
```

- Spark infers types from a **fraction** of the rows (here 1%) instead of scanning everything. That's faster on large files.
- **Risk:** the sample may miss rows that would change a type (e.g. one decimal value in a column that looks like integers), so the schema can still be wrong, and those values later become `null`.

| Approach | Speed | Reliability |
|---|---|---|
| Schema inference (full scan) | 👎 Slow | Medium |
| Sampling ratio | 👍 Faster | 👎 Can be wrong |
| **Schema enforcement** | ✅ No scan | ✅ Exact |

> 🎤 **Interview explanation:** `samplingRatio` tells Spark to infer the schema from a fraction of the rows, so inference is cheaper on big files, but a sample can miss values that change a column's type, giving a wrong schema and nulls later. It's a compromise for exploration; in production I still enforce the schema.

### 5.7 Nested schemas: struct columns

![Nested schema](assets/diagrams/43_nested_schema.png)
<sub>✏️ [edit](assets/diagrams/43_nested_schema.excalidraw)</sub>

Input (JSON lines):

```json
{"customer_id":1,"fullname":{"firstname":"sumit","lastname":"mittal"},"city":"bangalore"}
```

```python
# Approach 1: DDL string with struct<...>
ddl_schema = "customer_id long, fullname struct<firstname:string, lastname:string>, city string"

# Approach 2: nested StructType (a StructType inside a StructField)
from pyspark.sql.types import StructType, StructField, LongType, StringType
customer_schema = StructType([
    StructField("customer_id", LongType()),
    StructField("fullname", StructType([
        StructField("firstname", StringType()),
        StructField("lastname",  StringType())])),
    StructField("city", StringType())])

df = spark.read.format("json").schema(ddl_schema).load("/public/trendytech/datasets/customer_nested/*")

# Same schemas work for local data: nested tuples → struct
customer_list = [(1, ("sumit", "mittal"), "bangalore"), (2, ("ram", "kumar"), "hyderabad")]
df2 = spark.createDataFrame(customer_list, customer_schema)

df.select("customer_id", "fullname.firstname", "city").show()   # dot notation
df.select("fullname.*").show()                                    # expand all struct fields
```

`printSchema()` shows the nesting:

```
root
 |-- customer_id: long
 |-- fullname: struct
 |    |-- firstname: string
 |    |-- lastname: string
 |-- city: string
```

> 📘 **Book insight (Ch 6, complex types):** the book describes a **struct** as a DataFrame within a DataFrame. You query its fields with **dot notation** (`fullname.firstname`) or `col("fullname").getField("firstname")`, and `fullname.*` brings all its fields up to top-level columns. Arrays and maps are the other complex types.

> 🎤 **Interview explanation:** For nested data like JSON objects I define a **struct** column, either in DDL as `fullname struct<firstname:string, lastname:string>` or as a StructType nested inside a StructField. The same schema works for reading files and for `createDataFrame` with nested tuples. I read nested fields with dot notation like `fullname.firstname`, or flatten them with `fullname.*`.

### 5.8 Handling dates

Spark's default date format is **`yyyy-MM-dd`** (e.g. `2013-07-25`). A date in another format, e.g. `07-25-2013`, gives a **parse problem**. Two ways to handle it:

```python
# 1) Tell the reader the format up front
orders_schema = "order_id long, order_date date, cust_id long, order_status string"
df = spark.read.format("csv").schema(orders_schema) \
        .option("dateFormat", "MM-dd-yyyy") \
        .load("/public/trendytech/datasets/orders_sample2.csv")

# 2) Load it as a string, convert later with to_date / to_timestamp
orders_schema = "order_id long, order_date string, cust_id long, order_status string"
df = spark.read.format("csv").schema(orders_schema).load("/public/trendytech/datasets/orders_sample2.csv")

from pyspark.sql.functions import to_date
new_df = df.withColumn("order_date", to_date("order_date", "MM-dd-yyyy"))   # replaces the column
```

- **`MM` = month, `mm` = minutes.** With `mm-dd-yyyy`, the value `07-25-2013` is read as *7 minutes* with no month, so you get **wrong dates** (January) rather than an error. That's the course's own correction.
- When a value can't be parsed, Spark returns **`null`** for it. If a whole date column suddenly shows `null`, check the format first.
- `dateFormat` applies to `date` columns; `timestampFormat` applies to `timestamp` columns.
- Spark 3 introduced a stricter date/time parser than Spark 2, so the same pattern can behave differently across versions (`spark.sql.legacy.timeParserPolicy`). Loading as string and converting explicitly avoids surprises.

> ⚠️ **Precision (from the FAQ):** `to_timestamp` returns `null` when the text has an extra part the pattern doesn't cover, e.g. `2013-07-25 00:00:00:0` against `yyyy-MM-dd HH:mm:ss`. The pattern must match the whole string.

> 📘 **Book insight (Ch 6):** the book warns that Spark **doesn't throw an error** when it can't parse a date; it silently returns `null`. So always validate date columns after loading, for example by counting nulls.

> 🎤 **Interview explanation:** Spark expects dates as `yyyy-MM-dd`. For other formats I either set the `dateFormat` option on the reader, or load the column as a string and convert it with `to_date` or `to_timestamp` and an explicit pattern, which is more robust across Spark versions. Two classic traps: `MM` is month while `mm` is minutes, and parse failures come back as silent nulls, so I always check null counts after converting.

### 5.9 Read modes: permissive, dropMalformed, failFast ⭐

![Read modes](assets/diagrams/42_read_modes.png)
<sub>✏️ [edit](assets/diagrams/42_read_modes.excalidraw)</sub>

```python
df = spark.read \
    .format("csv") \
    .schema(orders_schema) \
    .option("mode", "permissive")      # or "dropmalformed" / "failfast"
    .load("/public/trendytech/datasets/orders_sample3.csv")
```

| Mode | On a malformed record | Use when |
|---|---|---|
| **PERMISSIVE** (default) | Keep the row; fields that don't fit the schema become `null` | You'll clean or audit bad values later |
| **DROPMALFORMED** | Drop the whole row, keep processing good rows | Bad rows are expected noise and can be skipped |
| **FAILFAST** | Throw an exception as soon as one is found | Data must be correct; bad input should stop the pipeline |

Points that come up in practice (FAQ):
- Modes apply **only when reading from data sources** (files). `createDataFrame` with a wrong type fails immediately with a Python `TypeError` ([§4.4](#44-from-a-local-python-list-column-names-and-schema)).
- Because reading is lazy, **FAILFAST errors appear at the first action**, not at `spark.read`.
- With **DROPMALFORMED**, `df.count()` can be higher than the rows `show()` displays. Spark doesn't need to parse every column just to count rows (column pruning), so some malformed rows aren't detected during the count.
- To keep the raw bad line in PERMISSIVE mode, add a string column named `_corrupt_record` to the schema (configurable with `columnNameOfCorruptRecord`).

> 🎤 **Interview explanation:** Read modes decide what happens when a record doesn't match the schema. PERMISSIVE, the default, keeps the row and nulls the bad fields, optionally capturing the raw line in a corrupt-record column. DROPMALFORMED silently drops bad rows. FAILFAST throws an exception at the first bad row. I choose by business need: FAILFAST for critical financial data, PERMISSIVE plus a corrupt-record column when bad rows need auditing. Modes apply only to file sources, and failures surface at the first action because reading is lazy.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you read data into a DataFrame, and how do you handle the schema?"**
>
> "I use the DataFrameReader: `spark.read.format(...).option(...).load(path)`, or shortcuts like `.csv`, `.json`, `.parquet` and `.table`. For the schema, I avoid `inferSchema` in production because it scans the data, adds jobs and can guess wrong. Instead I either use a self-describing columnar format like **Parquet**, where the schema is embedded and Spark can prune columns, or I pass an **explicit schema** as a StructType or DDL string. I also choose a read mode, usually `failFast` for critical pipelines, so malformed records don't slip in silently."

**Likely follow-ups**

- **Why is Parquet preferred?**  
  Columnar (column pruning), compressed, schema embedded, and supports predicate push-down using per-column min/max statistics.
- **What happens to bad rows by default?**  
  `permissive` mode sets bad fields to null; use `dropMalformed` or `failFast` to change that.
- **StructType vs DDL string?**  
  Same result. StructType suits nested or generated schemas; DDL strings are concise.
- **How do you read nested JSON?**  
  Define a struct column (DDL `struct<…>` or nested StructType) and access fields with dot notation.
- **Why did my date column become all null?**  
  The format didn't match the data (e.g. `MM-dd-yyyy` vs default `yyyy-MM-dd`, or `mm` instead of `MM`). Set `dateFormat` or convert with `to_date`.
- **What's `samplingRatio`?**  
  Inference from a fraction of rows: faster, but it can still guess wrong.

### ✅ Key takeaways
- `spark.read.format().option().load()` or shortcuts.
- Prefer **Parquet/ORC** (implicit schema) or an **explicit** schema. Avoid `inferSchema`.
- Read modes: permissive (default) · dropMalformed · failFast.
- `samplingRatio` makes inference cheaper but not safer. Enforce schemas in production.
- Nested data → struct columns (DDL `struct<…>` or nested StructType); dot notation to read fields.
- Dates: default `yyyy-MM-dd`; `MM` = month, `mm` = minutes; parse failures become silent nulls.
- Read modes apply to file sources only; FAILFAST errors surface at the first action.

[⬆ Back to contents](#contents)

---

## 6. Working with DataFrames
> **Course:** Weeks 5–6, 8 · **Book:** Ch 5 "Basic Structured Operations", Ch 6 (nulls), Ch 9 (writing data)

**In one line:** load → transform (lazy) → write (action). Knowing which DataFrame methods are **transformations**, **actions** or **utilities** tells you when work actually happens.

### 6.1 The three-step pattern, including writing

```python
# 1. Load
orders_df = spark.read.parquet("/public/trendytech/datasets/ordersparquet")

# 2. Transform (lazy)
closed_df = orders_df.filter("order_status = 'CLOSED'")

# 3. Write (action)
closed_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/user/<me>/output/closed_orders")
```

> 📘 **Book insight (Ch 9), save modes:** `errorIfExists` (**default**; fail if the path exists), `overwrite`, `append` and `ignore` (do nothing if the path exists). Always set the mode explicitly in pipelines so re-runs behave predictably.

> 🎤 **Interview explanation:** Every DataFrame job follows the same pattern: **load** data with `spark.read`, apply **lazy transformations**, then **write** the result with `df.write`, choosing a format and a save mode. The default mode fails if the output already exists, so in pipelines I set `overwrite` or `append` explicitly for predictable re-runs.

### 6.2 Transformations, actions and utility functions ⭐

| Category | Methods | Triggers a job? |
|---|---|---|
| **Transformations** (lazy) | `select`, `filter` / `where`, `withColumn`, `withColumnRenamed`, `groupBy().count()`, `orderBy` / `sort`, `distinct`, `join`, `limit` | No |
| **Actions** | `show`, `count`, `collect`, `take`, `head`, `tail`, `write…save` | **Yes** |
| **Utility functions** | `printSchema`, `cache` / `persist`, `createOrReplaceTempView`, `explain` | No (`cache` is lazy; it marks the DataFrame) |

> ⚠️ **The two `count`s:** `df.groupBy("order_status").count()` is a **transformation**: it returns a new DataFrame with a count column, so processing stays distributed. `df.count()` is an **action**: it returns one number to the driver.

> 🎤 **Interview explanation:** DataFrame methods fall into three groups. **Transformations** like select, filter, withColumn, groupBy, join and orderBy are lazy and return a new DataFrame. **Actions** like show, count, collect, take and write trigger a job. **Utility functions** like printSchema, cache or createOrReplaceTempView don't run a job by themselves. A classic trick question is `count`: after `groupBy` it's a transformation, but `df.count()` on its own is an action.

### 6.3 Common column operations

```python
from pyspark.sql.functions import col, to_timestamp

df1 = orders_df.withColumnRenamed("order_status", "status")              # rename
df2 = df1.withColumn("order_date_new", to_timestamp("order_date"))       # add / replace a column
df3 = orders_df.where("customer_id = 11599")                             # SQL-string filter
df4 = orders_df.filter(col("customer_id") == 11599)                      # column-expression filter
df4.show(truncate=False)
```

`filter` and `where` are **identical** (aliases). Both accept a SQL string or a column expression.

> 🎤 **Interview explanation:** Most day-to-day work is column operations: `withColumnRenamed` to rename, `withColumn` to add or replace a column, often with functions from `pyspark.sql.functions` like `to_timestamp`, and `filter` or `where`, which are aliases, to keep rows. Because these are built-in column expressions rather than Python lambdas, Catalyst can optimize them.

### 6.4 Adding, renaming and dropping columns

| Transformation | Purpose | Syntax |
|---|---|---|
| `withColumn` | **Add** a new column, or **replace** an existing one with the same name | `df.withColumn("subtotal", expr("product_price * quantity"))` |
| `withColumnRenamed` | Rename one column | `df.withColumnRenamed("order_status", "status")` |
| `drop` | Remove one or more columns | `df.drop("subtotal")` · `df.drop("a", "b")` |
| `toDF` | Rename **all** columns at once | `raw_df.toDF("order_item_id", "order_id", "product_id", ...)` |

Business rule example from class: raise Nike prices by 20% and Under Armour by 10%:

```python
from pyspark.sql.functions import expr

new_df = products_df.withColumn("product_price", expr("""
    CASE WHEN product_name LIKE '%Nike%'   THEN product_price * 1.2
         WHEN product_name LIKE '%Armour%' THEN product_price * 1.1
         ELSE product_price END"""))
```

- `withColumnRenamed` and `drop` don't fail if the column doesn't exist; they silently do nothing. Check spelling.
- Each `withColumn` adds a projection to the plan. For many columns in a loop, prefer a single `select` (or `withColumns` in Spark 3.3+) to keep plans small.

> 🎤 **Interview explanation:** `withColumn` adds a column, or replaces one if the name already exists. `withColumnRenamed` renames one column, `drop` removes columns, and `toDF` renames them all at once. For conditional business rules I use `expr` with a SQL `CASE WHEN` inside `withColumn`. When adding many columns I prefer one `select`, because chaining dozens of `withColumn` calls bloats the query plan.

### 6.5 `select` vs `selectExpr` (and `expr`) ⭐

```python
from pyspark.sql.functions import expr, col

# select: column names OR Column objects; SQL expressions must be wrapped in expr()
df1.select("*", expr("product_price * quantity as subtotal"))
df1.select(col("order_id"), (col("product_price") * col("quantity")).alias("subtotal"))

# selectExpr: every argument is parsed as a SQL expression, no expr() needed
df1.selectExpr("*", "product_price * quantity as subtotal")
```

| | `select` | `selectExpr` |
|---|---|---|
| Accepts | Column names (strings) and Column objects | SQL expression strings |
| Expressions | Must be wrapped: `expr("...")` or built with `col()` | Written directly: `"price * qty as subtotal"` |
| Best for | Picking columns; programmatic Column logic | Quick SQL-style derived columns |
| Performance | Same (both go through Catalyst) | Same |

`expr("...")` turns a SQL snippet into a **Column**, so you can use SQL syntax anywhere a column is expected: `select`, `withColumn`, `filter`, `agg`.

> 📘 **Book insight (Ch 5):** the book calls `selectExpr` one of the most convenient interfaces. Anything valid in a non-aggregating SQL `SELECT` works, e.g. `selectExpr("*", "(DEST == ORIGIN) as withinCountry")`, and so do aggregations over the whole DataFrame, e.g. `selectExpr("avg(count)", "count(distinct(DEST_COUNTRY_NAME))")`.

> 🎤 **Interview explanation:** Both project columns and run through the same optimizer. `select` takes column names or Column objects, so a SQL-style expression has to be wrapped in `expr()` or built with `col()`. `selectExpr` treats every argument as a SQL expression, so I can write `"price * qty as subtotal"` directly. I use `selectExpr` for quick SQL-like derivations and `select` with `col()` when building logic programmatically.

### 6.6 Removing duplicates: `distinct` vs `dropDuplicates` ⭐

```python
mylist = [(1, "Kapil", 34), (1, "Kapil", 34), (1, "Satish", 26), (2, "Satish", 26)]
df = spark.createDataFrame(mylist).toDF("id", "name", "age")
```

| Call | Compares | Result |
|---|---|---|
| `df.distinct()` | **All** columns | 3 rows: (1,Kapil,34) · (1,Satish,26) · (2,Satish,26) |
| `df.dropDuplicates()` | All columns (same as `distinct`) | Same 3 rows |
| `df.dropDuplicates(["name", "age"])` | Only `name`, `age` | 2 rows: one Kapil-34, one Satish-26 |
| `df.dropDuplicates(["id"])` | Only `id` | 2 rows: one with id 1, one with id 2 |
| `df.select("id").distinct()` | The selected column | 2 rows: 1, 2 (other columns gone) |

- `distinct()` = `dropDuplicates()` with no arguments. Use **`dropDuplicates([subset])`** to dedupe on a **key** while keeping the other columns.
- Both are **wide** transformations (they shuffle).
- **Which row survives is not guaranteed.** When you need a specific one (e.g. the latest record per key), use a window function with `row_number()` ordered by a timestamp instead (see [§12.6](#126-top-n-per-group-with-row_number-)).

> 🎤 **Interview explanation:** `distinct()` removes rows that are identical across all columns, and `dropDuplicates()` without arguments does the same. Its real value is `dropDuplicates(["key_cols"])`, which keeps one row per key while retaining every column. Both shuffle data, and which duplicate survives is arbitrary, so when I need a specific record, like the latest per customer, I use `row_number()` over a window ordered by timestamp.

### 6.7 Five ways to refer to a column ⭐

PySpark lets you point at the same column in five ways. The class used all five in one `select`:

```python
from pyspark.sql.functions import col, column, expr

orders_df.select(
    "order_id",               # 1. string notation
    orders_df.order_date,     # 2. attribute: DataFrame name + column name
    orders_df["order_date"],  # 3. array (bracket) notation
    col("cust_id"),           # 4. column object (column() is an alias of col())
    expr("order_status")      # 5. column expression: a SQL snippet
).show()
```

| Notation | Returns | Use it when |
|---|---|---|
| `"order_id"` | Just a name | Simple selects, `groupBy("country")`, `orderBy("x")`: quick and readable |
| `df.order_date` / `df["order_date"]` | A Column **tied to that DataFrame** | **Joins**, where both sides have a column with the same name (e.g. `cust_id` in orders *and* customers). Brackets also work for names with spaces or that clash with DataFrame methods (`df["count"]`) |
| `col("cust_id")` | A Column object | You need column **methods**: `.like()`, `.cast()`, `.isNull()`, `.alias()`, arithmetic, comparisons. The most common style in production code |
| `expr("cust_id + 1 as new_cust_id")` | A Column built from SQL | The logic is easiest to write in SQL: `CASE WHEN`, arithmetic, SQL functions |

The same filter written two ways:

```python
orders_df.where(col("order_status").like("PENDING%"))   # column object + method
orders_df.where("order_status like 'PENDING%'")          # SQL string
```

A plain string has no methods, so `"order_status".like(...)` fails: wrap it in `col()` first.

> ⚠️ **Correction (Week 8 FAQ):** the FAQ says `column()` isn't supported in PySpark 3. Both `col()` and `column()` exist in PySpark 3 (checked on 3.5); `column` is simply an alias. The error `TypeError: 'str' object is not callable` means the name `column` was **overwritten by a string** earlier in that notebook (for example `column = "cust_id"`). Using `col()` everywhere avoids the clash and is the common convention.

> 📘 **Book insight (Ch 5 "Basic Structured Operations"):** to Spark, a column is an **expression**: a recipe for computing a value for each row. `col("x")`, `df["x"]` and `expr("x")` all produce the same expression, and `expr("(x + 5) * 200 - 6")` compiles to exactly the same logical tree as `(col("x") + 5) * 200 - 6`. So the choice is about readability, never performance.

> 🎤 **Interview explanation:** PySpark offers five notations for a column: a plain string, `df.colname`, `df["colname"]`, `col("colname")` and `expr("sql")`. They all compile to the same expression, so performance is identical. I use strings for simple selects, `col()` when I need column methods like `like`, `cast` or `isNull`, `expr()` when SQL is clearer, and the DataFrame-qualified form in joins so Spark knows which side's `cust_id` I mean.

### 6.8 Handling nulls

A missing value in Spark is `null`. Three standard moves, from the Week 8 FAQ:

```python
# 1. Find or filter them
df.filter(col("email").isNotNull())        # keep rows that have an email
df.filter(col("age").isNull())             # inspect rows missing an age

# 2. Drop rows with nulls
df.na.drop()                                # drop a row if ANY column is null
df.na.drop(how="all")                       # drop only if ALL columns are null
df.na.drop(subset=["customer_id", "email"]) # look only at these columns

# 3. Fill nulls with defaults
df.na.fill({"age": 0, "city": "Unknown", "status": "Inactive"})
```

Two traps:

- **`= null` never matches.** In SQL, `col = NULL` is neither true nor false, so the row is dropped. Always use `isNull()` / `IS NULL`.
- **Aggregates skip nulls.** `count(col)`, `sum`, `avg` ignore null values, while `count(*)` counts every row (see [§11.4](#114-the-aggregate-function-toolbox)).

> 📘 **Book insight (Ch 6 "Working with Different Kinds of Data"):** for column-level fixes the book uses `coalesce(a, b, ...)`, which returns the first non-null value, plus SQL helpers `ifnull`, `nvl` and `nullif`. It also recommends being **explicit** about nulls: declaring a column `nullable = false` in a schema is a hint, not a check, so Spark won't stop nulls arriving from the file.

> 🎤 **Interview explanation:** I find nulls with `isNull` and `isNotNull`, since `= null` never matches. Then I either drop rows with `na.drop`, where I can pick any versus all and a subset of columns, or fill defaults per column with `na.fill`. For row-by-row fallbacks I use `coalesce`. I also remember that aggregates like `sum`, `avg` and `count(col)` skip nulls, while `count(*)` doesn't.

### 🎤 Interview explanation: the whole topic

> **Q: "Walk me through a typical DataFrame job and how Spark executes it."**
>
> "I read the input with `spark.read`, ideally Parquet or with an explicit schema. Then I chain lazy transformations like filter, withColumn, groupBy and join. Nothing runs yet; Spark just builds a plan. When I call an action, usually `df.write` with an explicit save mode, Catalyst optimizes the plan and Spark runs it as jobs, stages and tasks. I keep transformations as built-in column expressions rather than Python UDFs so the optimizer can see them, and I watch out for the `count` trap: `groupBy().count()` is a transformation, `df.count()` is an action."

**Likely follow-ups**

- **Is `cache()` an action?**  
  No. It's lazy and marks the DataFrame; data is cached when the next action computes it.
- **Default save mode?**  
  `errorIfExists`.
- **Why prefer built-in functions over Python UDFs?**  
  Built-ins are optimized by Catalyst and run in the JVM; Python UDFs are opaque and need data serialized to Python workers.
- **select vs selectExpr?**  
  `select` takes names or Column objects (wrap SQL in `expr()`); `selectExpr` takes SQL expression strings directly. Same performance.
- **distinct vs dropDuplicates?**  
  `distinct` = all columns; `dropDuplicates(subset)` = dedupe on chosen columns, keeping all columns.
- **Does `withColumn` modify the DataFrame?**  
  No. DataFrames are immutable; it returns a new DataFrame.
- **`col()` vs `df["col"]`?**  
  Same expression; the DataFrame-qualified form removes ambiguity in joins when both sides share a column name.
- **How do you filter nulls?**  
  `isNull()` / `isNotNull()` (never `== None` or `= NULL`); `na.drop` and `na.fill` for bulk handling.

### ✅ Key takeaways
- Load → lazy transformations → action/write.
- `groupBy().count()` = transformation; `df.count()` = action.
- Set save modes explicitly; prefer built-in column functions.
- `withColumn` adds or replaces · `withColumnRenamed` renames · `drop` removes · `toDF` renames all.
- `select` + `expr()` ≡ `selectExpr`; `expr` brings SQL syntax into any Column API.
- `distinct()` = all columns; `dropDuplicates([keys])` = per key; the surviving row is arbitrary.
- Five column notations, one expression: string · `df.col` · `df["col"]` · `col()` · `expr()`. Qualify columns in joins.
- Nulls: `isNull` to find, `na.drop` to remove, `na.fill` / `coalesce` to replace.

[⬆ Back to contents](#contents)

---

## 7. DataFrames ↔ Spark SQL
> **Course:** Weeks 5–6 · **Book:** Ch 10 "Spark SQL"

**In one line:** you can switch freely between the DataFrame API and SQL. A **temp view** turns a DataFrame into something SQL can query, and `spark.sql()` returns a DataFrame.

### 7.1 DataFrame → view: the temp-view family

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

### 7.2 Table / view → DataFrame

```python
ordersdf = spark.read.table("orders")      # or spark.table("orders")
result_df = spark.sql("select order_status, count(*) from orders group by order_status")   # also a DataFrame
```

Converting a table to a DataFrame **doesn't move or delete** the table. A permanent table stays in the metastore; a temp view stays until the session ends.

> 🎤 **Interview explanation:** Going the other way is just as easy: `spark.read.table` or `spark.table` gives me a DataFrame over a table or view, and every `spark.sql()` query already returns a DataFrame. The underlying table isn't affected, so I can mix SQL and DataFrame code in the same pipeline.

### 7.3 Same question, two syntaxes ⭐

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

### 7.4 Sharing a view across sessions: global temp views ⭐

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

### 7.5 Global temp view vs managed table: why both exist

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

## 8. Spark Tables: databases, managed & external tables
> **Course:** Week 5 · **Book:** Ch 10 "Spark SQL" (databases, managed vs unmanaged tables)

**In one line:** a **managed** table means Spark owns the data *and* metadata, so `DROP` deletes both. An **external** table means Spark owns only the metadata, so `DROP` leaves the data alone.

### 8.1 Databases, the metastore and the warehouse directory

```python
spark.sql("create database if not exists itv006277_retail")
spark.sql("show databases").filter("namespace like 'retail%'").show()
spark.sql("use itv006277_retail")
spark.sql("show tables").show()                 # isTemporary = true for temp views
spark.sql("describe extended itv006277_retail.orders").show(truncate=False)
```

- A table created without choosing a database goes into **`default`**.
- **Always qualify table names** (`mydb.orders`). Spark uses the *current* database, not the warehouse path, to decide where a table goes. (A frequent lab issue from the FAQ.)
- `describe extended` shows **Type** (`MANAGED` / `EXTERNAL`), **Provider** (hive, csv, parquet…) and **Location** (where the files live).

> 🎤 **Interview explanation:** Spark organizes tables into **databases**, and their metadata lives in a **metastore**, usually the Hive metastore. Managed table data goes under `spark.sql.warehouse.dir`, as `<db>.db/<table>`. I always use fully qualified names like `db.table`, and I check a table's type, format and location with `describe extended`.

### 8.2 Managed tables

```python
spark.sql("""create table itv006277_retail.orders
             (order_id int, order_date string, customer_id int, order_status string)""")
spark.sql("insert into itv006277_retail.orders select * from orders")   # load from the temp view
```

- Data is stored in the warehouse: `.../warehouse/itv006277_retail.db/orders/`.
- **`DROP TABLE` deletes the metadata *and* the data files.**
- `df.write.saveAsTable("db.table")` and `CREATE TABLE ... AS SELECT` (CTAS) also create **managed** tables by default.

> 🎤 **Interview explanation:** With a **managed** table, Spark owns both the metadata and the data. The files are written into the warehouse directory, and dropping the table deletes both. `saveAsTable` and CTAS create managed tables by default. I use them when one team or pipeline exclusively owns the data's lifecycle.

### 8.3 External tables

```python
spark.sql("""create table itv006277_retail.orders_ext
             (order_id int, order_date string, customer_id int, order_status string)
             using csv location '/user/itv006277/orders/orders_file'""")
```

- The data **already exists** at `LOCATION`; Spark just registers a schema over it (schema on read).
- **`DROP TABLE` deletes only the metadata**; the files remain.
- `TRUNCATE` is **not allowed**: *AnalysisException: Operation not allowed: TRUNCATE TABLE on external tables*.
- External CTAS: `CREATE TABLE xyz USING PARQUET LOCATION '/path' AS SELECT * FROM abc`.

> 🎤 **Interview explanation:** An **external** table is a schema over data that already lives at a location I specify. Spark only owns the metadata, so dropping the table removes the definition but leaves the files, and destructive operations like `TRUNCATE` are blocked. That makes external tables the right choice for shared, centrally managed data that several teams read.

### 8.4 Managed vs External, and DML support ⭐

![Managed vs external](assets/diagrams/35_managed_vs_external.png)
<sub>✏️ [edit](assets/diagrams/35_managed_vs_external.excalidraw)</sub>

| | **Managed** | **External** |
|---|---|---|
| Spark owns | Data + metadata | Metadata only |
| Data location | Warehouse dir | Your `LOCATION` |
| `DROP TABLE` | Deletes data + metadata | Deletes metadata only |
| `TRUNCATE` | ✅ Allowed | ❌ Not allowed |
| `INSERT` | ✅ | ✅ (writes a new file at the location) |
| `UPDATE` / `DELETE` | ❌ (plain open-source tables) | ❌ |
| Typical use | Exclusive ownership | Shared data, multiple consumers |

> 💡 **Precision on UPDATE/DELETE:** the limitation applies to plain file-based tables (CSV, Parquet, Hive format). With a **table format** like **Delta Lake**, Apache Iceberg or Hudi, `UPDATE`, `DELETE` and `MERGE` work. Delta Lake is the default on Databricks, which is why they "work in Databricks", and Delta Lake is itself open source, so they work in open-source Spark too with the Delta library.

> 📘 **Book insight (Ch 10):** the book calls external tables **unmanaged** tables and makes the same point: Spark manages the files only for managed tables. It also notes that Spark SQL works directly with the **Hive metastore**, so tables created in Hive are visible to Spark and vice versa.

> 🎤 **Interview explanation:** The key difference is **ownership**. Managed tables: Spark owns data and metadata, `DROP` deletes everything, and `TRUNCATE` works. External tables: Spark owns only metadata, `DROP` keeps the files, and `TRUNCATE` is blocked. Both support `INSERT`, but plain Parquet/CSV tables don't support `UPDATE` or `DELETE`. You need a table format like Delta Lake or Iceberg for that, which is what Databricks uses by default.

### 🎤 Interview explanation: the whole topic

> **Q: "Explain managed vs external tables in Spark."**
>
> "Every Spark table has data files plus metadata in the metastore. With a **managed** table, Spark owns both: data goes into the warehouse directory and `DROP TABLE` deletes the data too, so it fits data a single pipeline fully owns. With an **external** table, I point the schema at an existing `LOCATION`. Spark owns only the metadata, so dropping it is safe for the data, and `TRUNCATE` isn't allowed, which suits shared datasets. Both support `INSERT`. `UPDATE`, `DELETE` and `MERGE` need a table format like Delta Lake or Iceberg. I always fully qualify table names and verify type and location with `describe extended`."

**Likely follow-ups**

- **I dropped an external table. How do I get it back?**  
  Re-run `CREATE TABLE ... LOCATION` with the same path; the data is still there.
- **Does `saveAsTable` create managed or external?**  
  Managed by default; it becomes external if you set `.option("path", ...)`.
- **Where is the table's metadata stored?**  
  In the metastore (e.g. Hive metastore DB). Data files live in HDFS, S3 or ADLS.

### ✅ Key takeaways
- Managed: Spark owns everything → DROP deletes data. External: Spark owns metadata only.
- External tables block `TRUNCATE`; plain tables block `UPDATE`/`DELETE` (Delta/Iceberg enable them).
- Always use `db.table` names; check with `describe extended`.

[⬆ Back to contents](#contents)

---

## 9. The Spark Catalog: metadata about your tables
> **Course:** Week 7 (catalog API used with caching) · **Book:** Ch 10 "Spark SQL" (the catalog, databases, tables)

**In one line:** the **catalog** is Spark's registry of databases, tables, views and functions. It stores **metadata** (names, schemas, types, locations), **never the data itself**.

### 9.1 What the catalog stores, and what it doesn't

![Spark catalog](assets/diagrams/48_spark_catalog.png)
<sub>✏️ [edit](assets/diagrams/48_spark_catalog.excalidraw)</sub>

| In the catalog (metadata) | Not in the catalog |
|---|---|
| Databases and their location | The rows of any table |
| Tables and views: name, columns, data types, partition columns | Data files (they live in HDFS / S3 at the table's `LOCATION`) |
| Table type (`MANAGED`, `EXTERNAL`, `VIEW`, `TEMPORARY`) and format (`csv`, `parquet`, …) | Cached data (that sits in executor memory) |
| Registered functions | |

Think of a library: the catalog is the **card index**, the files in HDFS are the **books on the shelves**. You can lose a card while the book stays on the shelf, and that's exactly what happens when you drop an external table.

> 🎤 **Interview explanation:** The Spark catalog is the metadata layer. It records databases, tables, views and functions: their names, columns, types, format and storage location. It never holds the data; the files live in HDFS or S3 at the table's location. That separation is why dropping an external table removes only the definition and leaves the files.

### 9.2 How every query uses the catalog

When you run `spark.sql("select order_status from retail.orders")`, Catalyst's **analyzer** asks the catalog:

1. Does `retail.orders` exist?
2. Does it have a column `order_status`, and what type is it?
3. What format are its files, and where are they?

Only then does the **unresolved logical plan** become a **resolved logical plan** (the first step of the Catalyst pipeline in [§1.3](#13-why-the-higher-level-apis-are-faster-than-rdds-)). A typo in a table or column name fails **here**, with an `AnalysisException`, before any data is read and before any job starts.

> 🎤 **Interview explanation:** Before Spark optimizes a query, the analyzer resolves every table and column name against the catalog: does the table exist, what columns and types does it have, where are its files. If a name is wrong you get an `AnalysisException` immediately, before any job runs. So the catalog is what turns an unresolved logical plan into a resolved one.

### 9.3 Where the metadata lives: in-memory or Hive metastore

| `spark.sql.catalogImplementation` | You get it by | Lifetime of permanent tables |
|---|---|---|
| `in-memory` | The default without Hive support | Lost when the **application** stops |
| `hive` | `.enableHiveSupport()` (as in the course boilerplate) | **Persistent**: stored in the Hive metastore database (on AWS: often the **Glue Data Catalog**) |

**Temp views and global temp views are always in memory**, whichever setting you use (see [§7.4](#74-sharing-a-view-across-sessions-global-temp-views-)).

> 💡 **The stale-metadata trap (Week 8 FAQ):** if you delete a database's folder directly in HDFS (`hadoop fs -rm -r .../mydb.db`), the **metastore entry survives**, so `CREATE DATABASE mydb` fails with `AlreadyExistsException`. Fix it through Spark/Hive so both sides are cleaned: `DROP DATABASE mydb CASCADE`, then recreate. Rule: change tables with SQL, not by deleting files.

> 🎤 **Interview explanation:** Without Hive support Spark uses an in-memory catalog, so tables disappear when the application ends. With `enableHiveSupport()` the catalog is backed by the Hive metastore, or the Glue Data Catalog on AWS, so table definitions persist and other engines can see them. Temp views always stay in memory. Because metadata and files are separate, deleting files by hand leaves stale metadata behind, so I drop tables and databases with SQL.

### 9.4 The `spark.catalog` API ⭐

The same information is available from Python, which is handy in pipelines:

```python
spark.catalog.currentDatabase()                        # 'default'
spark.catalog.setCurrentDatabase("itv006277_retail")   # same as spark.sql("use itv006277_retail")

spark.catalog.listDatabases()
spark.catalog.listTables("itv006277_retail")           # name, tableType (MANAGED/EXTERNAL/VIEW/TEMPORARY), isTemporary
spark.catalog.listColumns("orders", "itv006277_retail")
spark.catalog.tableExists("itv006277_retail.orders")   # Spark 3.3+: a guard before reading

# Caching by table name (§10)
spark.catalog.cacheTable("itv006277_retail.orders")
spark.catalog.isCached("itv006277_retail.orders")      # True / False
spark.catalog.uncacheTable("itv006277_retail.orders")
spark.catalog.clearCache()                             # drop everything from the cache

spark.catalog.refreshTable("itv006277_retail.orders_ext")   # re-read file listing & metadata (§10.9)
spark.catalog.dropTempView("orders_tv")
spark.catalog.dropGlobalTempView("orders_gv")
```

| API | SQL equivalent |
|---|---|
| `listTables()` | `SHOW TABLES` |
| `listColumns()` | `DESCRIBE table` |
| `cacheTable()` / `uncacheTable()` / `clearCache()` | `CACHE TABLE` / `UNCACHE TABLE` / `CLEAR CACHE` |
| `refreshTable()` | `REFRESH TABLE` |

The SQL form returns a DataFrame to `show()`; the API returns **Python objects** you can loop over or test with `if`, e.g. `if spark.catalog.tableExists(name): ...`.

> 📘 **Book insight (Ch 10):** the book describes the catalog as the highest-level abstraction in Spark SQL, holding metadata about databases, tables, functions and views, and points to `spark.catalog` as the programmatic interface alongside the SQL `SHOW` / `DESCRIBE` commands.

> 🎤 **Interview explanation:** `spark.catalog` gives programmatic access to the catalog: current database, list databases, tables and columns, `tableExists`, and cache management with `cacheTable`, `isCached`, `uncacheTable` and `clearCache`, plus `refreshTable` when files changed outside Spark. Each has a SQL equivalent, but the API returns Python objects, so I use it for checks and loops inside pipelines.

### 9.5 Spark 3: more than one catalog

Since Spark 3.0 a session can talk to **several catalogs** and address tables with three-part names: `catalog.database.table`.

- **`spark_catalog`** is the built-in session catalog described above (`spark.catalog.currentCatalog()` returns it).
- You can plug in others: an **Apache Iceberg** catalog, the **AWS Glue Data Catalog**, or **Unity Catalog** on Databricks. Then `spark.sql("select * from glue_cat.sales.orders")` works side by side with your normal tables.
- Unity Catalog adds governance on top: permissions, lineage and auditing across workspaces.

> 🎤 **Interview explanation:** Spark 3 supports multiple catalogs with three-part names, catalog dot database dot table. `spark_catalog` is the built-in one, and you can register others such as Iceberg, AWS Glue or Databricks Unity Catalog, which also adds permissions and lineage. That's how modern lakehouses expose tables from different systems to one Spark session.

### 🎤 Interview explanation: the whole topic

> **Q: "What is the Spark catalog and why does it matter?"**
>
> "The catalog is Spark's metadata layer: databases, tables, views and functions, with their schemas, types, formats and storage locations, but never the data. Catalyst's analyzer resolves every name against it, so a bad table or column fails early with an `AnalysisException`. With Hive support it's backed by a persistent metastore like the Hive metastore or AWS Glue; otherwise it's in-memory and lasts only as long as the application. Temp views live in the session and global temp views in `global_temp`. I use the `spark.catalog` API for checks like `tableExists`, to manage caching, and `refreshTable` when files change outside Spark. Spark 3 also lets you plug in catalogs like Iceberg or Unity Catalog with three-part names."

**Likely follow-ups**

- **Does dropping a table always delete the data?**  
  Only for managed tables. For external tables the catalog entry goes and the files stay.
- **I deleted a database folder in HDFS and now can't recreate it. Why?**  
  The metastore entry still exists. `DROP DATABASE ... CASCADE` through Spark/Hive, then recreate.
- **How do you check a table exists before reading it?**  
  `spark.catalog.tableExists("db.table")` (Spark 3.3+), or look it up in `listTables()`.

### ✅ Key takeaways
- Catalog = **metadata only** (names, schemas, types, formats, locations); data lives in files.
- The analyzer resolves names against the catalog → bad names fail early with `AnalysisException`.
- `enableHiveSupport()` = persistent metastore; otherwise in-memory. Temp views are always in memory.
- `spark.catalog`: `listTables`, `tableExists`, `cacheTable` / `isCached` / `clearCache`, `refreshTable`.
- Spark 3: `catalog.database.table`, with pluggable catalogs (Iceberg, Glue, Unity Catalog).

[⬆ Back to contents](#contents)

---

## 10. Caching DataFrames & Spark Tables
> **Course:** Week 7 · **Book:** Ch 19 "Performance Tuning" (temporary data storage: caching), Ch 10 "Spark SQL" (`CACHE TABLE`, `REFRESH TABLE`)

**In one line:** caching keeps a DataFrame or table you **reuse** in executor memory (and/or local disk), so later actions skip re-reading and re-computing it. It is **lazy** for DataFrames, **eager** for SQL tables, and only used when your query's plan **matches** the cached plan.

> 🔗 **Builds on:** [Spark Core §7](01_Spark_Core.md#7-caching--persistence), which covers the RDD basics (why every action recomputes the DAG, `cache` vs `persist`). This section adds what's different for DataFrames and tables.

### 10.1 Why cache, if Spark is already "in-memory"?

Spark processes data in memory, but it **doesn't keep** it there. Every action starts again from the source:

```python
df1 = spark.read.csv(...)          # read from HDFS
df1.cache()                        # ✅ reused by everything below
df2 = df1.transformation1()
df3 = df2.transformation2()
df3.cache()                        # ✅ expensive result, reused below
df4 = df3.transformation3()
df4.count()                        # action 1
df4.show()                         # action 2: without caching, HDFS read + all steps run again
```

Caching is worth it in two situations:

1. **Raw data you read repeatedly**: load it from disk once, then serve every later query from memory.
2. **Expensive intermediate results** (joins, aggregations) that feed several actions.

| What to cache | What not to cache |
|---|---|
| Small and medium DataFrames that are **reused** (lookup tables, a cleaned dataset feeding several reports) | DataFrames used **once** |
| | **Very large** DataFrames that would take most of the executors' memory and push out the memory Spark needs to run tasks |

The Week 7 FAQ gives rough sizes: **small** (a few MB to a few hundred MB, e.g. lookup tables) → good to cache; **medium** (hundreds of MB to a few GB) → cache only if reused often and memory allows; **large** (tens of GB and up) → avoid.

> 🎤 **Interview explanation:** Spark computes in memory but doesn't keep results between actions; each action re-reads the source and replays every transformation. So I cache a DataFrame that's reused several times: either raw data I query repeatedly or an expensive intermediate result like a join. I don't cache data used once or very large DataFrames, because cached data competes with the memory Spark needs to execute tasks.

### 10.2 Default storage levels: RDD vs DataFrame vs table

| Object | `cache()` stores in | Spark UI shows |
|---|---|---|
| **RDD** | **Memory only** (`MEMORY_ONLY`) | *Memory Serialized 1x Replicated* (PySpark pickles RDD data) |
| **DataFrame** / Dataset | **Memory, spilling to disk** if memory runs out | *Disk Memory Deserialized 1x Replicated* |
| **Spark table** (`CACHE TABLE`) | Memory and disk, like DataFrames | Same as DataFrame |

"Disk" here means the **worker node's local disk**, not HDFS. A worker has both: HDFS holds the source blocks, while local disk holds shuffle files and spilled cache. Example from class: a 10 GB file is 80 HDFS blocks → 80 partitions; if only 50 fit in memory, the other 30 are cached on local disk, which is still much faster than re-reading and re-computing them from HDFS.

> 🎤 **Interview explanation:** For RDDs, `cache()` means memory-only, so partitions that don't fit are recomputed later. For DataFrames and Spark tables the default is memory-and-disk: partitions that don't fit in memory spill to the worker's local disk, not HDFS. In the Storage tab a cached DataFrame shows as "Disk Memory Deserialized 1x Replicated".

### 10.3 Serialized vs deserialized

| | **Serialized** | **Deserialized** |
|---|---|---|
| Form | Compact binary bytes | Ready-to-use objects |
| Space | Smaller | Larger |
| CPU | Extra cycles to convert back before use | None, so **faster to compute on** |
| Where it can live | Memory **or disk** | **Memory only** |

**Data on disk is always serialized**, even if you pass `deserialized=True`; disk can only hold bytes. In memory you can choose either. Deserialized is the default for cached DataFrames because it's faster to compute on.

> 🎤 **Interview explanation:** Serialized data is stored as compact bytes, which saves space but costs CPU to decode before use. Deserialized data is kept as objects, which is bigger but faster to compute on. Disk can only hold serialized bytes, so the deserialized option applies to memory only. That's why a cached DataFrame shows "Memory Deserialized" while anything spilled to disk is serialized.

### 10.4 Cache is lazy, and caches only what an action touched ⭐

![Cache lifecycle](assets/diagrams/45_cache_lifecycle.png)
<sub>✏️ [edit](assets/diagrams/45_cache_lifecycle.excalidraw)</sub>

From the class demo on `orders_1gb.csv` (9 partitions, 25.8 million rows):

| Step | Code | What happens |
|---|---|---|
| 1 | `orders_df_cached = orders_df.cache()` | Nothing yet: `cache()` only **marks** the DataFrame |
| 2 | `orders_df_cached.head()` | `head()` needs only the **first partition**, so only **1 of 9** partitions is computed and cached |
| 3 | `orders_df_cached.count()` | Needs every partition → all 9 are read and cached. **This first full run is slower** than an uncached count, because it also stores the data |
| 4 | `orders_df_cached.count()` again | Served from the cache: much faster. The SQL plan shows **`InMemoryTableScan`** |
| 5 | `orders_df_cached.unpersist()` | Cache removed; the Storage tab entry disappears |

**Reading the Spark UI:**

- **Storage tab:** cached DataFrames, storage level, number of partitions cached (e.g. *1 of 9* after `head()`), size in memory and on disk.
- **Locality level** in a stage's task list: before caching, tasks show **`NODE_LOCAL`** (the data is on that machine, in an HDFS block). After caching they show **`PROCESS_LOCAL`** (the data is already inside that executor's memory, the best locality Spark has).

> ⚠️ **Correction to my notes:** I wrote that `persist()` is **eager** when the result isn't saved to a variable and lazy otherwise. `cache()` and `persist()` are **always lazy**. What I saw is a notebook display effect: when `orders_df.persist(...)` is the **last line of a cell**, Jupyter displays the DataFrame, and that display runs a small `show()`-style job, which computes and caches the first partition (the course notebook printed a table right after `orders_df.cache()`). Assigning the result (`df2 = df.persist(...)`) suppresses the display, so nothing runs. The same effect explains "the first query cached only the 1st partition".

> 💡 **Week 7 FAQ:** on the lab's PySpark 3 kernel, `head()` may show **all 9** partitions cached instead of 1. Newer Spark versions plan `head`/`limit` differently, so how many partitions get touched depends on the version. The principle holds either way: Spark caches only the partitions an action actually computes.

> 🎤 **Interview explanation:** `cache()` and `persist()` are lazy: they mark the DataFrame, and partitions are stored only when an action computes them. Spark caches only what the action touched, so `head()` may cache one partition while `count()` caches all of them. The first full action is slower because it also builds the cache; later ones read from memory, which shows as `InMemoryTableScan` in the plan and `PROCESS_LOCAL` locality in the task list. `unpersist()` frees it.

### 10.5 When is the cache actually used? Plan matching ⭐⭐

![Cache plan matching](assets/diagrams/46_cache_plan_match.png)
<sub>✏️ [edit](assets/diagrams/46_cache_plan_match.excalidraw)</sub>

Spark doesn't compare results; it compares **plans**. When you cache, Spark remembers the DataFrame's **analyzed logical plan**. A later query uses the cache only if that **exact plan appears inside the new query's analyzed plan**. The analyzed plan follows the order you wrote, so two queries that return the same rows can still look different to Spark:

```python
# Cached: select first, then filter
orders_df.select("order_id", "order_status").filter("order_status == 'CLOSED'").cache()

orders_df.select("order_id", "order_status").filter("order_status == 'CLOSED'").count()  # ✅ HIT: identical plan
orders_df.filter("order_status == 'CLOSED'").select("order_id", "order_status").count()  # ❌ MISS: filter-then-select is a different plan
orders_df.select("order_id").filter("order_status == 'CLOSED'").count()                  # ✅ HIT (see below)
```

Why the last one hits: `order_status` isn't in `select("order_id")`, so the analyzer quietly adds it to the projection to make the filter work. The plan becomes *project (order_id, order_status) → filter → keep order_id*, and its inner part is exactly the cached plan. My notes compare this to a **composite index** in a database: the query has to line up with the cached plan from the left. I checked a few variants on Spark 3.5:

| Query after caching `select(order_id, order_status).filter(status = CLOSED)` | Cache used? |
|---|---|
| Same code | ✅ |
| `select("order_id").filter(status = CLOSED)` (analyzer adds `order_status` back, same order) | ✅ |
| `filter(...)` first, then `select(...)` | ❌ |
| `select("order_status").filter(...)` (projection no longer matches) | ❌ |
| Same select but a different filter value, e.g. `order_id > 100` instead of `> 10` | ❌ |
| **`cached_df.filter("order_id > 100")`**, a query built **on the cached DataFrame variable** | ✅ always |

> ✅ **My notes have the key rule:** caching considers the **analyzed** logical plan, not the optimized one. The optimizer would push both filters down to the same place, but matching happens before optimization, so the order you wrote matters.

**The reliable pattern:** assign the cached DataFrame to a variable and build every later query **on that variable**:

```python
cached_df = orders_df.select("order_id", "order_status").filter("order_id > 10").cache()
cached_df.count()                                        # builds the cache
cached_df.filter("order_id > 100").count()               # ✅ always served from the cache
```

> 💡 **Predicate pushdown** is the optimizer moving filters as early as possible, ideally into the file scan, so Spark reads and processes fewer rows. It's why the optimized plans of the two orderings are identical, even though their analyzed plans (and therefore cache matching) differ.

> 🎤 **Interview explanation:** Spark reuses a cache by matching plans, not results. It stores the cached DataFrame's analyzed logical plan, and a new query hits the cache only if that plan appears inside the new query's analyzed plan. Because matching happens before optimization, select-then-filter and filter-then-select don't match even though they return the same rows. So I always assign the cached DataFrame to a variable and build later queries on it; then the cache is used every time.

### 10.6 Caching Spark tables with SQL

```sql
CACHE TABLE db.orders;           -- EAGER: scans and caches the whole table right now
CACHE LAZY TABLE db.orders;      -- lazy: cached by the next query that reads it
UNCACHE TABLE db.orders;         -- remove one table from the cache
CLEAR CACHE;                     -- remove everything cached in this session
```

From Python: `spark.sql("cache table db.orders")`, or `spark.catalog.cacheTable(...)`, `isCached(...)`, `uncacheTable(...)` and `clearCache()` (see [§9.4](#94-the-sparkcatalog-api-)).

| | DataFrame `cache()` / `persist()` | SQL `CACHE TABLE` |
|---|---|---|
| Default | **Lazy** | **Eager**, unless you add `LAZY` |
| First-run cost | Paid by the first action | Paid immediately when you run the command |

Class demo: `orders_df.write.format("csv").saveAsTable("db.orders1")` created a managed table, `CACHE TABLE` cached it eagerly, and later `count(*)`, `distinct` and `group by` queries all read from memory.

> 💡 `saveAsTable` wrote **9 files**, one per partition of the DataFrame (9 input partitions → 9 write tasks). A later `count(distinct ...)` on the table ran 9 + 200 tasks because of the shuffle (see [Spark Core §4.4](01_Spark_Core.md#44-worked-example-how-many-tasks-does-dfdistinctcount-run-)).

> 🎤 **Interview explanation:** For tables I use SQL: `CACHE TABLE` is eager, so it scans and caches the table immediately, while `CACHE LAZY TABLE` waits for the first query. `UNCACHE TABLE` removes one table and `CLEAR CACHE` removes everything in the session. The catalog API offers the same through `cacheTable`, `isCached`, `uncacheTable` and `clearCache`. The main difference from DataFrames is that DataFrame caching is lazy by default.

### 10.7 Stale caches: invalidation and `REFRESH TABLE` ⭐

![Cache invalidation](assets/diagrams/47_cache_invalidation.png)
<sub>✏️ [edit](assets/diagrams/47_cache_invalidation.excalidraw)</sub>

Three layers can disagree: the **files** in the backend, the **table** (its metadata, including the list of files), and the **cache**.

| Change | Does Spark notice? | What you do |
|---|---|---|
| Rows added through Spark: `INSERT INTO db.orders ...` | ✅ Yes. Spark **invalidates** the cache itself and the next query re-reads | Nothing |
| A file **added** to an external table's folder by hand (e.g. `hadoop fs -put`) | ❌ No. Queries keep returning the old cached result | `REFRESH TABLE db.orders_ext` |
| A file **deleted** from the folder by hand | ❌ No. A cached table serves stale data; an uncached one may fail with `FileNotFoundException` | `REFRESH TABLE db.orders_ext` |

Class demo (external CSV table over `/user/<me>/orders/`): `count(*)` = 1000 → cached → `INSERT` one row → 1001 (Spark noticed) → a 200-row file was added to the folder by hand → still 1001 → `REFRESH TABLE` → **1201**.

`REFRESH TABLE` (or `spark.catalog.refreshTable(...)`) invalidates the cached data **and** the table's metadata (its file list). It is itself **lazy**: the table stays marked as cached, and the next query re-reads the files and re-fills the cache.

> ⚠️ **Precision:** the course summary says "two refreshes" are needed (one for the table, one for the cache), and the class notebook ran both `spark.sql("refresh table ...")` and `spark.catalog.refreshTable(...)`. Those two commands are the **same operation**, and one call clears both the metadata and the cached data: I tested it on Spark 3.5 (a cached external table picked up a hand-added file after a single `REFRESH TABLE`, and stayed cached). If a count still looks stale, check the files actually landed in the table's location.

> 📘 **Book insight (Ch 10):** the book lists `REFRESH TABLE` as the way to refresh **all cached entries associated with a table**, including its metadata, which matters most for tables whose files are written by other tools. It also notes `MSCK REPAIR TABLE` for the related case of **new partition folders** created outside Spark.

> 🎤 **Interview explanation:** A cache can go stale because files, table metadata and cache are separate layers. If data changes through Spark, for example an INSERT, Spark invalidates the cache automatically. If files are added or deleted directly in storage, Spark doesn't know, so a cached table keeps serving old results. I run `REFRESH TABLE`, or `spark.catalog.refreshTable`, which invalidates both the metadata and the cached data; the cache is then rebuilt lazily on the next query.

### 10.8 `persist()` and `StorageLevel`'s five flags ⭐

`persist()` is the flexible version of `cache()`: you choose **where** data is stored (memory, disk or both), **how** (serialized or deserialized) and **how many copies**. A `StorageLevel` takes five arguments:

```python
from pyspark import StorageLevel     # or: from pyspark.storagelevel import StorageLevel

#                          useDisk useMemory useOffHeap deserialized replication
orders_df.persist(StorageLevel(True,  False,    False,     False,       1))   # = DISK_ONLY
orders_df.persist(StorageLevel(True,  False,    False,     False,       2))   # = DISK_ONLY_2
orders_df.persist(StorageLevel(True,  True,     False,     True,        1))   # = MEMORY_AND_DISK_DESER (the DataFrame default)
orders_df.persist(StorageLevel(True,  True,     False,     False,       1))   # = MEMORY_AND_DISK (serialized)
orders_df.persist(StorageLevel.DISK_ONLY)                                     # named constant
orders_df.unpersist()
```

| PySpark 3 constant | `(disk, memory, offHeap, deser, replicas)` | Use |
|---|---|---|
| `MEMORY_ONLY` | (F, T, F, F, 1) | RDD default; fastest if it fits |
| `MEMORY_AND_DISK` | (T, T, F, F, 1) | Memory first, spill to disk; serialized in memory |
| `MEMORY_AND_DISK_DESER` | (T, T, F, T, 1) | **DataFrame `cache()` default** |
| `DISK_ONLY` | (T, F, F, F, 1) | Memory is tight but recomputing is expensive |
| `OFF_HEAP` | (T, T, T, F, 1) | Outside the JVM heap; needs off-heap memory configured |
| `*_2`, `DISK_ONLY_3` | replicas = 2 or 3 | Copies on other executors: faster recovery if one dies |

**Off-heap memory** lives in the worker's physical RAM but **outside the executor JVM's heap**, so it isn't touched by garbage collection (see [Performance Tuning §3.2](03_Performance_Tuning.md#32-off-heap-memory-when-and-why-)). Class example: a 64 GB / 16-core worker with three 20 GB executors leaves about 4 GB that could serve as off-heap memory.

> ⚠️ **Correction (course summary and my notes):** several mappings differ in PySpark. Checked on PySpark 3.5:
> - `StorageLevel(True, True, False, True, 1)` is **`MEMORY_AND_DISK_DESER`**, not `MEMORY_AND_DISK`.
> - `StorageLevel(True, True, False, False, 1)` is PySpark's **`MEMORY_AND_DISK`**; there is **no `MEMORY_AND_DISK_SER` constant in PySpark 3** (the `_SER` names exist in Scala/Java only, and PySpark data is serialized anyway).
> - `DISK_ONLY` is `(True, False, False, False, 1)`; the summary's `(True, False, False, True, 1)` sets *deserialized* for disk, which disk ignores.

> 🎤 **Interview explanation:** `persist()` takes a `StorageLevel` with five settings: use disk, use memory, use off-heap, deserialized, and number of replicas. Common presets are `MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`, `OFF_HEAP` and the `_2` replicated versions. DataFrame `cache()` is memory-and-disk deserialized. In PySpark the `_SER` constants don't exist; Python data is serialized anyway. I pick disk-only when memory is tight but recomputing is expensive, and replication only when fast recovery matters.

### 10.9 When caching makes things slower

Caching can **hurt** performance:

1. **The first run is slower:** building the cache costs a full extra pass to store the data.
2. **Memory pressure:** cached data shares the executor's unified memory with execution (shuffles, joins, sorts). Cache too much and tasks spill to disk or the cache gets evicted (least recently used first).
3. **Parquet is already efficient.** A Parquet file is columnar, compressed and has statistics embedded. Spark can read only the columns a query needs (column pruning) and skip row groups with filters (predicate pushdown); `count()` can even be answered from metadata alone. The Week 7 FAQ example: an uncached `count()` on a 350 MB Parquet table scanned just **17.5 KB** of metadata, while building the cache scanned **269 MB**. Once cached, the data sits in memory in a much larger, uncompressed form, so you pay memory without gaining much over a well-laid-out Parquet read.
4. **Staleness:** a cache doesn't see files changed outside Spark until you refresh (see [§10.7](#107-stale-caches-invalidation-and-refresh-table-)).

Rule of thumb: cache **CSV/JSON-derived or expensive intermediate** DataFrames that are reused; think twice before caching a plain Parquet read. File formats are compared in [§5.2](#52-file-formats-at-a-glance).

> 📘 **Book insight (Ch 19):** caching is a trade-off, not a free speed-up: it costs memory and serialization effort, so the book recommends it for datasets you'll **access repeatedly** (interactive analysis, iterative ML) and warns that caching everything can make a job slower by crowding out execution memory.

> 🎤 **Interview explanation:** Caching isn't free. The first action is slower because it also writes the cache, cached data competes with execution memory and can cause spills or evictions, and a cache goes stale if files change outside Spark. It can also lose to Parquet, which already reads only the needed columns, skips data with statistics, and can answer `count()` from metadata. So I cache reused, expensive intermediate results, measure, and unpersist when done.

### 🎤 Interview explanation: the whole topic

> **Q: "How does caching work for DataFrames and Spark tables, and what can go wrong?"**
>
> "Spark recomputes everything from the source on each action, so I cache DataFrames that are reused, either raw data I query repeatedly or expensive intermediate results. For DataFrames the default is memory-and-disk, deserialized, and it's lazy: partitions are stored only when an action computes them, so `head()` might cache one partition and `count()` all of them. SQL `CACHE TABLE` is eager unless I say `LAZY`. A cache is reused only when the query's analyzed plan contains the cached plan, so I assign the cached DataFrame to a variable and build on it. Inserts through Spark invalidate the cache automatically, but files changed directly in storage need `REFRESH TABLE`. `persist()` lets me pick the storage level: disk, memory, off-heap, deserialized and replicas. And caching can hurt: memory pressure, a slower first run, and little gain over well-laid-out Parquet."

**Likely follow-ups**

- **Is `cache()` an action?**  
  No, it's lazy. The next action computes and stores the data. `CACHE TABLE` in SQL is eager by default.
- **Why didn't my query use the cache?**  
  Its analyzed plan doesn't contain the cached plan (different order of select/filter, different filter). Build queries on the cached DataFrame variable.
- **How do you confirm a cache is used?**  
  `InMemoryTableScan` in `explain()` or the SQL tab, the Storage tab entry, and `PROCESS_LOCAL` task locality.
- **What's the difference between `MEMORY_ONLY` and `MEMORY_AND_DISK`?**  
  With `MEMORY_ONLY`, partitions that don't fit are recomputed when needed; with `MEMORY_AND_DISK` they spill to local disk.
- **Files were added to an external table's folder. Why doesn't my count change?**  
  Spark didn't see the change; run `REFRESH TABLE`.

### ✅ Key takeaways
- Cache what's **reused**; never huge or single-use DataFrames.
- RDD `cache()` = memory only; DataFrame / table = memory + local disk, deserialized.
- Lazy for DataFrames (only touched partitions are cached); `CACHE TABLE` is eager unless `LAZY`.
- Cache hits require the cached **analyzed plan** inside the new query's plan → query the cached variable.
- Spark `INSERT` auto-invalidates; external file changes need `REFRESH TABLE` (one call is enough).
- `StorageLevel(disk, memory, offHeap, deserialized, replicas)`; no `_SER` constants in PySpark 3.

[⬆ Back to contents](#contents)

---

## 11. Aggregations: simple & grouping
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations"

**In one line:** an aggregation **combines many input rows into one output value**. Simple aggregations summarize the whole DataFrame into **one row**; grouping aggregations produce **one row per group**.

### 11.1 Three families of aggregation

![Aggregation types](assets/diagrams/49_aggregation_types.png)
<sub>✏️ [edit](assets/diagrams/49_aggregation_types.excalidraw)</sub>

| Family | Output rows | Example question | API |
|---|---|---|---|
| **Simple** | **1** row for the whole DataFrame | "How many orders, and the total quantity?" | `df.select(count("*"), sum("qty"))` |
| **Grouping** | **1 row per group** | "Total quantity per country and invoice?" | `df.groupBy("country").agg(...)` |
| **Windowing** | **Same number of rows** as the input, with a new column | "Running total per country, week by week?" | `func().over(Window...)`, see [§12](#12-window-functions) |

All three are covered here and in §12 with the course's two datasets: `order_data.csv` (columns `InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country`) and `windowdata.csv` (`country, weeknum, numinvoices, totalquantity, invoicevalue`).

> 🎤 **Interview explanation:** There are three kinds of aggregation. Simple aggregations collapse the whole DataFrame into one row, like a total count. Grouping aggregations return one row per group, using `groupBy` and `agg`. Window aggregations keep every input row and add a computed column, like a running total, using `over` with a window spec.

### 11.2 Simple aggregations, three ways ⭐

**Task:** count all rows, count distinct invoices, sum the quantity and average the unit price.

```python
from pyspark.sql.functions import count, countDistinct, sum, avg

# 1. Programmatic style (column functions)
orders_df.select(
    count("*").alias("row_count"),
    countDistinct("InvoiceNo").alias("unique_invoice"),
    sum("Quantity").alias("total_quantity"),
    avg("UnitPrice").alias("avg_price")
).show()

# 2. Column-expression style (SQL strings in selectExpr)
orders_df.selectExpr(
    "count(*) as row_count",
    "count(distinct InvoiceNo) as unique_invoice",
    "sum(Quantity) as total_quantity",
    "avg(UnitPrice) as avg_price"
).show()

# 3. Spark SQL style
orders_df.createOrReplaceTempView("orders")
spark.sql("""select count(*) as row_count, count(distinct InvoiceNo) as unique_invoice,
                    sum(Quantity) as total_quantity, avg(UnitPrice) as avg_price
             from orders""").show()
```

All three produce the **same plan** through Catalyst, so pick by readability. Use `.alias()` (or `as` in SQL), otherwise you get column names like `sum(Quantity)`.

> ⚠️ **The `sum` trap (Week 7 FAQ):** without `from pyspark.sql.functions import sum`, `sum` is **Python's built-in** `sum()`, which fails with `TypeError: unsupported operand type(s) for +: 'int' and 'str'`. The same happens with `max`, `min` and `round`. A common, safer habit is `from pyspark.sql import functions as F` and then `F.sum(...)`, which never collides with Python built-ins.

> 🎤 **Interview explanation:** A simple aggregation returns a single row for the whole DataFrame, such as count, count distinct, sum and average. I can write it with column functions inside `select`, with SQL strings in `selectExpr`, or as a Spark SQL query on a temp view. All three compile to the same plan. In practice I import functions as `F` so that `F.sum` never clashes with Python's built-in `sum`.

### 11.3 Grouping aggregations, three ways ⭐

**Task:** for each country and invoice, find the total quantity and the invoice value (quantity × unit price).

```python
from pyspark.sql.functions import sum, expr

# 1. Programmatic
summary_df = orders_df.groupBy("Country", "InvoiceNo") \
    .agg(sum("Quantity").alias("total_quantity"),
         sum(expr("Quantity * UnitPrice")).alias("invoice_value")) \
    .sort("InvoiceNo")

# 2. Column expressions inside agg
summary_df = orders_df.groupBy("Country", "InvoiceNo") \
    .agg(expr("sum(Quantity) as total_quantity"),
         expr("sum(Quantity * UnitPrice) as invoice_value")) \
    .sort("InvoiceNo")

# 3. Spark SQL
spark.sql("""select Country, InvoiceNo, sum(Quantity) as total_quantity,
                    sum(Quantity * UnitPrice) as invoice_value
             from orders group by Country, InvoiceNo order by InvoiceNo""")
```

```
+--------------+---------+--------------+------------------+
|       Country|InvoiceNo|total_quantity|     invoice_value|
+--------------+---------+--------------+------------------+
|United Kingdom|   536378|           242|192.78000000000003|
|United Kingdom|   536380|            24|              34.8|
|United Kingdom|   536387|          1440|           3193.92|
```

- `groupBy(...)` alone returns a `GroupedData` object, not a DataFrame. You must follow it with `agg(...)` or a shortcut like `.count()`, `.sum("x")`.
- Every column in the output must either be a **grouping column** or an **aggregate**. Selecting `Description` here would fail, because each group has many descriptions.
- Values like `192.78000000000003` are floating-point noise from `double`. Round for display (`round(..., 2)`) or use `decimal` types for money.

> 🎤 **Interview explanation:** A grouping aggregation uses `groupBy` on one or more columns, then `agg` with one or more aggregate expressions, and returns one row per group. `groupBy` on its own returns a GroupedData object, so `agg` or a shortcut like `count` is required. Every output column must be a grouping column or an aggregate. The same thing can be written with `expr` strings inside `agg` or as SQL `GROUP BY`; the plan is identical.

### 11.4 The aggregate function toolbox

| Function | Returns | Nulls |
|---|---|---|
| `count("*")` | Number of **rows** | Counts every row, nulls included |
| `count("col")` | Number of **non-null** values in `col` | Skips nulls |
| `countDistinct("col")` / `count(distinct col)` | Unique non-null values | Skips nulls |
| `approx_count_distinct("col")` | Estimated unique count, much cheaper on huge data | Skips nulls |
| `sum`, `avg` / `mean`, `min`, `max` | Usual statistics | Skip nulls; `avg` divides by non-null count |
| `collect_list("col")` | Array of all values (**keeps** duplicates) | Skips nulls |
| `collect_set("col")` | Array of **unique** values | Skips nulls |
| `first("col")` / `last("col")` | A value from the group | Which row is "first" isn't guaranteed without ordering |

Checked on a three-row example where one value is null: `count(*)` = 3, `count(v)` = 2.

> 📘 **Book insight (Ch 7):** beyond `groupBy`, the book covers **grouping sets**, **`rollup`** (subtotals along a hierarchy, e.g. date → country → grand total) and **`cube`** (subtotals for every combination of the grouping columns) for multi-level reports in a single query. It also recommends `approx_count_distinct` with a tolerated error (e.g. 0.1) when an exact distinct count over billions of rows isn't needed, because it's dramatically cheaper.

> 🎤 **Interview explanation:** The basics are count, sum, avg, min and max. `count(*)` counts rows, while `count(col)` and the other aggregates skip nulls. For uniqueness there's `countDistinct`, or `approx_count_distinct` on very large data. `collect_list` and `collect_set` gather values into an array, with or without duplicates. For multi-level subtotals I'd use `rollup` or `cube`.

### 11.5 Under the hood: partial aggregation and the shuffle

A `groupBy` is a **wide** transformation: all rows of a group must end up on the same executor. Spark does it in two steps:

1. **Partial aggregation (map side):** each task first aggregates **its own partition**, e.g. Germany = 1,795 + 1,852 → 3,647 for that partition, so only one small row per group per partition crosses the network.
2. **Shuffle + final aggregation:** partial results are shuffled by group key into `spark.sql.shuffle.partitions` partitions (200 by default) and merged into the final value.

In `explain()` this shows as `HashAggregate (partial)` → `Exchange hashpartitioning` → `HashAggregate (final)`. It's the DataFrame version of why [`reduceByKey` beats `groupByKey`](01_Spark_Core.md#55-reducebykey-vs-groupbykey-) for RDDs, and Spark does it for you automatically.

> 🎤 **Interview explanation:** `groupBy` is a wide transformation, but Spark keeps it efficient with partial aggregation: each task pre-aggregates its own partition, so only one small row per group per partition is shuffled, then the final aggregation merges them. In the physical plan you see a partial HashAggregate, an Exchange, then a final HashAggregate. It's the same idea as `reduceByKey` versus `groupByKey`, applied automatically.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you do aggregations in Spark, and what happens under the hood?"**
>
> "There are three kinds: simple aggregations that return one row for the whole DataFrame, grouping aggregations with `groupBy` and `agg` that return one row per group, and window aggregations that keep every row. I can write the first two with column functions, with `expr` or `selectExpr` strings, or in SQL; Catalyst gives the same plan. Aggregates skip nulls, except `count(*)`. `groupBy` is a wide transformation, but Spark does a partial aggregation on each partition before the shuffle, so only small partial results move, then merges them into the default 200 shuffle partitions. For huge distinct counts I use `approx_count_distinct`, and for subtotals `rollup` or `cube`."

**Likely follow-ups**

- **`count(*)` vs `count(col)`?**  
  `count(*)` counts rows; `count(col)` counts non-null values of that column.
- **Why does `sum` throw a TypeError?**  
  Python's built-in `sum` is being used; import it from `pyspark.sql.functions` (or use `F.sum`).
- **Is `groupBy().count()` an action?**  
  No, it's a transformation returning a DataFrame; `df.count()` is the action.
- **`collect_list` vs `collect_set`?**  
  List keeps duplicates; set keeps unique values.

### ✅ Key takeaways
- Simple → 1 row · Grouping → 1 row per group · Window → every row kept.
- Programmatic, `expr`/`selectExpr` and SQL styles produce the same plan; always `alias` aggregates.
- Import aggregate functions from `pyspark.sql.functions` (or use `F.`) to avoid Python built-ins.
- Aggregates skip nulls, except `count(*)`.
- `groupBy` = partial aggregate → shuffle (200 partitions) → final aggregate.

[⬆ Back to contents](#contents)

---

## 12. Window functions
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations" (window functions)

**In one line:** a window function computes a value for **each row** from a **group of related rows** (its window), **without collapsing** the rows the way `groupBy` does.

### 12.1 What a window function is

`groupBy` answers "what's the total per country?" with one row per country. A window function answers "**for each week**, what's the running total for its country?" and keeps every week's row.

Every window is defined by up to three things:

| Part | API | Question it answers | Required? |
|---|---|---|---|
| **Partition** | `partitionBy("country")` | Which rows belong together? | Optional (without it: one window over the whole DataFrame, which moves all data to one task) |
| **Order** | `orderBy("weeknum")` | In what order are rows inside the partition? | Required for ranking, `lead`/`lag` and running totals |
| **Frame** | `rowsBetween(start, end)` | Which rows around the current one count? | Optional, with a default (see [§12.4](#124-the-default-frame-trap-range-vs-rows-)) |

```python
from pyspark.sql import Window
from pyspark.sql.functions import sum, rank, dense_rank, row_number, lag, lead, desc
```

> 📘 **Book insight (Ch 7):** the book groups window functions into three kinds: **ranking functions** (`rank`, `dense_rank`, `row_number`, `percent_rank`, `ntile`), **analytic functions** (`lead`, `lag`, `first`, `last`) and **aggregate functions** (`sum`, `avg`, `min`, `max` used with `over`). It also stresses that a window, unlike a `groupBy`, gives every input row its own result.

> 🎤 **Interview explanation:** A window function calculates something for each row using a set of related rows, without collapsing them like `groupBy` does. You define the window with `partitionBy` for which rows belong together, `orderBy` for their order, and optionally a frame for which neighbouring rows count. There are ranking functions, analytic functions like `lead` and `lag`, and regular aggregates applied over the window.

### 12.2 Running total: the class example ⭐

![Window anatomy](assets/diagrams/50_window_anatomy.png)
<sub>✏️ [edit](assets/diagrams/50_window_anatomy.excalidraw)</sub>

```python
mywindow = Window.partitionBy("country") \
                 .orderBy("weeknum") \
                 .rowsBetween(Window.unboundedPreceding, Window.currentRow)

result_df = orders_df.withColumn("running_total", sum("invoicevalue").over(mywindow))
```

```
+-------+-------+------------+-------------+
|country|weeknum|invoicevalue|running_total|
+-------+-------+------------+-------------+
|Germany|     48|     3309.75|      3309.75|   ← week 48 only
|Germany|     49|     4521.39|      7831.14|   ← 48 + 49
|Germany|     50|     5065.79|     12896.93|   ← 48 + 49 + 50
|Germany|     51|     1665.91|     14562.84|   ← all four weeks
```

The frame `rowsBetween(Window.unboundedPreceding, Window.currentRow)` means "from the first row of the partition up to this row". Other useful frames:

| Frame | Meaning | Use |
|---|---|---|
| `rowsBetween(Window.unboundedPreceding, Window.currentRow)` | Start → current row | Running total |
| `rowsBetween(-2, Window.currentRow)` | The 2 previous rows + current | 3-week moving average |
| `rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)` | Whole partition | Partition total on every row |

> 🎤 **Interview explanation:** For a running total I partition by country, order by week number, and set the frame from unbounded preceding to the current row, then apply `sum("invoicevalue").over(window)` in `withColumn`. Each row gets the sum of all earlier weeks in its country plus its own. Changing the frame gives other calculations, like a moving average with `rowsBetween(-2, 0)`.

### 12.3 Partition-only windows: the group total on every row

Without `orderBy`, the window is simply the **whole partition**:

```python
res_window = Window.partitionBy("country")
orders_df.withColumn("total_invoice_value", sum("invoicevalue").over(res_window))
```

```
|Germany|     48|1600.0| 6800.0|
|Germany|     49|1800.0| 6800.0|    ← every Germany row shows the Germany total
```

This is the easy way to compute "percentage of the country total" per row (`invoicevalue / total_invoice_value`) without a `groupBy` followed by a join back.

> 🎤 **Interview explanation:** If I partition but don't order, the window is the whole partition, so `sum over partitionBy("country")` puts each country's total on every one of its rows. That's handy for share-of-total calculations without doing a `groupBy` and joining the result back.

### 12.4 The default frame trap: RANGE vs ROWS ⭐

If you **order** a window but **don't specify a frame**, Spark uses `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. **RANGE** works on **values**, not row positions: rows with the **same order value are peers** and get the **same** result.

Checked on Spark 3.5 with Germany ordered by `invoicevalue` (1600, 1600, 1800, 1800):

| invoicevalue | default frame (RANGE) | `rowsBetween(unboundedPreceding, currentRow)` |
|---|---|---|
| 1600 | **3200** | 1600 |
| 1600 | **3200** | 3200 |
| 1800 | **6800** | 5000 |
| 1800 | **6800** | 6800 |

The class example didn't hit this because `weeknum` is unique within a country. **Always write the frame explicitly** (`rowsBetween(...)`) for running totals.

> 🎤 **Interview explanation:** When a window has `orderBy` but no frame, Spark defaults to a RANGE frame from unbounded preceding to the current row. RANGE treats rows with equal ordering values as one group, so ties get the same running total and the numbers jump. For a true row-by-row running total I always specify `rowsBetween(Window.unboundedPreceding, Window.currentRow)`.

### 12.5 `rank`, `dense_rank`, `row_number` ⭐⭐

![Rank functions](assets/diagrams/51_rank_functions.png)
<sub>✏️ [edit](assets/diagrams/51_rank_functions.excalidraw)</sub>

The class example: students ranked by score.

| Student | Score | `rank()` | `dense_rank()` | `row_number()` |
|---|---|---|---|---|
| Ankur | 100 | 1 | 1 | 1 |
| Satish | 100 | 1 | 1 | 2 |
| Kapil | 100 | 1 | 1 | 3 |
| Kaushik | 99 | **4** | **2** | 4 |
| Ram | 99 | 4 | 2 | 5 |
| Rohit | 98 | **6** | **3** | 6 |

| Function | On ties | Gaps after ties? | Think of it as |
|---|---|---|---|
| `rank()` | Same rank | **Yes** (1, 1, 1, **4**) | Sports: three golds, so the next person is 4th |
| `dense_rank()` | Same rank | **No** (1, 1, 1, **2**) | Medal levels: gold, silver, bronze |
| `row_number()` | **Different** numbers (tie order is arbitrary) | n/a | A unique position: 1, 2, 3, … |

```python
mywindow = Window.partitionBy("country").orderBy(desc("invoicevalue"))
orders_df.withColumn("rank", rank().over(mywindow))
```

From `windowdatamodified.csv`, Germany has two weeks at 1800 and two at 1600: `rank` gives 1, 1, 3, 3; `row_number` gives 1, 2, 3, 4.

> 🎤 **Interview explanation:** All three number rows within a partition by an ordering. `rank` gives ties the same rank and skips numbers afterwards, so 1, 1, 1, 4. `dense_rank` gives ties the same rank without gaps, so 1, 1, 1, 2. `row_number` always gives unique numbers, so ties are broken arbitrarily unless I add a tie-breaker column to the `orderBy`.

### 12.6 Top-N per group with `row_number` ⭐

```python
w = Window.partitionBy("country").orderBy(desc("invoicevalue"))

top_week = orders_df.withColumn("rn", row_number().over(w)) \
                    .where("rn == 1") \
                    .drop("rn")
```

Change `rn == 1` to `rn <= 3` for the top 3 per country.

| Want | Use |
|---|---|
| Exactly **one** row per group (latest record, best week) | `row_number()`, and add a tie-breaker to `orderBy` so the result is repeatable |
| **All** rows tied for first place | `rank()` or `dense_rank()` with `== 1` |

This is also the answer to the [`dropDuplicates` limitation](#66-removing-duplicates-distinct-vs-dropduplicates-): to keep the **latest** row per key, use `row_number()` over `partitionBy(key).orderBy(desc("updated_at"))` and keep `rn == 1`. The Week 8 FAQ example: `ROW_NUMBER() OVER (PARTITION BY department ORDER BY hire_date)` with `rn = 1` gives the first hire in each department.

> 🎤 **Interview explanation:** For top-N per group I add `row_number()` over a window partitioned by the group and ordered by the metric descending, then filter `rn <= N` and drop the helper column. If I need every tied row I use `rank` or `dense_rank` instead. The same pattern is how I deduplicate to the latest record per key: order by timestamp descending and keep row number 1.

### 12.7 `lead` and `lag`: compare with the next or previous row ⭐

![Lead and lag](assets/diagrams/52_lead_lag.png)
<sub>✏️ [edit](assets/diagrams/52_lead_lag.excalidraw)</sub>

- `lag(col, n=1, default=None)`: value from the row **n before** the current row.
- `lead(col, n=1, default=None)`: value from the row **n after**.

```python
w = Window.partitionBy("country").orderBy("weeknum")

results_df = orders_df.withColumn("previous_week", lag("invoicevalue").over(w))
final_df   = results_df.withColumn("invoice_diff", expr("invoicevalue - previous_week"))
```

```
+-------+-------+------------+-------------+------------+
|country|weeknum|invoicevalue|previous_week|invoice_diff|
+-------+-------+------------+-------------+------------+
|Germany|     48|      1600.0|         null|        null|   ← no earlier week in Germany
|Germany|     49|      1800.0|       1600.0|       200.0|
|Germany|     50|      1800.0|       1800.0|         0.0|
|Germany|     51|      1600.0|       1800.0|      -200.0|
```

The first row of each partition has no previous row, so `lag` returns `null` (and so does the subtraction). Pass a default to avoid that: `lag("invoicevalue", 1, 0)`. `lead` behaves the same at the end of the partition.

> 🎤 **Interview explanation:** `lag` reads a value from a previous row and `lead` from a following row, within the same partition and order. The classic use is change over time, such as this week minus last week: partition by country, order by week, take `lag("invoicevalue")` and subtract. The first row of each partition gets null from `lag`, unless I pass a default value as the third argument.

### 🎤 Interview explanation: the whole topic

> **Q: "Explain window functions, with an example."**
>
> "A window function computes a value for every row from a related set of rows, without collapsing them like `groupBy`. I define the window with `partitionBy` for the groups, `orderBy` for the sequence, and a frame for which rows count. For example, a weekly running total per country is `sum('invoicevalue').over(Window.partitionBy('country').orderBy('weeknum').rowsBetween(Window.unboundedPreceding, Window.currentRow))`. I always set the frame explicitly, because the default RANGE frame gives tied rows the same total. For ranking, `rank` leaves gaps after ties, `dense_rank` doesn't, and `row_number` is always unique, which is what I use for top-N per group and keeping the latest record per key. `lead` and `lag` compare a row with the next or previous one, like week-over-week change."

**Likely follow-ups**

- **`rank` vs `dense_rank` vs `row_number`?**  
  Ties: same rank with gaps · same rank without gaps · unique numbers.
- **How do you get the latest record per customer?**  
  `row_number()` over `partitionBy("customer_id").orderBy(desc("updated_at"))`, keep `rn == 1`.
- **What does `lag` return for the first row?**  
  `null`, unless you pass a default.
- **Is a window function expensive?**  
  It shuffles by the partition columns and sorts within partitions. A window with no `partitionBy` puts all data in one partition, which is a performance risk on large data.

### ✅ Key takeaways
- Window = **partitionBy** (groups) + **orderBy** (sequence) + **frame** (which rows); rows are not collapsed.
- Running total: `rowsBetween(Window.unboundedPreceding, Window.currentRow)`; always state the frame (default RANGE groups ties).
- `rank` 1,1,1,4 · `dense_rank` 1,1,1,2 · `row_number` 1,2,3,4.
- Top-N / latest-per-key = `row_number()` + filter.
- `lag` = previous row, `lead` = next row; `null` at the partition edge unless you pass a default.

[⬆ Back to contents](#contents)

---

## 13. Case study: analysing server logs & pivot tables
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations" (pivot)

**In one line:** a full mini-project: turn **1 million raw log lines** into "how many log messages of each level per month", sort the months correctly, then reshape it into a **pivot table**.

### 13.1 Develop on sample data first

Raw data (`logdata1m.csv`, 1,000,000 lines, no header):

```
INFO,2015-8-8 20:49:22
WARN,2015-1-14 20:05:00
DEBUG,2017-7-1 12:55:02
```

**Step 1: prove the logic on a handful of hard-coded rows**, which is fast to run and easy to eyeball:

```python
from pyspark.sql.functions import to_timestamp

logs_data = [("DEBUG", "2014-6-22 21:30:49"), ("WARN", "2013-12-6 17:54:15"),
             ("ERROR", "2015-6-28 19:25:05"), ("INFO", "2017-12-21 18:34:18")]

log_df = spark.createDataFrame(logs_data).toDF("loglevel", "logtime")   # both strings
new_log_df = log_df.withColumn("logtime", to_timestamp("logtime"))       # string → timestamp
new_log_df.createOrReplaceTempView("serverlogs")
```

**Step 2: plug in the real file** with an explicit schema, so the timestamp is parsed while reading and no `to_timestamp` step is needed:

```python
log_df = spark.read.format("csv") \
    .schema("loglevel string, logtime timestamp") \
    .load("/public/trendytech/datasets/logdata1m.csv")
log_df.createOrReplaceTempView("serverlogs")
```

> 🎤 **Interview explanation:** I build the logic on a small hard-coded sample created with `createDataFrame`, where I can check every row by eye, convert strings to proper types like timestamps, and register a temp view. Once the query is right, I swap in the full dataset, ideally with an explicit schema so types are parsed while reading, and the same SQL runs unchanged.

### 13.2 Count per level per month, and sort months correctly ⭐

```python
spark.sql("""select loglevel, date_format(logtime, 'MMMM') as month, count(*) as total_occurrences
             from serverlogs
             group by loglevel, month""")
```

`date_format(logtime, 'MMMM')` gives the full month name (`January`), `'MMM'` the short name (`Jan`), `'MM'` a two-digit number (`01`) and `'M'` an unpadded number (`1`). 5 log levels × 12 months = **60 rows**.

**The problem:** `order by month` sorts names **alphabetically**: April, August, December… The class tried several fixes:

| Attempt | Result |
|---|---|
| Add `date_format(logtime, 'M') as month_num`, order by it | ❌ It's a **string**: 1, 10, 11, 12, 2, 3… |
| `int(date_format(logtime, 'M'))` | ✅ Numeric sort, but adds a column to `group by` |
| `date_format(logtime, 'MM')` | ✅ Zero-padded strings sort correctly: 01, 02 … 12 |
| `first(date_format(logtime, 'MM')) as month_num` without grouping by it, then `drop("month_num")` | ✅ Works, because every row in a month group has the same month number |

The tidiest version (Week 8 FAQ) needs no extra column: **order by an expression**, as long as it's also in `group by`:

```sql
select loglevel, date_format(logtime, 'MMMM') as month, count(*) as total_occurrences
from serverlogs
group by loglevel, date_format(logtime, 'MMMM'), date_format(logtime, 'MM')
order by date_format(logtime, 'MM')
```

> 🎤 **Interview explanation:** I group by log level and `date_format(logtime, 'MMMM')` and count. Sorting by the month name is alphabetical, so I sort by the month number instead: either a zero-padded `'MM'` string or an integer, because an unpadded string sorts 1, 10, 11, 12, 2. The cleanest way is to add the month number to the `group by` and use it in `order by` without selecting it.

### 13.3 Pivot tables: long to wide ⭐

![Pivot](assets/diagrams/53_pivot.png)
<sub>✏️ [edit](assets/diagrams/53_pivot.excalidraw)</sub>

A **pivot** turns the distinct values of one column into **separate columns**. The grouped result above is *long* (60 rows); the pivot is *wide* (5 rows × 12 month columns), which is how a person or a dashboard wants to read it.

```python
spark.sql("select loglevel, date_format(logtime, 'MMMM') as month from serverlogs") \
     .groupBy("loglevel") \
     .pivot("month") \
     .count() \
     .show()
```

```
+--------+-----+------+--------+--------+-------+-----+ ...
|loglevel|April|August|December|February|January| July| ...
+--------+-----+------+--------+--------+-------+-----+ ...
|   DEBUG|  ...|   ...|     ...|     ...|    ...|  ...|
```

The recipe is always **`groupBy(rows)` → `pivot(column whose values become columns)` → an aggregate** (`count()`, `sum("x")`, `agg(...)`). Combinations with no data show `null`.

Why pivot (Week 8 FAQ): side-by-side comparisons that are easy to read, the shape BI tools and Excel-style reports expect, and fixed per-row feature columns for machine learning.

> 🎤 **Interview explanation:** A pivot reshapes long data into wide data: the distinct values of one column become separate columns. In Spark it's `groupBy` for the row labels, `pivot` on the column whose values become headers, then an aggregate such as `count` or `sum`. For example, log level by month gives one row per level and twelve month columns, which is the shape reports and dashboards want.

### 13.4 Make pivots faster: pass the values explicitly ⭐

Without a value list, Spark must first run an **extra job** to find the distinct values of the pivot column, then run the real aggregation. Give the list and that job disappears; you also control the **column order**:

```python
month_list = ["January", "February", "March", "April", "May", "June", "July",
              "August", "September", "October", "November", "December"]

spark.sql("select loglevel, date_format(logtime, 'MMMM') as month from serverlogs") \
     .groupBy("loglevel").pivot("month", month_list).count()
```

Now the columns come out January → December instead of alphabetically. But the list must match the data **exactly**: in class, `'Jan'` in place of `'January'` produced a `Jan` column full of **nulls**, and the January data silently disappeared from the result. A value present in the data but missing from the list is dropped without warning.

> 💡 Spark also caps an unlisted pivot at 10,000 distinct values (`spark.sql.pivotMaxValues`), a safety net against pivoting a high-cardinality column like `customer_id` by mistake.

> 🎤 **Interview explanation:** If I don't give `pivot` a list of values, Spark runs an extra job to find the distinct values first. Passing the list explicitly skips that job and lets me control the column order, like January to December. The list must match the data exactly: a value that's misspelled becomes an all-null column, and values missing from the list are silently dropped.

### 🎤 Interview explanation: the whole topic

> **Q: "Walk me through analysing a large log file in Spark."**
>
> "I start with a small hard-coded sample to build and check the logic, converting the time string to a timestamp. Then I read the full file with an explicit schema such as `loglevel string, logtime timestamp`, register a temp view and aggregate: group by level and `date_format(logtime, 'MMMM')`, count. Month names sort alphabetically, so I order by the zero-padded month number `'MM'`, included in the group by. For a report I pivot: `groupBy('loglevel').pivot('month', month_list).count()`, giving one row per level with twelve month columns. Passing the month list skips an extra distinct-values job and fixes the column order, but the values must match the data exactly."

**Likely follow-ups**

- **What does `date_format(ts, 'MMMM')` return?**  
  The full month name; `'MM'` gives the zero-padded number, `'MMM'` the short name.
- **How do you sort months chronologically?**  
  Order by the `'MM'` number (or an integer month) rather than the name.
- **Why pass values to `pivot`?**  
  It avoids an extra job to compute distinct values and fixes the column order.
- **What's the opposite of a pivot?**  
  Unpivot (wide → long): `stack()` in SQL, or `DataFrame.unpivot()` / `melt()` in Spark 3.4+.

### ✅ Key takeaways
- Build logic on a small sample (`createDataFrame`), then run it on the full data with an explicit schema.
- `date_format`: `MMMM` = January, `MMM` = Jan, `MM` = 01, `M` = 1.
- Sort months by the zero-padded number, not the name.
- Pivot = `groupBy(rows).pivot(col, [values]).agg(...)`; explicit values = no extra job + chosen order, but must match exactly.

[⬆ Back to contents](#contents)

---

## 14. Writing data: DataFrameWriter, partitioning & bucketing
> **Course:** Week 9 · **Book:** Ch 9 "Data Sources" (save modes, partitioning, bucketing, managing file size), Ch 19 "Performance Tuning" (table partitioning, bucketing, number of files)

**In one line:** how you **write** data decides how fast everyone can **read** it later. Choose a good format, partition by columns people filter on, bucket by high-cardinality join or filter keys, and write a sensible number of files.

### 14.1 The Spark workflow and where data comes from

Every Spark job follows the same three steps: **read** into a DataFrame → **transform** → **write** to a target. You can't leave results on screen; something downstream needs them.

| Source type | Examples | How Spark gets the data |
|---|---|---|
| **Internal** (storage Spark reads natively) | HDFS, Amazon S3, Azure ADLS Gen2, Google Cloud Storage | Directly, with `spark.read` |
| **External** (systems with their own storage) | Oracle, MySQL, Cassandra, MongoDB, Snowflake | Needs a connector (e.g. JDBC) and connection settings |

Two ways to process external data:

1. **Ingest into the data lake first** (with tools like Azure Data Factory or Informatica, or a Spark JDBC job), then process the lake copy with Spark. This is the usual choice: the source database isn't hit by every query, and the data gets stored in an efficient format.
2. **Connect from Spark directly** (`spark.read.format("jdbc")...`). Simpler for small or one-off reads, but every run puts load on the source system.

> 🎤 **Interview explanation:** A Spark job reads data into a DataFrame, transforms it, and writes the result to a target. Internal sources like HDFS, S3, ADLS or GCS are read natively; external systems like MySQL, Oracle or MongoDB need a connector. For external data I usually ingest it into the lake first and process it there, so the source database isn't queried by every job; direct JDBC reads are fine for small or occasional loads.

### 14.2 The DataFrameWriter: formats and paths

```python
orders_df.write \
    .format("csv") \
    .mode("overwrite") \
    .option("path", "/user/itv006277/sparkwriterdemo1") \
    .save()                     # or .save("/user/itv006277/sparkwriterdemo1")
```

- `df.write` returns a **DataFrameWriter**, the writing counterpart of the `DataFrameReader` from [§5](#5-reading-data--defining-schemas).
- You give a **folder**, not a file name. Spark writes **one file per partition** into that folder (9 partitions → 9 `part-...` files) plus a `_SUCCESS` marker.
- With no `.format(...)`, Spark writes **Parquet**, its default (the class's `sparkwriterdemo2`).

| Format | Verdict | Why |
|---|---|---|
| **Parquet** | ✅ Best default for Spark | Columnar, compressed, schema embedded (read straight from the file footer, no inference) |
| **ORC** | ✅ Also very good | Columnar and compressed; popular with Hive |
| **CSV** | ⚠️ For exchanging data, not storage | Row-based text, no types, larger and slower to scan |
| **JSON** | ⚠️ Bulky | Repeats every column name in every record |
| **Avro** | Row-based, good for streaming and messaging | Needs the separate `spark-avro` package (e.g. `--packages org.apache.spark:spark-avro_2.12:<version>`) |

> 🎤 **Interview explanation:** `df.write` gives a DataFrameWriter where I set the format, save mode, options and a folder path. Spark writes one file per partition into that folder, plus a `_SUCCESS` marker. Without a format, Spark writes Parquet, which is the best choice for analytics because it's columnar, compressed and carries its schema. CSV and JSON are for interchange; Avro needs the extra spark-avro package.

### 14.3 Save modes ⭐

| Mode | If the folder already exists | If it doesn't |
|---|---|---|
| `errorIfExists` (**default**) | **Fails** with `PATH_ALREADY_EXISTS` | Writes |
| `overwrite` | Deletes the existing contents, then writes | Writes |
| `append` | **Adds** new files next to the existing ones | Writes |
| `ignore` | Does **nothing**, silently | Writes |

Checked on Spark 3.5 with a 3-partition DataFrame: `overwrite` → 3 files; `ignore` → still 3; `append` → 6; no mode → `AnalysisException: [PATH_ALREADY_EXISTS]`.

> 💡 `overwrite` on a partitioned folder deletes **every** partition by default. To replace only the partitions present in the new data, set `spark.sql.sources.partitionOverwriteMode=dynamic`.

> 🎤 **Interview explanation:** There are four save modes. The default, errorIfExists, fails if the target folder exists. Overwrite replaces it, append adds new files, and ignore silently does nothing. With partitioned data I switch `partitionOverwriteMode` to dynamic, so an overwrite replaces only the partitions being written rather than the whole table.

### 14.4 `partitionBy`: one folder per value ⭐⭐

![partitionBy layout](assets/diagrams/55_partitionby_layout.png)
<sub>✏️ [edit](assets/diagrams/55_partitionby_layout.excalidraw)</sub>

**Definition:** `partitionBy(col)` organizes the output into **one sub-folder per distinct value** of the column, so later queries that filter on that column can read only the matching folders.

```python
orders_df.write \
    .format("csv") \
    .mode("overwrite") \
    .partitionBy("order_status") \
    .option("path", "/user/itv006277/partition_demo_output1") \
    .save()
```

```
partition_demo_output1/
├── order_status=CLOSED/           part-00000.csv … part-00008.csv
├── order_status=COMPLETE/         part-00000.csv … part-00008.csv
├── … 9 folders, one per order status
```

**How many files?** In class: 9 distinct statuses → **9 folders**, and the DataFrame had 9 partitions → **9 files in every folder**. Every task writes one file into each folder whose value appears in its partition, so files per folder = the number of partitions containing that value (up to **partitions × values** files in total).

**The partition column leaves the data files.** Its value is stored in the folder name (`order_status=CLOSED`) instead. When you read the folder back, Spark adds it as a column again, at the **end** of the schema. I checked: a line inside a CLOSED file has only the other three columns, and the read schema ended with `order_status`.

Partitioning on **two levels** creates nested folders:

```python
customers_final_df.write.format("parquet").mode("overwrite") \
    .partitionBy("customer_state", "customer_city") \
    .option("path", "/user/itv006277/partition_demo_output2").save()
# customer_state=CA/customer_city=Los Angeles/…   (50 states → 50 top folders; a state with 20 cities → 20 sub-folders)
```

> 🎤 **Interview explanation:** `partitionBy` writes one sub-folder per distinct value of the chosen column, named `column=value`, and removes that column from the data files because the folder name holds it; Spark adds it back when reading. Each task writes a file into every folder its rows belong to, so the number of files per folder depends on the DataFrame's partitions, not on the number of values. You can partition on several columns to get nested folders, like state and then city.

### 14.5 Partition pruning ⭐⭐

![Partition pruning](assets/diagrams/56_partition_pruning.png)
<sub>✏️ [edit](assets/diagrams/56_partition_pruning.excalidraw)</sub>

**Definition:** **partition pruning** means Spark reads **only the folders that can match** a filter on a partition column and skips the rest, before any task opens a file.

| Query on the partitioned orders | Effect |
|---|---|
| `where order_status = 'CLOSED'` | Reads **1 of 9** folders |
| `where cust_id = 8827` | No pruning: `cust_id` isn't a partition column, so **all** folders are scanned |
| `where order_status = 'CLOSED' and cust_id = 8827` | Prunes to 1 folder, then filters `cust_id` inside it; the order of the conditions doesn't matter |

**You don't need the first-level key.** My notes cover this, and I tested it on Spark 3.5. With `partitionBy("state", "city")`, every leaf folder is registered as one partition carrying **all** its values (`state=OR, city=Portland`). For `where city = 'Portland'`, Catalyst turns the condition into a **partition filter** and checks it against every partition's values, so the plan shows `PartitionFilters: [city = Portland]` and Spark reads only `state=OR/city=Portland` and `state=ME/city=Portland`. Unlike a composite B-tree index in a database, there's no "leftmost key" rule, because nothing is walked from the top down.

Adding the first-level key still helps:
1. **Correctness:** a city name can exist in several states (Portland, OR and Portland, ME).
2. **Less metadata work:** without it, Spark checks the values of **every** partition. With thousands, that check (metastore lookup or file listing) becomes the slow part.

> 💡 You can see pruning in `df.explain()` (`PartitionFilters: [...]` in the `FileScan` line) and in the SQL tab of the Spark UI ("number of files read"). The Week 9 FAQ's example: filtering `customer_state = 'NY'` read **1 file**, because all NY rows had been written by one task into one file.

> 🎤 **Interview explanation:** Partition pruning means Spark reads only the folders whose partition values match the filter, which you see as `PartitionFilters` in the plan. Filtering on a non-partition column gets no pruning. With multi-level partitioning, a filter on the second key alone still prunes, because each partition carries its full set of values and Spark checks the filter against all of them; there's no leftmost-prefix rule like a B-tree index. Adding the first key still reduces the partitions to check and avoids ambiguous values.

### 14.6 Choosing partition columns

| ✅ Good partition column | ❌ Bad partition column |
|---|---|
| **Frequently filtered** by the people and jobs that read the data | Rarely filtered (you pay the layout cost for nothing) |
| **Low cardinality**: tens to a few thousand values (status, country, date) | **High cardinality** (customer_id, order_id): millions of tiny folders and files |
| Evenly distributed | Heavily skewed (one huge folder, many tiny ones) |

Too many partition values creates the **small-files problem** (see [Performance Tuning §5.5](03_Performance_Tuning.md#55-many-files-the-open-cost-decides-)): slow listings, NameNode pressure, inefficient reads. To avoid writing *tasks × values* files, repartition by the partition column first, so each value is handled by one task:

```python
df.repartition("order_status").write.partitionBy("order_status").parquet(path)
# checked on Spark 3.5: 3 files per folder → 1 file per folder
```

> 📘 **Book insight (Ch 9):** the book presents partitioning as the most important way to speed up reads in a data lake, because whole folders get skipped. It warns against partitioning on high-cardinality columns, since every write task can create a file in every partition and you end up with huge numbers of small files.

> 🎤 **Interview explanation:** I partition on columns that consumers filter on often and that have low to moderate cardinality, such as date, country or status. High-cardinality columns like customer ID create millions of tiny folders and files. Before writing I usually repartition by the partition column so each value is written by one task, giving one file per folder instead of tasks times values.

### 14.7 `bucketBy`: a fixed number of hash buckets ⭐⭐

![Bucketing](assets/diagrams/57_bucketing_hash.png)
<sub>✏️ [edit](assets/diagrams/57_bucketing_hash.excalidraw)</sub>

For **high-cardinality** columns like `customer_id`, partitioning would create far too many folders. **Bucketing** fixes the number of groups up front instead: each row goes into one of **N buckets** according to a **hash of the column**.

```python
customers_final_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .bucketBy(4, "customer_id") \
    .saveAsTable("itv006277_bucketingdb.customersnew")
```

| Point | Detail |
|---|---|
| Inputs | **Number of buckets** + **bucketing column(s)**, both fixed when writing |
| Placement | `bucket = pmod(hash(customer_id), 4)`: the same value always lands in the same bucket |
| Lookup | A query for one value only needs that value's bucket |
| Must use | `saveAsTable(...)`: the bucket spec is stored in the **catalog**. `save()` fails: *"'save' does not support bucketBy right now"* |
| Files | Each write task writes up to one file per bucket. Checked: 3 partitions × 4 buckets = **12 files**; the class's 2 GB example: 16 partitions × 4 buckets = **64 files** |
| `sortBy(col)` | Also sorts rows **within** each bucket, which helps joins and range filters on that column (Week 9 FAQ) |

**Why a hash table is fast** (Week 9 FAQ): a normal list is searched item by item. A hash function turns the key straight into a slot number, so you jump directly to where the value must be. Bucketing applies the same idea to files: the hash tells Spark which bucket file holds a key.

> ⚠️ **Correction (course notes and my notes):** both describe the hash as plain modulo (`9 % 4 = 1`, so record 9 is in bucket 1). Spark uses a **Murmur3 hash, then modulo**: `pmod(hash(col), numBuckets)`. I checked on Spark 3.5: id **9** → bucket 1 (matches by coincidence), but id **10** → bucket **1**, not 10 % 4 = 2. Modulo is the right intuition; the exact bucket isn't predictable by hand.

> ⚠️ **Correction (Week 9 FAQ Q9, and the course summary):** they say bucketing requires a **managed** table. The real requirement is **`saveAsTable`**, so the bucket spec can live in the catalog; the table can be **external**. I wrote `bucketBy(4, …).option("path", …).saveAsTable(...)` on Spark 3.5 and `DESCRIBE EXTENDED` showed `Type: EXTERNAL, Num Buckets: 4`. The FAQ's own Q4 example uses `.option("path", "orders201").saveAsTable(...)`, which is an external table. (The book, written for Spark 2.x, also says "Spark-managed tables" only.)

> 🎤 **Interview explanation:** Bucketing splits data into a fixed number of buckets using a hash of a column, `pmod(murmur3(col), N)`, so the same key always lands in the same bucket file. It suits high-cardinality columns like customer ID where partitioning would create millions of folders. It needs `saveAsTable` so the bucket spec is stored in the catalog, though the table can be external. Each write task writes a file per bucket, so I control the input partitions, and `sortBy` can sort within buckets.

### 14.8 What bucketing buys you: joins and bucket pruning ⭐

![Bucketed join](assets/diagrams/58_bucketed_join.png)
<sub>✏️ [edit](assets/diagrams/58_bucketed_join.excalidraw)</sub>

**1. Joins without a shuffle (the big win).** A join normally shuffles both tables so matching keys meet in the same task. If **both** tables are bucketed on the join key with the **same number of buckets**, matching keys are already in buckets with the same number, so Spark joins bucket 0 with bucket 0, bucket 1 with bucket 1, and so on. **No shuffle.** Checked on Spark 3.5 with broadcast joins switched off: two tables bucketed 4 ways on `order_id` joined with **no `Exchange`**; joining one bucketed and one plain table needed **1 `Exchange`**. For tables joined over and over (facts and dimensions on the same key), you pay the shuffle **once**, at write time.

**2. Bucket pruning (skipping data).** For `where customer_id = 10`, Spark can read only the bucket that `10` hashes to, which the plan shows as `SelectedBucketsCount: 1 out of 4`.

> ⚠️ **Correction / version note (course summary):** the summary says the `customer_id = 10` query "results in significant performance gains as only one file will be scanned". On **Spark 3.1+ with default settings**, a plain filter query doesn't get this: `spark.sql.sources.bucketing.autoBucketedScan.enabled` (default `true`) switches the bucketed scan off when the query has no join or aggregation that benefits from it. On Spark 3.5 the plan showed `Bucketed: false (disabled by query planner)`; only after setting that property to `false` did it show `SelectedBucketsCount: 1 out of 4`. Bucketing's reliable benefit today is **joins and aggregations**; check `explain()` before counting on pruning for filters.

> 📘 **Book insight (Ch 9 and Ch 19):** the book describes bucketing as a way to **co-locate** data that will be joined or aggregated together, so Spark can avoid expensive shuffles, and suggests it for high-cardinality columns where partitioning would create too many folders. Both tables need compatible bucketing (same column, same bucket count) for a shuffle-free join.

> 🎤 **Interview explanation:** Bucketing's main benefit is shuffle-free joins: if both tables are bucketed on the join key with the same number of buckets, Spark joins bucket to bucket without an Exchange, which I've confirmed in the plan. It can also prune buckets for equality filters, but since Spark 3.1 auto bucketed scan disables the bucketed scan for simple filter queries, so I verify it in `explain()` rather than assume it. Bucketing pays off for large tables that are repeatedly joined or aggregated on the same key.

### 14.9 Partitioning + bucketing together

![Partitioning and bucketing](assets/diagrams/59_partition_bucket.png)
<sub>✏️ [edit](assets/diagrams/59_partition_bucket.excalidraw)</sub>

```python
orders_df.write.format("parquet").mode("overwrite") \
    .partitionBy("order_status") \
    .bucketBy(4, "order_id") \
    .saveAsTable("db.orders_part_bucket")
# order_status=CLOSED/   bucket files 00000 … 00003 (per write task)
# order_status=COMPLETE/ …
```

Two levels of skipping: **partition folders** for the low-cardinality filter column (`order_status`), and **bucket files** inside each folder for the high-cardinality key (`order_id`).

The layout is always **folders first, then files**: partitioning creates folders, bucketing creates files, and files can go inside folders but not the other way round. That's what the course means by "bucketing followed by partitioning isn't possible". In code, the order in which you call `partitionBy` and `bucketBy` doesn't matter.

> 🎤 **Interview explanation:** Partitioning and bucketing combine well: partition by a low-cardinality filter column so whole folders are skipped, and bucket by a high-cardinality key so each folder holds a fixed number of bucket files that help joins. Partitions are always folders and buckets are files inside them, which is why the layout is partition first, then bucket, however the methods are ordered in code.

### 14.10 Controlling the number and size of output files ⭐

Spark writes **one file per partition** (per folder, if partitioned). So the DataFrame's partitions right before the write decide the files:

```python
df.repartition(5).write.parquet(path)                       # 5 evenly sized files (shuffle)
df.coalesce(5).write.parquet(path)                          # merge without a shuffle, but sizes may be uneven
df.repartition("state").write.partitionBy("state")...       # ~1 file per partition folder
df.write.option("maxRecordsPerFile", 1_000_000).parquet(path)   # cap rows per file
```

**Choosing the count (Week 9 FAQ Q8):** aim for **~128 MB per file** (128 MB–1 GB is fine).
1. Estimate the size on disk: write once to a temp path and check with `hadoop fs -du -h /tmp/test_output`; that's the real compressed size.
2. `num_files = ceil(total size / 128 MB)`, e.g. 640 MB → **5**.
3. `df.repartition(5).write...`, then check the file sizes and adjust. Compression, Parquet row-group size (`parquet.block.size`, 128 MB by default) and skew all move the result.

Why ~128 MB: much smaller files cause the small-files problem; much bigger ones give fewer splits and less parallelism for the next reader.

> 📘 **Book insight (Ch 9, "Managing File Size"):** the book calls managing file size a key part of writing data: too many small files hurt metadata handling and reads, very large files hurt parallelism. It points to `maxRecordsPerFile` as the simplest way to cap file size from the writer.

> 🎤 **Interview explanation:** Spark writes one file per partition, or per partition folder, so I control output files by repartitioning before the write. I estimate the dataset's size on disk, divide by about 128 MB to get the file count, `repartition(n)` and check the actual sizes afterwards. For partitioned writes I repartition by the partition column, and `maxRecordsPerFile` caps very large files. The goal is files big enough to avoid the small-files problem but small enough to keep reads parallel.

### 🎤 Interview explanation: the whole topic

> **Q: "How do you write data in Spark so that it's fast to read later?"**
>
> "I write with the DataFrameWriter: Parquet by default, a deliberate save mode, and a folder path. If consumers filter on a low-cardinality column such as date or status, I `partitionBy` it, so each value gets a folder and queries prune to the folders they need, even when filtering on a second-level key alone. For high-cardinality keys that are joined repeatedly, I `bucketBy` a fixed number of buckets with `saveAsTable`; tables bucketed the same way on the join key join without a shuffle, though bucket pruning for plain filters is disabled by default in Spark 3.1+. Finally I control file counts by repartitioning before the write, aiming for around 128 MB per file and one file per partition folder, to avoid the small-files problem."

**Likely follow-ups**

- **Partitioning vs bucketing?**  
  Partitioning = folders per value, for low-cardinality filter columns (pruning). Bucketing = a fixed number of hash files, for high-cardinality join keys (shuffle-free joins).
- **Why does each partition folder have 9 files?**  
  Each of the DataFrame's 9 partitions writes its rows for that value into its own file. Repartition by the partition column for one file per folder.
- **Does bucketing need a managed table?**  
  It needs `saveAsTable` (the bucket spec lives in the catalog); the table can be external with `option("path", ...)`.
- **What's the default save mode?**  
  `errorIfExists`.

### ✅ Key takeaways
- Write = format (Parquet by default) + mode (default `errorIfExists`) + folder; one file per partition.
- `partitionBy`: folders per value, partition column moved into the folder name; prune by any partition key; low cardinality + frequent filters.
- `bucketBy`: `pmod(murmur3(col), N)` buckets via `saveAsTable` (managed or external); shuffle-free joins; filter pruning is off by default in Spark 3.1+.
- Partition → folders, bucket → files inside them.
- Control output files with `repartition` / `coalesce` / `maxRecordsPerFile`; aim for ~128 MB files.

[⬆ Back to contents](#contents)
