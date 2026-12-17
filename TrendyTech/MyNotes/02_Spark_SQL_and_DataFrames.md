# 02 · Spark SQL & DataFrames: the Structured APIs

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

The higher-level APIs you'll use in almost every real Spark job: what DataFrames, Spark SQL and Datasets are, why they're faster than RDDs, how SparkSessions work, every way to create a DataFrame, how to read data with the right schema (nested data, dates, read modes), everyday column transformations, and how temp views, global temp views, managed tables and external tables work.

## Contents

- [1. Higher-Level APIs: why structure matters](#1-higher-level-apis-why-structure-matters)
- [2. RDD vs DataFrame vs Dataset](#2-rdd-vs-dataframe-vs-dataset)
- [3. SparkSession & SparkConf](#3-sparksession--sparkconf)
- [4. Creating DataFrames: every method and when to use it](#4-creating-dataframes-every-method-and-when-to-use-it)
- [5. Reading Data & Defining Schemas](#5-reading-data--defining-schemas)
- [6. Working with DataFrames](#6-working-with-dataframes)
- [7. DataFrames ↔ Spark SQL](#7-dataframes--spark-sql)
- [8. Spark Tables: databases, managed & external tables](#8-spark-tables-databases-managed--external-tables)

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
> **Course:** Weeks 5–6 · **Book:** Ch 5 "Basic Structured Operations", Ch 9 (writing data)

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
- **Which row survives is not guaranteed.** When you need a specific one (e.g. the latest record per key), use a window function with `row_number()` ordered by a timestamp instead.

> 🎤 **Interview explanation:** `distinct()` removes rows that are identical across all columns, and `dropDuplicates()` without arguments does the same. Its real value is `dropDuplicates(["key_cols"])`, which keeps one row per key while retaining every column. Both shuffle data, and which duplicate survives is arbitrary, so when I need a specific record, like the latest per customer, I use `row_number()` over a window ordered by timestamp.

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

### ✅ Key takeaways
- Load → lazy transformations → action/write.
- `groupBy().count()` = transformation; `df.count()` = action.
- Set save modes explicitly; prefer built-in column functions.
- `withColumn` adds or replaces · `withColumnRenamed` renames · `drop` removes · `toDF` renames all.
- `select` + `expr()` ≡ `selectExpr`; `expr` brings SQL syntax into any Column API.
- `distinct()` = all columns; `dropDuplicates([keys])` = per key; the surviving row is arbitrary.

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
