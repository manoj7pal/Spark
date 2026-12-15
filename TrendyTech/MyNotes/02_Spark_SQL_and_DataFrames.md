# 02 · Spark SQL & DataFrames: the Structured APIs

> [📒 Index](README.md) · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

The higher-level APIs you'll use in almost every real Spark job: what DataFrames, Spark SQL and Datasets are, why they're faster than RDDs, how to read data with the right schema, and how temporary views, managed tables and external tables work.

## Contents

- [1. Higher-Level APIs: why structure matters](#1-higher-level-apis-why-structure-matters)
- [2. RDD vs DataFrame vs Dataset](#2-rdd-vs-dataframe-vs-dataset)
- [3. SparkSession & SparkConf](#3-sparksession--sparkconf)
- [4. Reading Data & Defining Schemas](#4-reading-data--defining-schemas)
- [5. Working with DataFrames](#5-working-with-dataframes)
- [6. DataFrames ↔ Spark SQL](#6-dataframes--spark-sql)
- [7. Spark Tables: databases, managed & external tables](#7-spark-tables-databases-managed--external-tables)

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
> **Course:** Week 5 · **Book:** Ch 2 (The SparkSession), Ch 15–16 (configuring applications) · See also [Spark Core §3.2](01_Spark_Core.md#32-entry-point-sparksession-vs-sparkcontext)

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

### ✅ Key takeaways
- SparkSession = one entry point for everything; SparkContext lives inside it.
- `getOrCreate()` reuses the active session.
- Hive support + warehouse dir = persistent tables.

[⬆ Back to contents](#contents)

---

## 4. Reading Data & Defining Schemas
> **Course:** Week 5 · **Book:** Ch 9 "Data Sources", Ch 5 "Basic Structured Operations" (schemas)

**In one line:** read with `spark.read` (the standard `format().option().load()` form or a shortcut), and give Spark the schema yourself instead of letting it guess.

### 4.1 The DataFrameReader: standard form vs shortcuts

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

> 📘 **Book insight (Ch 9), read modes:** for malformed records you can choose `mode`: **`permissive`** (default; bad fields become `null`, the raw line can go to a `_corrupt_record` column), **`dropMalformed`** (skip bad rows) or **`failFast`** (stop at the first bad row). `failFast` is a good choice in production pipelines where bad data must not slip through silently.

> 🎤 **Interview explanation:** Spark reads data through the **DataFrameReader**, `spark.read`. The general form is `format(...)`, `option(...)` and `load(path)`, which works for any source. There are shortcuts like `spark.read.csv`, `.json`, `.parquet`, `.orc`, `.jdbc` and `.table`. I also set a read **mode**: permissive by default, or `failFast` when bad records should stop the job.

### 4.2 File formats at a glance

| Format | Layout | Schema | Notes |
|---|---|---|---|
| **CSV** | Row-based text | None (header gives names only) | Universal but slow; needs an explicit schema |
| **JSON** | Row-based text | Self-describing (keys), types inferred | Good for semi-structured / nested data |
| **Parquet** | **Columnar**, binary, compressed | **Embedded** in the file | Spark's **default** format; best for analytics |
| **ORC** | **Columnar**, binary, compressed | Embedded | Popular in the Hive ecosystem |

> 💡 Columnar formats store each column together, so a query that needs 3 of 50 columns reads only those 3 (column pruning), and similar values compress very well. That's why Parquet works so well with Spark.

> 🎤 **Interview explanation:** CSV and JSON are row-based text formats: easy to produce, but slow to scan, and CSV carries no types. **Parquet** and ORC are **columnar**, compressed binary formats with the **schema embedded**, so Spark reads only the columns it needs and skips schema inference. Parquet is Spark's default and my choice for analytical storage.

### 4.3 Three ways to get a schema ⭐

![Schema options](assets/diagrams/33_schema_options.png)
<sub>✏️ [edit](assets/diagrams/33_schema_options.excalidraw)</sub>

| Option | How | When |
|---|---|---|
| **Infer** | `inferSchema=true`: Spark samples the data | Quick exploration only |
| **Implicit** | The file carries its own schema (Parquet, ORC, Avro) | Whenever you can choose the format |
| **Explicit** | You define it: `StructType` or a **DDL string** | CSV/JSON in production |

> 🎤 **Interview explanation:** A DataFrame can get its schema three ways. **Inferred**, where Spark scans a sample of the data and guesses the types. **Implicit**, where self-describing formats like Parquet, ORC or Avro store the schema in the file. Or **explicit**, where I define it myself with a StructType or a DDL string. In production I use implicit or explicit schemas and avoid inference.

### 4.4 Explicit schema: StructType and DDL strings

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

### 4.5 Why avoid `inferSchema` (and why reading starts jobs) ⭐

**Problems with `inferSchema`:**
1. **Extra cost:** Spark must **scan the data** (or a sample) just to guess types, which is expensive on large files.
2. **Wrong guesses:** e.g. dates read as strings, or IDs as integers that later overflow.
3. **Schema drift:** a new file can infer differently, which makes pipelines unpredictable.

> ⚠️ **Precision:** my notes say "`spark.read` is an action, and `inferSchema` is also an action, so 2 jobs". Strictly speaking, reading is **lazy** (it returns a DataFrame and isn't an action). But to **build the schema**, Spark launches small **jobs** at read time: one to read the header line, and another to scan the data when `inferSchema=true`. That's why you see jobs in the Spark UI before calling any action. An explicit schema removes them.

> 🎤 **Interview explanation:** `inferSchema` makes Spark scan the data just to guess column types. That's an extra job that's costly on big files, the guesses can be wrong, and they can change from file to file. Reading is lazy in principle, but schema discovery triggers jobs right at read time. With an explicit schema or Parquet those jobs disappear and the types are guaranteed.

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

### ✅ Key takeaways
- `spark.read.format().option().load()` or shortcuts.
- Prefer **Parquet/ORC** (implicit schema) or an **explicit** schema. Avoid `inferSchema`.
- Read modes: permissive (default) · dropMalformed · failFast.

[⬆ Back to contents](#contents)

---

## 5. Working with DataFrames
> **Course:** Week 5 · **Book:** Ch 5 "Basic Structured Operations", Ch 9 (writing data)

**In one line:** load → transform (lazy) → write (action). Knowing which DataFrame methods are **transformations**, **actions** or **utilities** tells you when work actually happens.

### 5.1 The three-step pattern, including writing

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

### 5.2 Transformations, actions and utility functions ⭐

| Category | Methods | Triggers a job? |
|---|---|---|
| **Transformations** (lazy) | `select`, `filter` / `where`, `withColumn`, `withColumnRenamed`, `groupBy().count()`, `orderBy` / `sort`, `distinct`, `join`, `limit` | No |
| **Actions** | `show`, `count`, `collect`, `take`, `head`, `tail`, `write…save` | **Yes** |
| **Utility functions** | `printSchema`, `cache` / `persist`, `createOrReplaceTempView`, `explain` | No (`cache` is lazy; it marks the DataFrame) |

> ⚠️ **The two `count`s:** `df.groupBy("order_status").count()` is a **transformation**: it returns a new DataFrame with a count column, so processing stays distributed. `df.count()` is an **action**: it returns one number to the driver.

> 🎤 **Interview explanation:** DataFrame methods fall into three groups. **Transformations** like select, filter, withColumn, groupBy, join and orderBy are lazy and return a new DataFrame. **Actions** like show, count, collect, take and write trigger a job. **Utility functions** like printSchema, cache or createOrReplaceTempView don't run a job by themselves. A classic trick question is `count`: after `groupBy` it's a transformation, but `df.count()` on its own is an action.

### 5.3 Common column operations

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

### ✅ Key takeaways
- Load → lazy transformations → action/write.
- `groupBy().count()` = transformation; `df.count()` = action.
- Set save modes explicitly; prefer built-in column functions.

[⬆ Back to contents](#contents)

---

## 6. DataFrames ↔ Spark SQL
> **Course:** Week 5 · **Book:** Ch 10 "Spark SQL"

**In one line:** you can switch freely between the DataFrame API and SQL. A **temp view** turns a DataFrame into something SQL can query, and `spark.sql()` returns a DataFrame.

### 6.1 DataFrame → view: the temp-view family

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

### 6.2 Table / view → DataFrame

```python
ordersdf = spark.read.table("orders")      # or spark.table("orders")
result_df = spark.sql("select order_status, count(*) from orders group by order_status")   # also a DataFrame
```

Converting a table to a DataFrame **doesn't move or delete** the table. A permanent table stays in the metastore; a temp view stays until the session ends.

> 🎤 **Interview explanation:** Going the other way is just as easy: `spark.read.table` or `spark.table` gives me a DataFrame over a table or view, and every `spark.sql()` query already returns a DataFrame. The underlying table isn't affected, so I can mix SQL and DataFrame code in the same pipeline.

### 6.3 Same question, two syntaxes ⭐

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

### ✅ Key takeaways
- `createOrReplaceTempView` ⇄ `spark.read.table` / `spark.sql`.
- Temp view = session scope · global temp view = application scope (`global_temp.`) · table = persistent.
- SQL and DataFrame API → same plan, same speed.

[⬆ Back to contents](#contents)

---

## 7. Spark Tables: databases, managed & external tables
> **Course:** Week 5 · **Book:** Ch 10 "Spark SQL" (databases, managed vs unmanaged tables)

**In one line:** a **managed** table means Spark owns the data *and* metadata, so `DROP` deletes both. An **external** table means Spark owns only the metadata, so `DROP` leaves the data alone.

### 7.1 Databases, the metastore and the warehouse directory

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

### 7.2 Managed tables

```python
spark.sql("""create table itv006277_retail.orders
             (order_id int, order_date string, customer_id int, order_status string)""")
spark.sql("insert into itv006277_retail.orders select * from orders")   # load from the temp view
```

- Data is stored in the warehouse: `.../warehouse/itv006277_retail.db/orders/`.
- **`DROP TABLE` deletes the metadata *and* the data files.**
- `df.write.saveAsTable("db.table")` and `CREATE TABLE ... AS SELECT` (CTAS) also create **managed** tables by default.

> 🎤 **Interview explanation:** With a **managed** table, Spark owns both the metadata and the data. The files are written into the warehouse directory, and dropping the table deletes both. `saveAsTable` and CTAS create managed tables by default. I use them when one team or pipeline exclusively owns the data's lifecycle.

### 7.3 External tables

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

### 7.4 Managed vs External, and DML support ⭐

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
