# 04 · Reading & Writing Data

> [📒 Index](README.md) · ← [03 · DataFrames & Spark SQL](03_DataFrames_and_Spark_SQL.md) · [05 · Transforming Data](05_Transforming_Data.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Getting data in and out: file formats, schemas (inferred, implicit, explicit, nested), dates and read modes when reading; save modes, `partitionBy`, partition pruning, `bucketBy` and output file sizes when writing.

## Contents

- [1. Reading Data & Defining Schemas](#1-reading-data--defining-schemas)
- [2. Writing data: DataFrameWriter, partitioning & bucketing](#2-writing-data-dataframewriter-partitioning--bucketing)

---

## 1. Reading Data & Defining Schemas
> **Course:** Weeks 5–6 · **Book:** Ch 9 "Data Sources", Ch 5 (schemas), Ch 6 (dates, complex types)

**In one line:** read with `spark.read` (the standard `format().option().load()` form or a shortcut), and give Spark the schema yourself instead of letting it guess.

### 1.1 The DataFrameReader: standard form vs shortcuts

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

> 📘 **Book insight (Ch 9), read modes:** for malformed records you can choose `mode`: **`permissive`** (default; bad fields become `null`, the raw line can go to a `_corrupt_record` column), **`dropMalformed`** (skip bad rows) or **`failFast`** (stop at the first bad row). `failFast` is a good choice in production pipelines where bad data must not slip through silently. Full details with examples in [§1.9](#19-read-modes-permissive-dropmalformed-failfast-).

> 🎤 **Interview explanation:** Spark reads data through the **DataFrameReader**, `spark.read`. The general form is `format(...)`, `option(...)` and `load(path)`, which works for any source. There are shortcuts like `spark.read.csv`, `.json`, `.parquet`, `.orc`, `.jdbc` and `.table`. I also set a read **mode**: permissive by default, or `failFast` when bad records should stop the job.

### 1.2 File formats at a glance

| Format | Layout | Schema | Notes |
|---|---|---|---|
| **CSV** | Row-based text | None (header gives names only) | Universal but slow; needs an explicit schema |
| **JSON** | Row-based text | Self-describing (keys), types inferred | Good for semi-structured / nested data |
| **Parquet** | **Columnar**, binary, compressed | **Embedded** in the file | Spark's **default** format; best for analytics |
| **ORC** | **Columnar**, binary, compressed | Embedded | Popular in the Hive ecosystem |

> 💡 Columnar formats store each column together, so a query that needs 3 of 50 columns reads only those 3 (column pruning), and similar values compress very well. That's why Parquet works so well with Spark.

> 🎤 **Interview explanation:** CSV and JSON are row-based text formats: easy to produce, but slow to scan, and CSV carries no types. **Parquet** and ORC are **columnar**, compressed binary formats with the **schema embedded**, so Spark reads only the columns it needs and skips schema inference. Parquet is Spark's default and my choice for analytical storage.

### 1.3 Three ways to get a schema ⭐

![Schema options](assets/diagrams/33_schema_options.png)
<sub>✏️ [edit](assets/diagrams/33_schema_options.excalidraw)</sub>

| Option | How | When |
|---|---|---|
| **Infer** | `inferSchema=true`: Spark samples the data | Quick exploration only |
| **Implicit** | The file carries its own schema (Parquet, ORC, Avro) | Whenever you can choose the format |
| **Explicit** | You define it: `StructType` or a **DDL string** | CSV/JSON in production |

> 🎤 **Interview explanation:** A DataFrame can get its schema three ways. **Inferred**, where Spark scans a sample of the data and guesses the types. **Implicit**, where self-describing formats like Parquet, ORC or Avro store the schema in the file. Or **explicit**, where I define it myself with a StructType or a DDL string. In production I use implicit or explicit schemas and avoid inference.

### 1.4 Explicit schema: StructType and DDL strings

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

### 1.5 Why avoid `inferSchema` (and why reading starts jobs) ⭐

**Problems with `inferSchema`:**
1. **Extra cost:** Spark must **scan the data** (or a sample) just to guess types, which is expensive on large files.
2. **Wrong guesses:** e.g. dates read as strings, or IDs as integers that later overflow.
3. **Schema drift:** a new file can infer differently, which makes pipelines unpredictable.

> ⚠️ **Precision:** my notes say "`spark.read` is an action, and `inferSchema` is also an action, so 2 jobs". Strictly speaking, reading is **lazy** (it returns a DataFrame and isn't an action). But to **build the schema**, Spark launches small **jobs** at read time: one to read the header line, and another to scan the data when `inferSchema=true`. That's why you see jobs in the Spark UI before calling any action. An explicit schema removes them.

> 🎤 **Interview explanation:** `inferSchema` makes Spark scan the data just to guess column types. That's an extra job that's costly on big files, the guesses can be wrong, and they can change from file to file. Reading is lazy in principle, but schema discovery triggers jobs right at read time. With an explicit schema or Parquet those jobs disappear and the types are guaranteed.

### 1.6 `samplingRatio`: inferring from a sample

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

### 1.7 Nested schemas: struct columns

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

### 1.8 Handling dates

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

### 1.9 Read modes: permissive, dropMalformed, failFast ⭐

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
- Modes apply **only when reading from data sources** (files). `createDataFrame` with a wrong type fails immediately with a Python `TypeError` ([DataFrames & SQL §4.4](03_DataFrames_and_Spark_SQL.md#44-from-a-local-python-list-column-names-and-schema)).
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

## 2. Writing data: DataFrameWriter, partitioning & bucketing
> **Course:** Week 9 · **Book:** Ch 9 "Data Sources" (save modes, partitioning, bucketing, managing file size), Ch 19 "Performance Tuning" (table partitioning, bucketing, number of files)

**In one line:** how you **write** data decides how fast everyone can **read** it later. Choose a good format, partition by columns people filter on, bucket by high-cardinality join or filter keys, and write a sensible number of files.

### 2.1 The Spark workflow and where data comes from

Every Spark job follows the same three steps: **read** into a DataFrame → **transform** → **write** to a target. You can't leave results on screen; something downstream needs them.

| Source type | Examples | How Spark gets the data |
|---|---|---|
| **Internal** (storage Spark reads natively) | HDFS, Amazon S3, Azure ADLS Gen2, Google Cloud Storage | Directly, with `spark.read` |
| **External** (systems with their own storage) | Oracle, MySQL, Cassandra, MongoDB, Snowflake | Needs a connector (e.g. JDBC) and connection settings |

Two ways to process external data:

1. **Ingest into the data lake first** (with tools like Azure Data Factory or Informatica, or a Spark JDBC job), then process the lake copy with Spark. This is the usual choice: the source database isn't hit by every query, and the data gets stored in an efficient format.
2. **Connect from Spark directly** (`spark.read.format("jdbc")...`). Simpler for small or one-off reads, but every run puts load on the source system.

> 🎤 **Interview explanation:** A Spark job reads data into a DataFrame, transforms it, and writes the result to a target. Internal sources like HDFS, S3, ADLS or GCS are read natively; external systems like MySQL, Oracle or MongoDB need a connector. For external data I usually ingest it into the lake first and process it there, so the source database isn't queried by every job; direct JDBC reads are fine for small or occasional loads.

### 2.2 The DataFrameWriter: formats and paths

```python
orders_df.write \
    .format("csv") \
    .mode("overwrite") \
    .option("path", "/user/itv006277/sparkwriterdemo1") \
    .save()                     # or .save("/user/itv006277/sparkwriterdemo1")
```

- `df.write` returns a **DataFrameWriter**, the writing counterpart of the `DataFrameReader` from [§1](#1-reading-data--defining-schemas).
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

### 2.3 Save modes ⭐

| Mode | If the folder already exists | If it doesn't |
|---|---|---|
| `errorIfExists` (**default**) | **Fails** with `PATH_ALREADY_EXISTS` | Writes |
| `overwrite` | Deletes the existing contents, then writes | Writes |
| `append` | **Adds** new files next to the existing ones | Writes |
| `ignore` | Does **nothing**, silently | Writes |

Checked on Spark 3.5 with a 3-partition DataFrame: `overwrite` → 3 files; `ignore` → still 3; `append` → 6; no mode → `AnalysisException: [PATH_ALREADY_EXISTS]`.

> 💡 `overwrite` on a partitioned folder deletes **every** partition by default. To replace only the partitions present in the new data, set `spark.sql.sources.partitionOverwriteMode=dynamic`.

> 🎤 **Interview explanation:** There are four save modes. The default, errorIfExists, fails if the target folder exists. Overwrite replaces it, append adds new files, and ignore silently does nothing. With partitioned data I switch `partitionOverwriteMode` to dynamic, so an overwrite replaces only the partitions being written rather than the whole table.

### 2.4 `partitionBy`: one folder per value ⭐⭐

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

### 2.5 Partition pruning ⭐⭐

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

### 2.6 Choosing partition columns

| ✅ Good partition column | ❌ Bad partition column |
|---|---|
| **Frequently filtered** by the people and jobs that read the data | Rarely filtered (you pay the layout cost for nothing) |
| **Low cardinality**: tens to a few thousand values (status, country, date) | **High cardinality** (customer_id, order_id): millions of tiny folders and files |
| Evenly distributed | Heavily skewed (one huge folder, many tiny ones) |

Too many partition values creates the **small-files problem** (see [Performance Tuning §5.5](07_Performance_Tuning.md#55-many-files-the-open-cost-decides-)): slow listings, NameNode pressure, inefficient reads. To avoid writing *tasks × values* files, repartition by the partition column first, so each value is handled by one task:

```python
df.repartition("order_status").write.partitionBy("order_status").parquet(path)
# checked on Spark 3.5: 3 files per folder → 1 file per folder
```

> 📘 **Book insight (Ch 9):** the book presents partitioning as the most important way to speed up reads in a data lake, because whole folders get skipped. It warns against partitioning on high-cardinality columns, since every write task can create a file in every partition and you end up with huge numbers of small files.

> 🎤 **Interview explanation:** I partition on columns that consumers filter on often and that have low to moderate cardinality, such as date, country or status. High-cardinality columns like customer ID create millions of tiny folders and files. Before writing I usually repartition by the partition column so each value is written by one task, giving one file per folder instead of tasks times values.

### 2.7 `bucketBy`: a fixed number of hash buckets ⭐⭐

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

### 2.8 What bucketing buys you: joins and bucket pruning ⭐

![Bucketed join](assets/diagrams/58_bucketed_join.png)
<sub>✏️ [edit](assets/diagrams/58_bucketed_join.excalidraw)</sub>

**1. Joins without a shuffle (the big win).** A join normally shuffles both tables so matching keys meet in the same task. If **both** tables are bucketed on the join key with the **same number of buckets**, matching keys are already in buckets with the same number, so Spark joins bucket 0 with bucket 0, bucket 1 with bucket 1, and so on. **No shuffle.** Checked on Spark 3.5 with broadcast joins switched off: two tables bucketed 4 ways on `order_id` joined with **no `Exchange`**; joining one bucketed and one plain table needed **1 `Exchange`**. For tables joined over and over (facts and dimensions on the same key), you pay the shuffle **once**, at write time.

**2. Bucket pruning (skipping data).** For `where customer_id = 10`, Spark can read only the bucket that `10` hashes to, which the plan shows as `SelectedBucketsCount: 1 out of 4`.

> ⚠️ **Correction / version note (course summary):** the summary says the `customer_id = 10` query "results in significant performance gains as only one file will be scanned". On **Spark 3.1+ with default settings**, a plain filter query doesn't get this: `spark.sql.sources.bucketing.autoBucketedScan.enabled` (default `true`) switches the bucketed scan off when the query has no join or aggregation that benefits from it. On Spark 3.5 the plan showed `Bucketed: false (disabled by query planner)`; only after setting that property to `false` did it show `SelectedBucketsCount: 1 out of 4`. Bucketing's reliable benefit today is **joins and aggregations**; check `explain()` before counting on pruning for filters.

> 📘 **Book insight (Ch 9 and Ch 19):** the book describes bucketing as a way to **co-locate** data that will be joined or aggregated together, so Spark can avoid expensive shuffles, and suggests it for high-cardinality columns where partitioning would create too many folders. Both tables need compatible bucketing (same column, same bucket count) for a shuffle-free join.

> 🎤 **Interview explanation:** Bucketing's main benefit is shuffle-free joins: if both tables are bucketed on the join key with the same number of buckets, Spark joins bucket to bucket without an Exchange, which I've confirmed in the plan. It can also prune buckets for equality filters, but since Spark 3.1 auto bucketed scan disables the bucketed scan for simple filter queries, so I verify it in `explain()` rather than assume it. Bucketing pays off for large tables that are repeatedly joined or aggregated on the same key.

### 2.9 Partitioning + bucketing together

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

### 2.10 Controlling the number and size of output files ⭐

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

---

**Next:** [05 · Transforming Data](05_Transforming_Data.md) →
