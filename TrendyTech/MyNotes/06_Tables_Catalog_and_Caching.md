# 06 · Tables, Catalog & Caching

> [📒 Index](README.md) · ← [05 · Transforming Data](05_Transforming_Data.md) · [07 · Performance Tuning](07_Performance_Tuning.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Spark's table layer: databases, managed and external tables, the catalog that stores their metadata, and caching DataFrames and tables so repeated work runs from memory.

## Contents

- [1. Spark Tables: databases, managed & external tables](#1-spark-tables-databases-managed--external-tables)
- [2. The Spark Catalog: metadata about your tables](#2-the-spark-catalog-metadata-about-your-tables)
- [3. Caching DataFrames & Spark Tables](#3-caching-dataframes--spark-tables)

---

## 1. Spark Tables: databases, managed & external tables
> **Course:** Week 5 · **Book:** Ch 10 "Spark SQL" (databases, managed vs unmanaged tables)

**In one line:** a **managed** table means Spark owns the data *and* metadata, so `DROP` deletes both. An **external** table means Spark owns only the metadata, so `DROP` leaves the data alone.

### 1.1 Databases, the metastore and the warehouse directory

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

### 1.2 Managed tables

```python
spark.sql("""create table itv006277_retail.orders
             (order_id int, order_date string, customer_id int, order_status string)""")
spark.sql("insert into itv006277_retail.orders select * from orders")   # load from the temp view
```

- Data is stored in the warehouse: `.../warehouse/itv006277_retail.db/orders/`.
- **`DROP TABLE` deletes the metadata *and* the data files.**
- `df.write.saveAsTable("db.table")` and `CREATE TABLE ... AS SELECT` (CTAS) also create **managed** tables by default.

> 🎤 **Interview explanation:** With a **managed** table, Spark owns both the metadata and the data. The files are written into the warehouse directory, and dropping the table deletes both. `saveAsTable` and CTAS create managed tables by default. I use them when one team or pipeline exclusively owns the data's lifecycle.

### 1.3 External tables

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

### 1.4 Managed vs External, and DML support ⭐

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

## 2. The Spark Catalog: metadata about your tables
> **Course:** Week 7 (catalog API used with caching) · **Book:** Ch 10 "Spark SQL" (the catalog, databases, tables)

**In one line:** the **catalog** is Spark's registry of databases, tables, views and functions. It stores **metadata** (names, schemas, types, locations), **never the data itself**.

### 2.1 What the catalog stores, and what it doesn't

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

### 2.2 How every query uses the catalog

When you run `spark.sql("select order_status from retail.orders")`, Catalyst's **analyzer** asks the catalog:

1. Does `retail.orders` exist?
2. Does it have a column `order_status`, and what type is it?
3. What format are its files, and where are they?

Only then does the **unresolved logical plan** become a **resolved logical plan** (the first step of the Catalyst pipeline in [DataFrames & SQL §1.3](03_DataFrames_and_Spark_SQL.md#13-why-the-higher-level-apis-are-faster-than-rdds-)). A typo in a table or column name fails **here**, with an `AnalysisException`, before any data is read and before any job starts.

> 🎤 **Interview explanation:** Before Spark optimizes a query, the analyzer resolves every table and column name against the catalog: does the table exist, what columns and types does it have, where are its files. If a name is wrong you get an `AnalysisException` immediately, before any job runs. So the catalog is what turns an unresolved logical plan into a resolved one.

### 2.3 Where the metadata lives: in-memory or Hive metastore

| `spark.sql.catalogImplementation` | You get it by | Lifetime of permanent tables |
|---|---|---|
| `in-memory` | The default without Hive support | Lost when the **application** stops |
| `hive` | `.enableHiveSupport()` (as in the course boilerplate) | **Persistent**: stored in the Hive metastore database (on AWS: often the **Glue Data Catalog**) |

**Temp views and global temp views are always in memory**, whichever setting you use (see [DataFrames & SQL §5.4](03_DataFrames_and_Spark_SQL.md#54-sharing-a-view-across-sessions-global-temp-views-)).

> 💡 **The stale-metadata trap (Week 8 FAQ):** if you delete a database's folder directly in HDFS (`hadoop fs -rm -r .../mydb.db`), the **metastore entry survives**, so `CREATE DATABASE mydb` fails with `AlreadyExistsException`. Fix it through Spark/Hive so both sides are cleaned: `DROP DATABASE mydb CASCADE`, then recreate. Rule: change tables with SQL, not by deleting files.

> 🎤 **Interview explanation:** Without Hive support Spark uses an in-memory catalog, so tables disappear when the application ends. With `enableHiveSupport()` the catalog is backed by the Hive metastore, or the Glue Data Catalog on AWS, so table definitions persist and other engines can see them. Temp views always stay in memory. Because metadata and files are separate, deleting files by hand leaves stale metadata behind, so I drop tables and databases with SQL.

### 2.4 The `spark.catalog` API ⭐

The same information is available from Python, which is handy in pipelines:

```python
spark.catalog.currentDatabase()                        # 'default'
spark.catalog.setCurrentDatabase("itv006277_retail")   # same as spark.sql("use itv006277_retail")

spark.catalog.listDatabases()
spark.catalog.listTables("itv006277_retail")           # name, tableType (MANAGED/EXTERNAL/VIEW/TEMPORARY), isTemporary
spark.catalog.listColumns("orders", "itv006277_retail")
spark.catalog.tableExists("itv006277_retail.orders")   # Spark 3.3+: a guard before reading

# Caching by table name (§3)
spark.catalog.cacheTable("itv006277_retail.orders")
spark.catalog.isCached("itv006277_retail.orders")      # True / False
spark.catalog.uncacheTable("itv006277_retail.orders")
spark.catalog.clearCache()                             # drop everything from the cache

spark.catalog.refreshTable("itv006277_retail.orders_ext")   # re-read file listing & metadata (§3.7)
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

### 2.5 Spark 3: more than one catalog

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

## 3. Caching DataFrames & Spark Tables
> **Course:** Week 7 · **Book:** Ch 19 "Performance Tuning" (temporary data storage: caching), Ch 10 "Spark SQL" (`CACHE TABLE`, `REFRESH TABLE`)

**In one line:** caching keeps a DataFrame or table you **reuse** in executor memory (and/or local disk), so later actions skip re-reading and re-computing it. It is **lazy** for DataFrames, **eager** for SQL tables, and only used when your query's plan **matches** the cached plan.

> 🔗 **Builds on:** [Spark Core §6](01_Spark_Core_and_RDDs.md#6-caching--persistence), which covers the RDD basics (why every action recomputes the DAG, `cache` vs `persist`). This section adds what's different for DataFrames and tables.

### 3.1 Why cache, if Spark is already "in-memory"?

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

### 3.2 Default storage levels: RDD vs DataFrame vs table

| Object | `cache()` stores in | Spark UI shows |
|---|---|---|
| **RDD** | **Memory only** (`MEMORY_ONLY`) | *Memory Serialized 1x Replicated* (PySpark pickles RDD data) |
| **DataFrame** / Dataset | **Memory, spilling to disk** if memory runs out | *Disk Memory Deserialized 1x Replicated* |
| **Spark table** (`CACHE TABLE`) | Memory and disk, like DataFrames | Same as DataFrame |

"Disk" here means the **worker node's local disk**, not HDFS. A worker has both: HDFS holds the source blocks, while local disk holds shuffle files and spilled cache. Example from class: a 10 GB file is 80 HDFS blocks → 80 partitions; if only 50 fit in memory, the other 30 are cached on local disk, which is still much faster than re-reading and re-computing them from HDFS.

> 🎤 **Interview explanation:** For RDDs, `cache()` means memory-only, so partitions that don't fit are recomputed later. For DataFrames and Spark tables the default is memory-and-disk: partitions that don't fit in memory spill to the worker's local disk, not HDFS. In the Storage tab a cached DataFrame shows as "Disk Memory Deserialized 1x Replicated".

### 3.3 Serialized vs deserialized

| | **Serialized** | **Deserialized** |
|---|---|---|
| Form | Compact binary bytes | Ready-to-use objects |
| Space | Smaller | Larger |
| CPU | Extra cycles to convert back before use | None, so **faster to compute on** |
| Where it can live | Memory **or disk** | **Memory only** |

**Data on disk is always serialized**, even if you pass `deserialized=True`; disk can only hold bytes. In memory you can choose either. Deserialized is the default for cached DataFrames because it's faster to compute on.

> 🎤 **Interview explanation:** Serialized data is stored as compact bytes, which saves space but costs CPU to decode before use. Deserialized data is kept as objects, which is bigger but faster to compute on. Disk can only hold serialized bytes, so the deserialized option applies to memory only. That's why a cached DataFrame shows "Memory Deserialized" while anything spilled to disk is serialized.

### 3.4 Cache is lazy, and caches only what an action touched ⭐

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

### 3.5 When is the cache actually used? Plan matching ⭐⭐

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

### 3.6 Caching Spark tables with SQL

```sql
CACHE TABLE db.orders;           -- EAGER: scans and caches the whole table right now
CACHE LAZY TABLE db.orders;      -- lazy: cached by the next query that reads it
UNCACHE TABLE db.orders;         -- remove one table from the cache
CLEAR CACHE;                     -- remove everything cached in this session
```

From Python: `spark.sql("cache table db.orders")`, or `spark.catalog.cacheTable(...)`, `isCached(...)`, `uncacheTable(...)` and `clearCache()` (see [§2.4](#24-the-sparkcatalog-api-)).

| | DataFrame `cache()` / `persist()` | SQL `CACHE TABLE` |
|---|---|---|
| Default | **Lazy** | **Eager**, unless you add `LAZY` |
| First-run cost | Paid by the first action | Paid immediately when you run the command |

Class demo: `orders_df.write.format("csv").saveAsTable("db.orders1")` created a managed table, `CACHE TABLE` cached it eagerly, and later `count(*)`, `distinct` and `group by` queries all read from memory.

> 💡 `saveAsTable` wrote **9 files**, one per partition of the DataFrame (9 input partitions → 9 write tasks). A later `count(distinct ...)` on the table ran 9 + 200 tasks because of the shuffle (see [Spark Core §3.4](01_Spark_Core_and_RDDs.md#34-worked-example-how-many-tasks-does-dfdistinctcount-run-)).

> 🎤 **Interview explanation:** For tables I use SQL: `CACHE TABLE` is eager, so it scans and caches the table immediately, while `CACHE LAZY TABLE` waits for the first query. `UNCACHE TABLE` removes one table and `CLEAR CACHE` removes everything in the session. The catalog API offers the same through `cacheTable`, `isCached`, `uncacheTable` and `clearCache`. The main difference from DataFrames is that DataFrame caching is lazy by default.

### 3.7 Stale caches: invalidation and `REFRESH TABLE` ⭐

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

### 3.8 `persist()` and `StorageLevel`'s five flags ⭐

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

**Off-heap memory** lives in the worker's physical RAM but **outside the executor JVM's heap**, so it isn't touched by garbage collection (see [Performance Tuning §3.2](07_Performance_Tuning.md#32-off-heap-memory-when-and-why-)). Class example: a 64 GB / 16-core worker with three 20 GB executors leaves about 4 GB that could serve as off-heap memory.

> ⚠️ **Correction (course summary and my notes):** several mappings differ in PySpark. Checked on PySpark 3.5:
> - `StorageLevel(True, True, False, True, 1)` is **`MEMORY_AND_DISK_DESER`**, not `MEMORY_AND_DISK`.
> - `StorageLevel(True, True, False, False, 1)` is PySpark's **`MEMORY_AND_DISK`**; there is **no `MEMORY_AND_DISK_SER` constant in PySpark 3** (the `_SER` names exist in Scala/Java only, and PySpark data is serialized anyway).
> - `DISK_ONLY` is `(True, False, False, False, 1)`; the summary's `(True, False, False, True, 1)` sets *deserialized* for disk, which disk ignores.

> 🎤 **Interview explanation:** `persist()` takes a `StorageLevel` with five settings: use disk, use memory, use off-heap, deserialized, and number of replicas. Common presets are `MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`, `OFF_HEAP` and the `_2` replicated versions. DataFrame `cache()` is memory-and-disk deserialized. In PySpark the `_SER` constants don't exist; Python data is serialized anyway. I pick disk-only when memory is tight but recomputing is expensive, and replication only when fast recovery matters.

### 3.9 When caching makes things slower

Caching can **hurt** performance:

1. **The first run is slower:** building the cache costs a full extra pass to store the data.
2. **Memory pressure:** cached data shares the executor's unified memory with execution (shuffles, joins, sorts). Cache too much and tasks spill to disk or the cache gets evicted (least recently used first).
3. **Parquet is already efficient.** A Parquet file is columnar, compressed and has statistics embedded. Spark can read only the columns a query needs (column pruning) and skip row groups with filters (predicate pushdown); `count()` can even be answered from metadata alone. The Week 7 FAQ example: an uncached `count()` on a 350 MB Parquet table scanned just **17.5 KB** of metadata, while building the cache scanned **269 MB**. Once cached, the data sits in memory in a much larger, uncompressed form, so you pay memory without gaining much over a well-laid-out Parquet read.
4. **Staleness:** a cache doesn't see files changed outside Spark until you refresh (see [§3.7](#37-stale-caches-invalidation-and-refresh-table-)).

Rule of thumb: cache **CSV/JSON-derived or expensive intermediate** DataFrames that are reused; think twice before caching a plain Parquet read. File formats are compared in [Reading & Writing §1.2](04_Reading_and_Writing_Data.md#12-file-formats-at-a-glance).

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

**Next:** [07 · Performance Tuning](07_Performance_Tuning.md) →
