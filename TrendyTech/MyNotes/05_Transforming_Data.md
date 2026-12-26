# 05 · Transforming Data

> [📒 Index](README.md) · ← [04 · Reading & Writing Data](04_Reading_and_Writing_Data.md) · [06 · Tables, Catalog & Caching](06_Tables_Catalog_and_Caching.md) → · Reference book: 📘 *Spark: The Definitive Guide* (Chambers & Zaharia)

Everyday DataFrame work: adding, renaming and selecting columns, removing duplicates, handling nulls, aggregations, window functions, and a full log-analysis case study with pivot tables.

## Contents

- [1. Working with DataFrames](#1-working-with-dataframes)
- [2. Aggregations: simple & grouping](#2-aggregations-simple--grouping)
- [3. Window functions](#3-window-functions)
- [4. Case study: analysing server logs & pivot tables](#4-case-study-analysing-server-logs--pivot-tables)

---

## 1. Working with DataFrames
> **Course:** Weeks 5–6, 8 · **Book:** Ch 5 "Basic Structured Operations", Ch 6 (nulls), Ch 9 (writing data)

**In one line:** load → transform (lazy) → write (action). Knowing which DataFrame methods are **transformations**, **actions** or **utilities** tells you when work actually happens.

### 1.1 The three-step pattern, including writing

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

### 1.2 Transformations, actions and utility functions ⭐

| Category | Methods | Triggers a job? |
|---|---|---|
| **Transformations** (lazy) | `select`, `filter` / `where`, `withColumn`, `withColumnRenamed`, `groupBy().count()`, `orderBy` / `sort`, `distinct`, `join`, `limit` | No |
| **Actions** | `show`, `count`, `collect`, `take`, `head`, `tail`, `write…save` | **Yes** |
| **Utility functions** | `printSchema`, `cache` / `persist`, `createOrReplaceTempView`, `explain` | No (`cache` is lazy; it marks the DataFrame) |

> ⚠️ **The two `count`s:** `df.groupBy("order_status").count()` is a **transformation**: it returns a new DataFrame with a count column, so processing stays distributed. `df.count()` is an **action**: it returns one number to the driver.

> 🎤 **Interview explanation:** DataFrame methods fall into three groups. **Transformations** like select, filter, withColumn, groupBy, join and orderBy are lazy and return a new DataFrame. **Actions** like show, count, collect, take and write trigger a job. **Utility functions** like printSchema, cache or createOrReplaceTempView don't run a job by themselves. A classic trick question is `count`: after `groupBy` it's a transformation, but `df.count()` on its own is an action.

### 1.3 Common column operations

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

### 1.4 Adding, renaming and dropping columns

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

### 1.5 `select` vs `selectExpr` (and `expr`) ⭐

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

### 1.6 Removing duplicates: `distinct` vs `dropDuplicates` ⭐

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
- **Which row survives is not guaranteed.** When you need a specific one (e.g. the latest record per key), use a window function with `row_number()` ordered by a timestamp instead (see [§3.6](#36-top-n-per-group-with-row_number-)).

> 🎤 **Interview explanation:** `distinct()` removes rows that are identical across all columns, and `dropDuplicates()` without arguments does the same. Its real value is `dropDuplicates(["key_cols"])`, which keeps one row per key while retaining every column. Both shuffle data, and which duplicate survives is arbitrary, so when I need a specific record, like the latest per customer, I use `row_number()` over a window ordered by timestamp.

### 1.7 Five ways to refer to a column ⭐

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

### 1.8 Handling nulls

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
- **Aggregates skip nulls.** `count(col)`, `sum`, `avg` ignore null values, while `count(*)` counts every row (see [§2.4](#24-the-aggregate-function-toolbox)).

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

## 2. Aggregations: simple & grouping
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations"

**In one line:** an aggregation **combines many input rows into one output value**. Simple aggregations summarize the whole DataFrame into **one row**; grouping aggregations produce **one row per group**.

### 2.1 Three families of aggregation

![Aggregation types](assets/diagrams/49_aggregation_types.png)
<sub>✏️ [edit](assets/diagrams/49_aggregation_types.excalidraw)</sub>

| Family | Output rows | Example question | API |
|---|---|---|---|
| **Simple** | **1** row for the whole DataFrame | "How many orders, and the total quantity?" | `df.select(count("*"), sum("qty"))` |
| **Grouping** | **1 row per group** | "Total quantity per country and invoice?" | `df.groupBy("country").agg(...)` |
| **Windowing** | **Same number of rows** as the input, with a new column | "Running total per country, week by week?" | `func().over(Window...)`, see [§3](#3-window-functions) |

All three are covered here and in [§3](#3-window-functions) with the course's two datasets: `order_data.csv` (columns `InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country`) and `windowdata.csv` (`country, weeknum, numinvoices, totalquantity, invoicevalue`).

> 🎤 **Interview explanation:** There are three kinds of aggregation. Simple aggregations collapse the whole DataFrame into one row, like a total count. Grouping aggregations return one row per group, using `groupBy` and `agg`. Window aggregations keep every input row and add a computed column, like a running total, using `over` with a window spec.

### 2.2 Simple aggregations, three ways ⭐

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

### 2.3 Grouping aggregations, three ways ⭐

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

### 2.4 The aggregate function toolbox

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

### 2.5 Under the hood: partial aggregation and the shuffle

A `groupBy` is a **wide** transformation: all rows of a group must end up on the same executor. Spark does it in two steps:

1. **Partial aggregation (map side):** each task first aggregates **its own partition**, e.g. Germany = 1,795 + 1,852 → 3,647 for that partition, so only one small row per group per partition crosses the network.
2. **Shuffle + final aggregation:** partial results are shuffled by group key into `spark.sql.shuffle.partitions` partitions (200 by default) and merged into the final value.

In `explain()` this shows as `HashAggregate (partial)` → `Exchange hashpartitioning` → `HashAggregate (final)`. It's the DataFrame version of why [`reduceByKey` beats `groupByKey`](01_Spark_Core_and_RDDs.md#45-reducebykey-vs-groupbykey-) for RDDs, and Spark does it for you automatically.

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

## 3. Window functions
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations" (window functions)

**In one line:** a window function computes a value for **each row** from a **group of related rows** (its window), **without collapsing** the rows the way `groupBy` does.

### 3.1 What a window function is

`groupBy` answers "what's the total per country?" with one row per country. A window function answers "**for each week**, what's the running total for its country?" and keeps every week's row.

Every window is defined by up to three things:

| Part | API | Question it answers | Required? |
|---|---|---|---|
| **Partition** | `partitionBy("country")` | Which rows belong together? | Optional (without it: one window over the whole DataFrame, which moves all data to one task) |
| **Order** | `orderBy("weeknum")` | In what order are rows inside the partition? | Required for ranking, `lead`/`lag` and running totals |
| **Frame** | `rowsBetween(start, end)` | Which rows around the current one count? | Optional, with a default (see [§3.4](#34-the-default-frame-trap-range-vs-rows-)) |

```python
from pyspark.sql import Window
from pyspark.sql.functions import sum, rank, dense_rank, row_number, lag, lead, desc
```

> 📘 **Book insight (Ch 7):** the book groups window functions into three kinds: **ranking functions** (`rank`, `dense_rank`, `row_number`, `percent_rank`, `ntile`), **analytic functions** (`lead`, `lag`, `first`, `last`) and **aggregate functions** (`sum`, `avg`, `min`, `max` used with `over`). It also stresses that a window, unlike a `groupBy`, gives every input row its own result.

> 🎤 **Interview explanation:** A window function calculates something for each row using a set of related rows, without collapsing them like `groupBy` does. You define the window with `partitionBy` for which rows belong together, `orderBy` for their order, and optionally a frame for which neighbouring rows count. There are ranking functions, analytic functions like `lead` and `lag`, and regular aggregates applied over the window.

### 3.2 Running total: the class example ⭐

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

### 3.3 Partition-only windows: the group total on every row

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

### 3.4 The default frame trap: RANGE vs ROWS ⭐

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

### 3.5 `rank`, `dense_rank`, `row_number` ⭐⭐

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

### 3.6 Top-N per group with `row_number` ⭐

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

This is also the answer to the [`dropDuplicates` limitation](#16-removing-duplicates-distinct-vs-dropduplicates-): to keep the **latest** row per key, use `row_number()` over `partitionBy(key).orderBy(desc("updated_at"))` and keep `rn == 1`. The Week 8 FAQ example: `ROW_NUMBER() OVER (PARTITION BY department ORDER BY hire_date)` with `rn = 1` gives the first hire in each department.

> 🎤 **Interview explanation:** For top-N per group I add `row_number()` over a window partitioned by the group and ordered by the metric descending, then filter `rn <= N` and drop the helper column. If I need every tied row I use `rank` or `dense_rank` instead. The same pattern is how I deduplicate to the latest record per key: order by timestamp descending and keep row number 1.

### 3.7 `lead` and `lag`: compare with the next or previous row ⭐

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

## 4. Case study: analysing server logs & pivot tables
> **Course:** Week 8 · **Book:** Ch 7 "Aggregations" (pivot)

**In one line:** a full mini-project: turn **1 million raw log lines** into "how many log messages of each level per month", sort the months correctly, then reshape it into a **pivot table**.

### 4.1 Develop on sample data first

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

### 4.2 Count per level per month, and sort months correctly ⭐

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

### 4.3 Pivot tables: long to wide ⭐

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

### 4.4 Make pivots faster: pass the values explicitly ⭐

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

**Next:** [06 · Tables, Catalog & Caching](06_Tables_Catalog_and_Caching.md) →
