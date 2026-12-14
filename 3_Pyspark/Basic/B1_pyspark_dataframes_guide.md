# PySpark DataFrames — Complete Study Guide

---

## 1. DataFrame Concept

A **DataFrame** in Spark is a distributed collection of data organized into **named columns** — conceptually like a table in a relational database, or a pandas DataFrame, but built to run across many machines in a cluster instead of on one computer's memory.

Key ideas:

- **Distributed**: the data is split into partitions spread across worker nodes. You never really "hold" the whole DataFrame in one place — Spark manages that for you.
- **Immutable**: once created, a DataFrame can't be changed in place. Every transformation (`filter`, `select`, `withColumn`, etc.) returns a **new** DataFrame.
- **Lazy evaluation**: operations like `select()` or `filter()` don't run immediately. Spark builds a logical plan and only executes it when you call an **action** (`show()`, `collect()`, `count()`, etc.).
- **Schema-aware**: every DataFrame has a schema — the column names and their data types — which Spark uses to optimize how it processes the data.
- Built on top of **RDDs** (Resilient Distributed Datasets) but with a higher-level, structured API and a query optimizer (Catalyst) under the hood.

Think of it this way: a pandas DataFrame lives entirely on your laptop's RAM. A Spark DataFrame is more like a *plan plus pointers* to data that might be scattered across 100 machines — and Spark only actually crunches the numbers when you ask for a result.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("DataFrameBasics").getOrCreate()
```

Every PySpark script starts with a `SparkSession` — it's your entry point to all DataFrame functionality.

---

## 2. Creating a DataFrame from Python Collections

You can build small DataFrames directly from Python lists, tuples, or lists of dictionaries — very handy for testing and learning.

### From a list of tuples
```python
data = [("Alice", 29), ("Bob", 31), ("Carla", 25)]
df = spark.createDataFrame(data, ["name", "age"])
df.show()
```
```
+-----+---+
| name|age|
+-----+---+
|Alice| 29|
|  Bob| 31|
|Carla| 25|
+-----+---+
```

### From a list of dictionaries
```python
data = [{"name": "Alice", "age": 29}, {"name": "Bob", "age": 31}]
df = spark.createDataFrame(data)
df.show()
```
Spark infers column names directly from the dictionary keys.

### From a list of `Row` objects
```python
from pyspark.sql import Row

data = [Row(name="Alice", age=29), Row(name="Bob", age=31)]
df = spark.createDataFrame(data)
df.show()
```

**Note:** this pattern is meant for small, local data (testing, demos, small lookup tables) — not for loading real datasets, which usually come from files (CSV, Parquet, JSON) or external systems.

---

## 3. `spark.range`

`spark.range()` is a quick way to generate a DataFrame of sequential numbers — great for testing, benchmarking, or generating IDs.

```python
df = spark.range(5)          # 0,1,2,3,4
df.show()
```
```
+---+
| id|
+---+
|  0|
|  1|
|  2|
|  3|
|  4|
+---+
```

It behaves like Python's `range()`:

```python
spark.range(5, 10).show()          # start, end -> 5,6,7,8,9
spark.range(0, 10, 2).show()       # start, end, step -> 0,2,4,6,8
spark.range(10, numPartitions=4)   # control parallelism
```

The single column is always named `id` and typed as `LongType`.

---

## 4. `createDataFrame`

This is the general-purpose method for constructing a DataFrame explicitly, and it's more flexible than the shortcuts above. It can take:

- A list of tuples/Rows + a list of column names
- A list of tuples/Rows + a full schema (`StructType`)
- An RDD + schema
- A pandas DataFrame (if pandas + pyarrow installed)

```python
data = [(1, "Alice"), (2, "Bob")]
columns = ["id", "name"]
df = spark.createDataFrame(data, columns)
```

With an explicit schema (recommended for production code — avoids relying on inference):

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True)
])

df = spark.createDataFrame(data, schema)
df.printSchema()
```

**Why prefer explicit schemas?** Inference requires Spark to scan (part of) the data first to guess types, which costs time and can guess wrong (e.g., a column of `"01"`, `"02"` might be inferred as strings when you wanted them zero-padded ints, or numbers might default to a type too narrow/wide for your needs).

---

## 5. Schema Strings (DDL-style schema)

Instead of building a `StructType` object, you can describe a schema as a compact string using SQL DDL syntax. This is often faster to write for simple cases.

```python
schema = "id INT, name STRING, salary DOUBLE"

data = [(1, "Alice", 55000.0), (2, "Bob", 62000.0)]
df = spark.createDataFrame(data, schema)
df.printSchema()
```
```
root
 |-- id: integer (nullable = true)
 |-- name: string (nullable = true)
 |-- salary: double (nullable = true)
```

You can also apply a schema string when reading files:

```python
df = spark.read.csv("data.csv", schema="id INT, name STRING, salary DOUBLE", header=True)
```

Rule of thumb: use **DDL strings** for quick/simple schemas, and **`StructType`** when you need nested structures, arrays, maps, or programmatic schema-building (e.g., generating schemas in a loop).

---

## 6. `StructType` and `StructField`

These are the building blocks of an explicit schema.

- **`StructField`** describes *one column*: `StructField(name, dataType, nullable)`
- **`StructType`** is a *list of `StructField`s* — it describes the whole row structure

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=True),
])
```

Anatomy of `StructField`:

| Argument | Meaning |
|---|---|
| `name` | column name |
| `dataType` | one of Spark's type classes (see section 7) |
| `nullable` | `True`/`False` — can the field contain `null`? |

```python
data = [(1, "Alice"), (2, None)]
df = spark.createDataFrame(data, schema)
df.show()
```

`StructType` itself is also technically a data type — which is exactly what lets you *nest* one inside another to model nested/structured data (covered in section 9).

---

## 7. Spark Data Types

All live in `pyspark.sql.types`. Here's what each represents and when to use it:

| Type | Python equivalent | Use for |
|---|---|---|
| `StringType` | `str` | text data |
| `IntegerType` | `int` (32-bit) | whole numbers up to ~2.1 billion |
| `LongType` | `int` (64-bit) | large whole numbers (IDs, timestamps in ms, big counters) |
| `FloatType` | `float` (32-bit) | decimal numbers, lower precision, less memory |
| `DoubleType` | `float` (64-bit) | decimal numbers needing more precision (most common default for decimals) |
| `BooleanType` | `bool` | True/False flags |
| `DateType` | `datetime.date` | calendar dates, no time component |
| `TimestampType` | `datetime.datetime` | date + time (with timezone handling) |
| `ArrayType` | `list` | a column where each cell holds a list of values |
| `MapType` | `dict` | a column where each cell holds key-value pairs |

### Example: mixing types
```python
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType,
    FloatType, DoubleType, BooleanType, DateType, TimestampType
)
import datetime

schema = StructType([
    StructField("id", LongType(), False),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("height_m", FloatType(), True),
    StructField("salary", DoubleType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("birth_date", DateType(), True),
    StructField("last_login", TimestampType(), True),
])

data = [
    (1, "Alice", 29, 1.68, 55000.75, True,
     datetime.date(1996, 3, 12), datetime.datetime(2024, 6, 1, 9, 30))
]

df = spark.createDataFrame(data, schema)
df.show(truncate=False)
df.printSchema()
```

**IntegerType vs LongType**: use `LongType` whenever values could exceed ~2.1 billion (e.g., epoch milliseconds, large auto-increment keys) — using `IntegerType` on data that overflows will silently corrupt values or error out.

**FloatType vs DoubleType**: `DoubleType` is the safer default (more precision, matches Python's native `float`). Use `FloatType` mainly to save memory on huge datasets where you know precision needs are low.

### `ArrayType` — column of lists
```python
from pyspark.sql.types import ArrayType

schema = StructType([
    StructField("name", StringType(), True),
    StructField("hobbies", ArrayType(StringType()), True)
])

data = [("Alice", ["reading", "chess"]), ("Bob", ["cycling"])]
df = spark.createDataFrame(data, schema)
df.show(truncate=False)
```
```
+-----+------------------+
| name|           hobbies|
+-----+------------------+
|Alice|[reading, chess]  |
|  Bob|[cycling]         |
+-----+------------------+
```

### `MapType` — column of key-value pairs
```python
from pyspark.sql.types import MapType

schema = StructType([
    StructField("name", StringType(), True),
    StructField("scores", MapType(StringType(), IntegerType()), True)
])

data = [("Alice", {"math": 90, "science": 85})]
df = spark.createDataFrame(data, schema)
df.show(truncate=False)
```
```
+-----+---------------------------+
| name|scores                     |
+-----+---------------------------+
|Alice|{math -> 90, science -> 85}|
+-----+---------------------------+
```

---

## 8. Nested `StructType`

Just like JSON can have objects inside objects, a Spark schema can have a `StructType` nested inside another `StructType` — this models hierarchical/semi-structured data (very common with JSON sources).

```python
address_schema = StructType([
    StructField("city", StringType(), True),
    StructField("zip", StringType(), True)
])

person_schema = StructType([
    StructField("name", StringType(), True),
    StructField("address", address_schema, True)   # nested struct
])

data = [("Alice", ("Hyderabad", "500001")), ("Bob", ("Pune", "411001"))]
df = spark.createDataFrame(data, person_schema)
df.show(truncate=False)
df.printSchema()
```
```
+-----+--------------------+
|name |address             |
+-----+--------------------+
|Alice|{Hyderabad, 500001} |
|Bob  |{Pune, 411001}      |
+-----+--------------------+

root
 |-- name: string (nullable = true)
 |-- address: struct (nullable = true)
 |    |-- city: string (nullable = true)
 |    |-- zip: string (nullable = true)
```

Access nested fields with dot notation:
```python
df.select("name", "address.city").show()
```

You can nest arbitrarily deep — struct inside struct inside array of structs, etc. This is exactly the shape you get automatically when Spark reads nested JSON files.

---

## 9. `inferSchema`

When reading files (especially CSV), Spark by default treats every column as a `string` unless told otherwise. Setting `inferSchema=True` tells Spark to scan the data and guess appropriate types.

```python
df = spark.read.csv("employees.csv", header=True, inferSchema=True)
df.printSchema()
```

- **Pros**: convenient, no manual schema-writing for exploratory work.
- **Cons**: requires an extra pass over the data (slower, especially on large files), and can guess wrong (e.g., a numeric-looking ID column that should stay a string, like `"007"`, gets coerced to a number and loses the leading zero).

**Best practice**: use `inferSchema=True` for quick exploration; define an explicit schema for production pipelines (faster and more predictable).

```python
# Exploration
df = spark.read.csv("data.csv", header=True, inferSchema=True)

# Production
schema = "id STRING, name STRING, salary DOUBLE"
df = spark.read.csv("data.csv", header=True, schema=schema)
```

---

## 10. `printSchema()`

Prints the DataFrame's schema as a readable tree — column names, types, and nullability. Purely for inspection; it's an action-like utility, not a transformation.

```python
df.printSchema()
```
```
root
 |-- id: integer (nullable = true)
 |-- name: string (nullable = true)
 |-- salary: double (nullable = true)
```

Nested structures (structs, arrays, maps) show indentation, as seen in section 8. This is usually the very first thing to run after loading unfamiliar data.

---

## 11. `show()`

Displays rows of the DataFrame in a formatted table in the console. This **is** an action — it triggers actual computation (unlike `select`/`filter`, which just build a plan).

```python
df.show()                     # default: first 20 rows, truncates long strings to 20 chars
df.show(5)                    # first 5 rows
df.show(5, truncate=False)    # don't truncate column content
df.show(vertical=True)        # print each row vertically (useful for wide rows)
```

Example:
```python
df.show(3, truncate=False)
```
```
+---+-----+------+
|id |name |salary|
+---+-----+------+
|1  |Alice|55000 |
|2  |Bob  |62000 |
|3  |Carla|58000 |
+---+-----+------+
```

`show()` is for **eyeballing data in a notebook/console** — never use it to extract data programmatically (use `collect()` for that, carefully — see section 18).

---

## 12. `describe()` and `summary()`

Both compute quick summary statistics for numeric (and sometimes string) columns — handy for a fast data-quality check.

### `describe()`
```python
df.describe().show()
```
```
+-------+---+-----+------------------+
|summary| id| name|            salary|
+-------+---+-----+------------------+
|  count|  3|    3|                 3|
|   mean|2.0| null|58333.333333333336|
| stddev|1.0| null| 3512.14...        |
|    min|  1|Alice|             55000|
|    max|  3|Carla|             62000|
+-------+---+-----+------------------+
```
Gives: `count`, `mean`, `stddev`, `min`, `max`. For string columns it shows count/min/max (lexicographic) but not mean/stddev.

You can also target specific columns:
```python
df.describe("salary").show()
```

### `summary()`
A superset of `describe()` — adds percentiles.

```python
df.summary().show()
```
```
+-------+---+-----+------------------+
|summary| id| name|            salary|
+-------+---+-----+------------------+
|  count|  3|    3|                 3|
|   mean|2.0| null|58333.33...       |
| stddev|1.0| null| 3512.14...       |
|    min|  1|Alice|             55000|
|    25%|  1| null|             55000|
|    50%|  2| null|             58000|
|    75%|  3| null|             62000|
|    max|  3|Carla|             62000|
+-------+---+-----+------------------+
```

You can also pick exactly which statistics you want:
```python
df.summary("count", "min", "25%", "75%", "max").show()
```

**When to use which**: `describe()` for a quick standard summary; `summary()` when you also want quartile/percentile info.

---

## 13. `columns`

A simple **property** (not a method call with parens... though it's actually a plain attribute) that returns the list of column names as Python strings.

```python
print(df.columns)
# ['id', 'name', 'salary']
```

Useful for programmatic tasks — e.g., looping through columns, checking if a column exists, dynamically building `select` expressions:

```python
if "salary" in df.columns:
    df.select("salary").show()

for c in df.columns:
    print(c, df.schema[c].dataType)
```

---

## 14. `dtypes`

Returns a list of `(column_name, data_type_string)` tuples — like `columns` but paired with each column's type.

```python
print(df.dtypes)
# [('id', 'int'), ('name', 'string'), ('salary', 'double')]
```

Handy for quick type checks without the verbosity of `printSchema()`'s tree output, or for filtering columns by type programmatically:

```python
numeric_cols = [c for c, t in df.dtypes if t in ("int", "double", "float", "bigint")]
print(numeric_cols)
```

---

## 15. `count()`

An **action** that returns the total number of rows in the DataFrame as a Python integer. Triggers a full job across the cluster.

```python
print(df.count())   # e.g., 3
```

Common pattern — sanity-checking after a transformation:
```python
print("Before filter:", df.count())
filtered = df.filter(df.salary > 55000)
print("After filter:", filtered.count())
```

**Note**: `count()` can be expensive on very large datasets since it has to scan (or at least tally metadata for) every partition — avoid calling it repeatedly in a loop over big data.

---

## 16. `first()` and `head()`

Both return the **first row(s)** of the DataFrame — also actions, since they need to compute at least part of the DataFrame.

### `first()`
Returns a single `Row` object (the first row) — equivalent to `head()` with no arguments.
```python
row = df.first()
print(row)
# Row(id=1, name='Alice', salary=55000.0)
print(row["name"])   # Alice
print(row.name)      # Alice (attribute access also works)
```

### `head()`
```python
df.head()          # same as first() -> single Row
df.head(2)          # returns a LIST of the first 2 Row objects
```
```python
rows = df.head(3)
for r in rows:
    print(r.name, r.salary)
```

**Difference**: `first()` always returns one `Row`; `head(n)` returns a **list** of `Row`s when `n` is given (and a single `Row` when called with no argument).

⚠️ Calling `first()`/`head()` on an **empty** DataFrame raises an error — worth guarding with a `count()` check or try/except if the DataFrame might be empty.

---

## 17. `collect()`

An **action** that pulls **every row** of the DataFrame from the cluster back into the driver program as a Python **list of `Row` objects**.

```python
rows = df.collect()
print(rows)
# [Row(id=1, name='Alice', salary=55000.0), Row(id=2, name='Bob', salary=62000.0), ...]

for r in rows:
    print(r.name, r.salary)
```

⚠️ **Big warning**: `collect()` brings *all* data into the driver's memory. On a large distributed dataset (millions/billions of rows), this can crash the driver with an out-of-memory error. Only use `collect()` when:
- You know the result is small (e.g., after aggregating/filtering down to a handful of rows), or
- You're working with a small dataset for learning/testing.

For big data, prefer actions like `show()` (bounded preview), `take(n)` (bounded fetch), or writing results out to a file/table instead of collecting to the driver.

```python
# Safer alternative for peeking at data
sample = df.take(5)   # like head(5) — returns a list of 5 Rows without pulling everything
```

---

## 18. `Row`

A `Row` is Spark's representation of a **single record** in a DataFrame — think of it as a lightweight, named-tuple-like object. It's what you get back from `collect()`, `first()`, `head()`, and when iterating a DataFrame.

```python
from pyspark.sql import Row

r = Row(name="Alice", age=29)
print(r)          # Row(name='Alice', age=29)
print(r.name)      # Alice  (attribute access)
print(r["age"])    # 29     (dict-style access)
print(r[0])        # Alice  (positional access)
```

You can also convert a `Row` to a dictionary:
```python
print(r.asDict())
# {'name': 'Alice', 'age': 29}
```

### Creating DataFrames from `Row` objects
```python
data = [Row(name="Alice", age=29), Row(name="Bob", age=31)]
df = spark.createDataFrame(data)
df.show()
```

### Dynamically creating Row "classes"
```python
Person = Row("name", "age")
p1 = Person("Alice", 29)
p2 = Person("Bob", 31)
df = spark.createDataFrame([p1, p2])
```

`Row` objects are how Spark bridges the distributed, columnar DataFrame world back into ordinary Python objects you can loop over and inspect once data lands on the driver.

---

## Quick Reference Cheat Sheet

| Concept | Purpose |
|---|---|
| `spark.createDataFrame(data, schema)` | build a DataFrame from Python data |
| `spark.range(n)` | generate sequential-number DataFrame |
| `StructType([StructField(...), ...])` | explicit schema definition |
| `"col1 TYPE, col2 TYPE"` | DDL-style schema string |
| `inferSchema=True` | let Spark guess types (convenient, slower, riskier) |
| `df.printSchema()` | inspect schema tree |
| `df.show(n, truncate)` | preview rows |
| `df.describe()` / `df.summary()` | quick stats |
| `df.columns` | list of column names |
| `df.dtypes` | list of (name, type) pairs |
| `df.count()` | total row count |
| `df.first()` / `df.head(n)` | first row(s) |
| `df.collect()` | pull **all** rows to driver (careful with size!) |
| `Row` | single-record object used throughout |

---

### Suggested Practice
1. Build a DataFrame of 5 employees using a Python list of tuples + a `StructType` schema with at least one `ArrayType` and one nested `StructType` column.
2. Read it back with `printSchema()`, `describe()`, and `summary()`.
3. Try `collect()` vs `take(2)` and notice the return types.
4. Break something on purpose — e.g., call `first()` on a DataFrame filtered down to zero rows — and read the error.
