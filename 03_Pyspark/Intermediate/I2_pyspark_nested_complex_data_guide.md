# PySpark: Nested & Complex Data — Complete Beginner-to-Advanced Guide

This guide is written for someone running **PySpark locally** (e.g., `pip install pyspark`, latest 3.x version, Java 17/11 installed). Every example is runnable as-is in a local `SparkSession`. Databricks-only features are clearly flagged.

---

## 0. Setup (run this once at the top of every example)

```python
from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    ArrayType, MapType, BooleanType, LongType
)

spark = SparkSession.builder \
    .appName("NestedDataGuide") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")  # quiet the console
```

> **Local config tip:** if you're on a recent Mac/Windows machine, `local[*]` uses all cores. For nested/JSON-heavy work, also bump shuffle partitions down for small local datasets so you don't get 200 tiny tasks:
> `spark.conf.set("spark.sql.shuffle.partitions", "4")`

---

## 1. Why "nested & complex data" is its own topic

Relational tables are flat: one row, one value per column. Real-world data (JSON APIs, logs, IoT payloads, e-commerce orders) is **hierarchical**: an order has multiple line items, each line item has a product with tags, a customer has multiple addresses stored as a map, etc.

Spark represents this hierarchy using three complex types:

| Type | Represents | Python analogy |
|---|---|---|
| `StructType` | A nested object (fixed set of named fields) | `dict` with a known schema / a class |
| `ArrayType` | A list of same-typed elements | `list` |
| `MapType` | Key-value pairs, arbitrary keys | `dict` |

These can nest inside each other arbitrarily: array of structs, struct containing a map of arrays, etc. — exactly like JSON.

---

## 2. StructType & StructField — defining schemas

`StructType` is a schema — a list of `StructField(name, dataType, nullable)`. A DataFrame's schema is itself a `StructType`, and a "struct column" (nested object) is also a `StructType` under the hood.

### 2.1 Basic example

```python
schema = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=True),
    StructField("address", StructType([
        StructField("city", StringType(), True),
        StructField("zip", StringType(), True)
    ]), True)
])

data = [
    (1, "Asha", {"city": "Hyderabad", "zip": "500001"}),
    (2, "Ravi", None)  # entire nested struct can be null
]

df = spark.createDataFrame(data, schema)
df.printSchema()
df.show(truncate=False)
```

```
root
 |-- id: integer (nullable = false)
 |-- name: string (nullable = true)
 |-- address: struct (nullable = true)
 |    |-- city: string (nullable = true)
 |    |-- zip: string (nullable = true)

+---+----+-----------------+
|id |name|address          |
+---+----+-----------------+
|1  |Asha|{Hyderabad, 500001}|
|2  |Ravi|null             |
+---+----+-----------------+
```

**Beginner note:** you don't have to write a `StructType` by hand for tuples — Spark can infer it. But for JSON files, CSVs with nested strings, or production pipelines, **explicit schemas are best practice** because:
- Inference on large JSON is slow (Spark reads the whole file twice).
- Inference can silently pick the wrong type (e.g., all-integer column inferred as `Long` when you wanted `Double`).
- Explicit schema = deterministic, reviewable, testable.

### 2.2 Getting a schema as DDL string / JSON (very handy)

```python
print(schema.simpleString())
# struct<id:int,name:string,address:struct<city:string,zip:string>>

print(df.schema.json())  # full JSON representation, useful to store/version schemas
```

You can also build a schema from a DDL string directly — much less verbose:

```python
from pyspark.sql.types import _parse_datatype_string
ddl_schema = "id INT, name STRING, address STRUCT<city:STRING, zip:STRING>"
df2 = spark.read.schema(ddl_schema).json("path/to/file.json")  # for file sources
```

### 2.3 Edge cases

- **Nullability mismatch:** if you declare `nullable=False` but the actual data has nulls, Spark raises an error (or silently produces nulls depending on API — `createDataFrame` with Python objects tends to be lenient, but Parquet/JSON reads with a strict schema and `mode="FAILFAST"` will error).
- **Field order matters** for positional access but **not** for `df["colname"]` access — always prefer name-based access.
- **Struct vs Row:** when you build data manually, a struct field's value must be a `dict`, `Row`, or `tuple` matching the inner schema — mixing types across rows in the same column will throw a `TypeError`.

---

## 3. Nested JSON → DataFrame, and dot notation

### 3.1 Reading nested JSON

```python
json_data = [
    '{"id":1,"name":"Asha","address":{"city":"Hyderabad","zip":"500001"},"tags":["vip","new"]}',
    '{"id":2,"name":"Ravi","address":{"city":"Pune","zip":null},"tags":[]}'
]
rdd = spark.sparkContext.parallelize(json_data)
df = spark.read.json(rdd)   # schema auto-inferred from JSON
df.printSchema()
df.show(truncate=False)
```

For a real file: `spark.read.json("data.json")` or, for one-JSON-object-per-file, `spark.read.option("multiline", "true").json("data.json")`.

> **Edge case:** by default `spark.read.json` expects **one JSON object per line** (JSON Lines format). A pretty-printed multi-line JSON array needs `.option("multiline", "true")`, otherwise you'll get a `_corrupt_record` column and mostly null rows.

### 3.2 Dot notation — accessing nested fields

Once a column is a struct, use `.` to drill in:

```python
df.select("id", "address.city", "address.zip").show()

# or programmatically
df.select(F.col("id"), F.col("address.city").alias("city")).show()
```

`address.*` expands **all** fields of the struct into top-level columns — extremely useful for flattening:

```python
df.select("id", "name", "address.*").show()
# columns become: id, name, city, zip
```

### 3.3 Edge cases with dot notation

- If `address` itself is `null`, `address.city` returns `null` (does **not** error) — safe by default.
- If a field name contains special characters (spaces, dots), wrap with backticks: `` F.col("`weird field.name`") ``.
- Dot notation does **not** work for `MapType` columns — for maps you must use `col["key"]` or `element_at` (see §7).
- Deep nesting: `df.select("a.b.c.d")` works for arbitrarily deep structs, chained the same way.

---

## 4. ArrayType and Arrays of Structs

### 4.1 Simple array column

```python
schema = StructType([
    StructField("id", IntegerType()),
    StructField("scores", ArrayType(IntegerType()), True)
])
df = spark.createDataFrame([(1, [90, 85, 77]), (2, [])], schema)
df.show(truncate=False)
df.printSchema()
```

`ArrayType(elementType, containsNull=True)` — the `containsNull` flag says whether individual *elements* can be null (different from the column itself being nullable).

### 4.2 Array of structs (the classic "line items" pattern)

```python
order_schema = StructType([
    StructField("order_id", IntegerType()),
    StructField("items", ArrayType(
        StructType([
            StructField("sku", StringType()),
            StructField("qty", IntegerType()),
            StructField("price", DoubleType())
        ])
    ))
])

orders = [
    (101, [{"sku": "A1", "qty": 2, "price": 9.99}, {"sku": "B2", "qty": 1, "price": 19.5}]),
    (102, [{"sku": "C3", "qty": 5, "price": 3.0}]),
    (103, None)
]
df = spark.createDataFrame(orders, order_schema)
df.printSchema()
```

To access fields inside an array of structs **without exploding**, you can index a specific element:

```python
df.select("order_id", F.col("items")[0]["sku"].alias("first_sku")).show()
```

But to work with **all** elements per row (most common need), you use `explode` (§6) or higher-order functions like `transform` (§10).

---

## 5. MapType and Map Functions

`MapType(keyType, valueType, valueContainsNull=True)` represents a dictionary — good for dynamic/unknown-keys data (e.g., `{"color": "red", "size": "M"}` product attributes).

```python
map_schema = StructType([
    StructField("id", IntegerType()),
    StructField("attrs", MapType(StringType(), StringType()))
])
df = spark.createDataFrame(
    [(1, {"color": "red", "size": "M"}), (2, {})],
    map_schema
)
df.show(truncate=False)
```

### 5.1 Accessing map values

```python
df.select("id", F.col("attrs")["color"].alias("color")).show()
# or
df.select("id", F.element_at("attrs", "color").alias("color")).show()
```

**Difference:** `col["key"]` returns `null` if the key is missing. `element_at(map, key)` also returns `null` for a missing key (same behavior for maps — note this differs from arrays, see §9).

### 5.2 Common map functions

```python
df2 = df.select(
    "id",
    F.map_keys("attrs").alias("keys"),
    F.map_values("attrs").alias("values"),
    F.map_entries("attrs").alias("entries"),        # array<struct<key,value>>
    F.size("attrs").alias("num_entries")
)
df2.show(truncate=False)
```

| Function | What it does |
|---|---|
| `map_keys(col)` | array of keys |
| `map_values(col)` | array of values |
| `map_entries(col)` | array of `{key, value}` structs — useful before `explode` |
| `map_from_arrays(keysArr, valsArr)` | build a map from two parallel arrays |
| `map_concat(m1, m2, ...)` | merge maps (later keys overwrite earlier on collision) |
| `map_filter(m, lambda k,v: cond)` | keep entries matching a condition (higher-order, §10) |
| `transform_values(m, lambda k,v: expr)` | transform values, keep keys |
| `transform_keys(m, lambda k,v: expr)` | transform keys, keep values |

```python
# Building a map from two arrays
df3 = spark.createDataFrame([(["a","b"], [1,2])], "k array<string>, v array<int>")
df3.select(F.map_from_arrays("k", "v").alias("m")).show(truncate=False)

# map_filter example
df.select("id", F.map_filter("attrs", lambda k, v: k != "size").alias("filtered")).show(truncate=False)
```

### 5.3 Edge cases

- **Duplicate keys** when using `map_from_arrays` or `map_from_entries`: the **last** occurrence wins silently (no error).
- Maps are **not orderable/comparable** — you cannot use a map column in `orderBy` or `groupBy` directly, or in `distinct()` comparisons across Spark versions reliably. Convert to `map_entries` + sort if you need deterministic ordering.
- `explode` on a `MapType` column produces **two** output columns (`key`, `value`), not one — see §6.4.
- A `null` map vs an **empty** map `{}` are different: `size(null_map)` returns `-1` by default (unless `spark.sql.legacy.sizeOfNull` is set to `false`, in which case it returns `null`) while `size(empty_map)` returns `0`. This trips people up constantly — see §9.

---

## 6. explode / explode_outer / posexplode / posexplode_outer

These are the workhorse functions for turning **one row with an array/map** into **multiple rows** (unnesting).

Setup data:

```python
df = spark.createDataFrame([
    (1, ["a", "b", "c"]),
    (2, []),
    (3, None)
], ["id", "letters"])
df.show(truncate=False)
```

### 6.1 `explode` — one row per array element

```python
df.select("id", F.explode("letters").alias("letter")).show()
```

```
+---+------+
| id|letter|
+---+------+
|  1|     a|
|  1|     b|
|  1|     c|
+---+------+
```

**⚠️ Critical edge case:** rows where the array is `NULL` **or empty `[]`** are **dropped entirely** from the output. Notice id=2 (empty array) and id=3 (null) both vanish. This is the #1 bug beginners hit — "why did my row count shrink unexpectedly?"

### 6.2 `explode_outer` — keeps rows with null/empty arrays

```python
df.select("id", F.explode_outer("letters").alias("letter")).show()
```

```
+---+------+
| id|letter|
+---+------+
|  1|     a|
|  1|     b|
|  1|     c|
|  2|  null|
|  3|  null|
+---+------+
```

This is the **LEFT OUTER JOIN equivalent** of explode — use it whenever you must preserve every original row (common requirement in production ETL where row-count auditing matters).

### 6.3 `posexplode` / `posexplode_outer` — get the index too

```python
df.select("id", F.posexplode("letters").alias("pos", "letter")).show()
```

```
+---+---+------+
| id|pos|letter|
+---+---+------+
|  1|  0|     a|
|  1|  1|     b|
|  1|  2|     c|
+---+---+------+
```

`posexplode_outer` combines both behaviors: preserves null/empty rows (with `pos=null, letter=null`) AND gives position for non-empty ones. Use this when you need ordering (e.g., "first item in cart", "step 1 of a workflow") while not losing rows.

### 6.4 `explode` on a Map

```python
mdf = spark.createDataFrame([(1, {"color": "red", "size": "M"})], ["id", "attrs"])
mdf.select("id", F.explode("attrs").alias("key", "value")).show()
```

```
+---+-----+-----+
| id|  key|value|
+---+-----+-----+
|  1|color|  red|
|  1| size|    M|
+---+-----+-----+
```

Same null/empty-drop caveat applies — use `explode_outer` for maps too.

### 6.5 Exploding array-of-structs, then flattening with dot notation

This is the single most common real pipeline pattern:

```python
exploded = df_orders.select("order_id", F.explode("items").alias("item"))
flat = exploded.select("order_id", "item.sku", "item.qty", "item.price")
flat.show()
```

### 6.6 Multiple explodes in one `select` — NOT allowed

```python
# This raises: "Only one generator allowed per select clause"
df.select(F.explode("arr1"), F.explode("arr2"))
```
Fix: chain `.select(explode(arr1))` then `.select(explode(arr2))` sequentially, or use `arrays_zip` first if you want them paired (§8).

---

## 7. `array_zip`/`arrays_zip` — combining parallel arrays

When a JSON record has **multiple parallel arrays** meant to line up index-by-index (e.g., `"names": ["a","b"], "scores": [10,20]`), `arrays_zip` pairs them into one array of structs so you can explode **once** instead of twice.

```python
df = spark.createDataFrame([
    (1, ["a", "b", "c"], [10, 20, 30]),
], ["id", "names", "scores"])

zipped = df.select("id", F.arrays_zip("names", "scores").alias("zipped"))
zipped.show(truncate=False)
# [{"names":"a","scores":10}, {"names":"b","scores":20}, {"names":"c","scores":30}]

result = zipped.select("id", F.explode("zipped").alias("z")) \
               .select("id", "z.names", "z.scores")
result.show()
```

**Edge case:** if the arrays are **different lengths**, `arrays_zip` pads the shorter ones with `null` up to the longest array's length (it does NOT truncate or error) — always verify array lengths line up upstream if this matters for correctness.

---

## 8. collect_list & collect_set — the reverse of explode (re-aggregating)

These are **aggregate functions**, used with `groupBy`, that do the opposite of explode: turn many rows into one array column.

```python
df = spark.createDataFrame([
    (1, "a"), (1, "b"), (1, "a"),
    (2, "x")
], ["id", "letter"])

df.groupBy("id").agg(
    F.collect_list("letter").alias("all_letters"),   # keeps duplicates, order NOT guaranteed
    F.collect_set("letter").alias("unique_letters")  # de-duplicated, order NOT guaranteed
).show(truncate=False)
```

```
+---+-----------+--------------+
|id |all_letters|unique_letters|
+---+-----------+--------------+
|1  |[a, b, a]  |[a, b]        |
|2  |[x]        |[x]           |
+---+-----------+--------------+
```

### Edge cases

- **`collect_list`/`collect_set` ignore `null` values automatically** — nulls in the source column are silently dropped from the resulting array (not represented as `null` elements).
- **Order is not guaranteed** by either function because Spark is distributed — rows can arrive in any order across partitions/tasks. If you need order preserved (e.g., "list of events in timestamp order"), sort **before** aggregating using a window function trick, or sort the result array afterward:
  ```python
  from pyspark.sql import Window
  w = Window.partitionBy("id").orderBy("event_time")
  df.withColumn("ordered_list", F.collect_list("letter").over(w))
  ```
  (this is a running/cumulative list per partition ordering — a common Databricks/Spark idiom.)
- `collect_list` can produce **very large arrays** per group — for high-cardinality groups this can cause driver/executor OOM. Consider `approx_count_distinct` or capping with `slice(collect_list(...), 1, N)` if you only need a sample.

---

## 9. Common Array Functions (cheat-sheet with examples)

```python
df = spark.createDataFrame([(1, [3, 1, 2, 2, None])], ["id", "arr"])
```

| Function | Example | Result | Note |
|---|---|---|---|
| `size(arr)` | `F.size("arr")` | `5` | counts nulls too; `-1` for null array by default (`spark.sql.legacy.sizeOfNull=true`, the default) |
| `array_distinct(arr)` | | `[3,1,2,None]` | removes dup values, keeps one null |
| `array_sort(arr)` | | `[1,2,2,3,None]` | nulls sorted last, ascending by default |
| `sort_array(arr, asc=True)` | | `[None,1,2,2,3]` | **nulls sorted FIRST** — opposite of array_sort! classic gotcha |
| `array_contains(arr, 2)` | | `true` | returns `null` (not false) if array itself is null |
| `array_position(arr, 2)` | | `3` | **1-indexed**, returns `0` if not found (not -1!) |
| `array_remove(arr, 2)` | | `[3,1,None]` | removes ALL matching occurrences |
| `array_union(a1, a2)` | | union, deduped | |
| `array_intersect(a1, a2)` | | common elements, deduped | |
| `array_except(a1, a2)` | | elements in a1 not in a2, deduped | |
| `arrays_overlap(a1, a2)` | | `true`/`false`/`null` | null if either side has only nulls in the non-matching part |
| `slice(arr, start, length)` | `F.slice("arr",1,2)` | `[3,1]` | **1-indexed start**, not 0! |
| `concat(a1, a2)` | | joins arrays end-to-end | different from array `+`, which doesn't exist |
| `array_repeat(val, n)` | `F.array_repeat("x",3)` | `[x,x,x]` | |
| `reverse(arr)` | | reversed order | works on strings too |
| `flatten(arr_of_arr)` | see §10 | | array<array<T>> → array<T> |
| `element_at(arr, idx)` | see below | | **1-indexed**, negative index = from end |
| `array_max(arr)` / `array_min(arr)` | | max/min value | ignores nulls |

### `element_at` deep dive (array vs map differ!)

```python
df = spark.createDataFrame([(1, [10,20,30])], ["id","arr"])
df.select(F.element_at("arr", 1)).show()   # 10  (1-indexed, NOT 0-indexed!)
df.select(F.element_at("arr", -1)).show()  # 30  (last element)
df.select(F.element_at("arr", 10)).show()  # NULL — out of bounds returns null (does not error) by default
```

> **Edge case / version gotcha:** `element_at` with an **out-of-range index on an array** returns `NULL` by default under ANSI-off mode, but under **ANSI SQL mode** (`spark.sql.ansi.enabled=true`, which is default in newer Spark/Databricks Runtimes) it **throws an `ArrayIndexOutOfBoundsException`** instead. Always know which mode you're running in production — this is one of the most common "worked locally, broke in prod" surprises.
>
> For maps, `element_at(map, key)` always just returns `null` for a missing key regardless of ANSI mode (no index-out-of-bounds concept for maps).

### `size()` on null — the other classic gotcha

```python
df = spark.createDataFrame([(1,[1,2]), (2,None)], ["id","arr"])
df.select("id", F.size("arr")).show()
```

Default output: `id=1 → 2`, `id=2 → -1` (not `null`!). Many beginners write `.filter(F.size("arr") == 0)` expecting to catch nulls too and get bitten. Fix options:
```python
spark.conf.set("spark.sql.legacy.sizeOfNull", "false")   # now null arr -> null size
# or explicitly handle it:
df.filter((F.size("arr") == 0) | F.col("arr").isNull())
```

---

## 10. Higher-Order Functions: transform, filter, exists, forall, aggregate/reduce

These let you apply **lambda-like expressions to array elements without exploding** — huge performance win because you stay in one row per record (no shuffle from explode+re-aggregate).

```python
df = spark.createDataFrame([(1, [1, 2, 3, 4, -1])], ["id", "nums"])
```

### 10.1 `transform` — map over elements (like Python's `map()`)

```python
df.select("id", F.transform("nums", lambda x: x * 2).alias("doubled")).show(truncate=False)
# [2, 4, 6, 8, -2]

# two-arg form gives you the index too
df.select(F.transform("nums", lambda x, i: x + i).alias("with_index")).show(truncate=False)
```

### 10.2 `filter` — keep elements matching a condition (like Python's `filter()`)

```python
df.select("id", F.filter("nums", lambda x: x > 0).alias("positives")).show(truncate=False)
# [1, 2, 3, 4]
```

> Naming collision warning: `pyspark.sql.functions.filter` (array higher-order function) has the **same name** as the DataFrame's `.filter()` method (row filtering). Import carefully — using `from pyspark.sql.functions import *` can shadow builtins or confuse readers. Prefer `F.filter(...)` explicitly, as shown above.

### 10.3 `exists` — any element match? (returns boolean)

```python
df.select("id", F.exists("nums", lambda x: x < 0).alias("has_negative")).show()
# True
```

### 10.4 `forall` — do ALL elements match?

```python
df.select("id", F.forall("nums", lambda x: x > 0).alias("all_positive")).show()
# False, because of -1
```

### 10.5 `aggregate` — reduce an array to a single value (like Python's `functools.reduce`)

```python
df.select("id", F.aggregate("nums", F.lit(0), lambda acc, x: acc + x).alias("sum")).show()
# 9  (1+2+3+4-1)

# with a finish function to post-process the accumulator
df.select("id", F.aggregate(
    "nums", F.lit(0),
    lambda acc, x: acc + x,
    lambda acc: acc * 100
).alias("sum_x100")).show()
# 900
```

### 10.6 `flatten` — array<array<T>> → array<T>

```python
nested_arr_df = spark.createDataFrame([(1, [[1,2],[3,4],[]])], ["id", "arr2d"])
nested_arr_df.select("id", F.flatten("arr2d").alias("flat")).show(truncate=False)
# [1, 2, 3, 4]
```

**Edge case:** if **any inner array is `null`** (not just empty), the entire `flatten` result becomes `null` — one bad inner element poisons the whole row. Guard with `array_compact`-style filtering upstream if inner nulls are expected (`F.filter("arr2d", lambda x: x.isNotNull())` before flattening).

### 10.7 `map_filter` / `transform_keys` / `transform_values` (maps)

Already shown in §5.2 — same lambda pattern, applied to key/value pairs instead of array elements.

### 10.8 Why prefer higher-order functions over explode+collect?

`explode` → transform → `groupBy(...).agg(collect_list(...))` triggers a **shuffle** (data movement across the cluster) because grouping re-partitions data. `transform`/`filter`/`aggregate` operate **row-locally** — no shuffle, much faster on large nested datasets. Use higher-order functions whenever you don't actually need one-row-per-array-element in your final output.

---

## 11. Building nested structures back up (the "explode → transform → re-nest" pattern)

Common real pipeline: explode, join/enrich, then re-collect back into nested form for writing to a document store or nested Parquet.

```python
orders = spark.createDataFrame([
    (101, [{"sku":"A1","qty":2},{"sku":"B2","qty":1}]),
], StructType([
    StructField("order_id", IntegerType()),
    StructField("items", ArrayType(StructType([
        StructField("sku", StringType()), StructField("qty", IntegerType())
    ])))
]))

exploded = orders.select("order_id", F.explode("items").alias("item"))
enriched = exploded.withColumn("line_total", F.col("item.qty") * 10)  # pretend price lookup

renested = enriched.groupBy("order_id").agg(
    F.collect_list(
        F.struct("item.sku", "item.qty", "line_total")
    ).alias("items")
)
renested.printSchema()
renested.show(truncate=False)
```

`F.struct(...)` is how you build/re-build a struct column from other columns inline — the "opposite" of dot notation.

---

## 12. Databricks-specific notes

If any of this runs on **Databricks Runtime** rather than plain OSS PySpark, a few extras apply:

### 12.1 `schema_of_json` and `from_json` / `to_json`
Standard Spark SQL functions, but heavily used in Databricks streaming/Delta pipelines for parsing string columns that contain embedded JSON (e.g., a Kafka payload):

```python
json_str_df = spark.createDataFrame([('{"a":1,"b":[1,2,3]}',)], ["json_col"])
inferred_schema = spark.range(1).select(F.schema_of_json(json_str_df.select("json_col").first()[0])).first()[0]
parsed = json_str_df.withColumn("parsed", F.from_json("json_col", inferred_schema))
parsed.select("parsed.*").show()
```
**Condition/edge case:** `from_json` returns `null` (not an error) for malformed JSON by default (`PERMISSIVE` mode) — set `.option("mode", "FAILFAST")` inside `from_json`'s options map if you want bad records to fail the job instead of silently nulling out.

### 12.2 The `VARIANT` type (Databricks Runtime 15.3+ / Delta Lake 3.2+)
Databricks added a native `VARIANT` semi-structured type — store raw JSON without predefining a schema, and query it with `:` path syntax, faster than `from_json` + a rigid schema for wide/evolving JSON:

```sql
-- Databricks SQL example
CREATE TABLE events (raw VARIANT);
INSERT INTO events SELECT PARSE_JSON('{"user":{"id":1,"tags":["a","b"]}}');
SELECT raw:user.id, raw:user.tags[0] FROM events;
```
In PySpark: `F.parse_json("col")` / `F.try_parse_json("col")` (the latter returns null instead of erroring on bad JSON). This is **Databricks/Delta-specific** — not available in vanilla OSS Spark as of writing; check your runtime version before relying on it.

### 12.3 Schema evolution with `mergeSchema` (Delta Lake)
When nested JSON's schema changes over time (new fields added), reading/writing Delta tables with:
```python
df.write.option("mergeSchema", "true").format("delta").mode("append").save(path)
```
lets new nested fields be added automatically instead of erroring with a schema-mismatch exception. **Edge case:** this only *adds* fields safely — changing an existing nested field's **type** (e.g., int → string) still fails and requires an explicit schema migration.

### 12.4 `json_tuple` (legacy, still seen in older Databricks notebooks)
Extracts multiple top-level string fields from a JSON string column in one call — faster than multiple `get_json_object` calls but only works one level deep and only returns strings:
```python
df.select(F.json_tuple("json_col", "a", "b")).show()
```
Prefer `from_json` with a proper schema for anything beyond trivial flat extraction.

---

## 13. Consolidated "gotchas" table (quick revision)

| Situation | Common mistake | Correct behavior / fix |
|---|---|---|
| `explode` on empty/null array | Row silently disappears | Use `explode_outer` |
| `size(null_array)` | Assuming it returns `null` | Returns `-1` by default; toggle `spark.sql.legacy.sizeOfNull=false` or check `.isNull()` explicitly |
| `sort_array` vs `array_sort` | Assuming same null ordering | `sort_array` puts nulls **first**, `array_sort` puts nulls **last** |
| `element_at` out-of-range | Assuming always null | Throws under ANSI mode (default in newer runtimes); null under legacy mode |
| `array_position` not found | Expecting `-1` like Python | Returns `0` (arrays are 1-indexed in Spark SQL) |
| `flatten` with a null inner array | Expecting nulls skipped | Whole result becomes `null` |
| Multiple `explode()` in one select | Expecting it to work like multiple columns | Errors — only one generator per select; chain selects or use `arrays_zip` |
| `map_filter`/`filter` name clash | Confusing array `filter` with `df.filter()` | Always call as `F.filter(...)` for arrays |
| `collect_list` row order | Assuming input order preserved | Not guaranteed — sort explicitly if order matters |
| Dot notation on `MapType` | `col("m.key")` | Doesn't work for maps — use `col("m")["key"]` or `element_at` |

---

## 14. Suggested practice exercise

Try this end-to-end on your local Spark to cement everything above:
1. Create a nested JSON dataset of "customers" each with an array of "orders", each order having an array-of-structs "items" and a map "metadata".
2. Flatten fully to one row per item using `explode` + dot notation.
3. Re-aggregate back to one row per customer using `collect_list` + `struct`, sorted by order date using the window-function trick in §8.
4. Compute per-customer total spend using `aggregate` (higher-order function) without exploding, and compare the result to the exploded+grouped version to confirm they match.

This exercise touches every concept in this guide and mirrors real production nested-data pipelines.
