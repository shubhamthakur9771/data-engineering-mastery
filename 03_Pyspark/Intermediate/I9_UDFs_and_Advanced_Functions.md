# Topic I9: UDFs & Advanced Functions

**Goal:** Know how to write custom functions in PySpark when native functions truly can't do the job — and, just as importantly, recognize the (very common) cases where a native function should be used instead, because of the real performance cost UDFs carry.

**Environment covered:** Local `local[*]` PySpark + Databricks Free Edition, called out separately wherever behavior/tooling differs.

---

## 0. Setup — Shared Sample Data

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, IntegerType, DoubleType, ArrayType, StructType, StructField
)
import pandas as pd

spark = (
    SparkSession.builder
    .appName("I9_UDFs")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

customers = spark.createDataFrame(
    [
        (1, "Alice Smith", "alice@example.com", 29, 1000.0),
        (2, "bob jones",   "bob@EXAMPLE.com",   35, 1500.0),
        (3, "CAROL LEE",   None,                 41, 2000.0),   # null email -> edge case
        (4, "Dave O'Neil", "dave@example.com",  None, 1200.0),   # null age -> edge case
        (5, None,          "eve@example.com",   28, None),       # null name, null amount -> edge case
    ],
    ["id", "name", "email", "age", "amount"]
)
```

> **Databricks note:** In a notebook, `spark` already exists — don't recreate it. Everything in this guide (`udf`, `pandas_udf`, Arrow config, registration) works identically on Databricks; the main practical differences are (a) Arrow-optimized Python UDFs and Pandas UDFs run noticeably faster on Databricks clusters due to Photon/runtime optimizations in newer DBR versions, and (b) Unity Catalog governs whether/how UDFs can be registered as permanent catalog objects (see Section 3).

---

## 1. Python UDF — The Basics

A **UDF (User-Defined Function)** lets you run arbitrary Python code, row by row, as part of a Spark query — for logic that genuinely has no native Spark equivalent.

```python
def initials(full_name):
    if full_name is None:
        return None
    parts = full_name.strip().split()
    return "".join(p[0].upper() for p in parts if p)

initials_udf = F.udf(initials, StringType())

customers.withColumn("initials", initials_udf(F.col("name"))).show(truncate=False)
```

### Two ways to define/apply a UDF

**1. Function-wrapping style (shown above)** — explicit, reusable, easy to unit test independently (see Section 12).

**2. Decorator style:**
```python
@F.udf(returnType=StringType())
def initials_decorated(full_name):
    if full_name is None:
        return None
    return "".join(p[0].upper() for p in full_name.split())

customers.withColumn("initials", initials_decorated(F.col("name"))).show()
```

**Edge case — decorator style makes the plain Python function inaccessible:** Once decorated, `initials_decorated` **is** the UDF wrapper, not the original Python function — you can no longer call `initials_decorated("Alice Smith")` directly as plain Python for unit testing without going through Spark. Prefer the function-wrapping style (define the plain function first, wrap separately) specifically so the plain function remains independently testable.

---

## 2. Return Types

Spark **cannot infer** a UDF's return type from Python — you must declare it explicitly, using a `pyspark.sql.types` type (or a DDL string), or it silently defaults to `StringType()`, which is almost never what you want.

```python
from pyspark.sql.types import StringType, IntegerType, DoubleType, BooleanType, ArrayType

@F.udf(returnType=IntegerType())
def age_bucket(age):
    if age is None:
        return None
    return (age // 10) * 10

customers.withColumn("age_bucket", age_bucket(F.col("age"))).show()
```

### Return types beyond scalars

```python
# Returning an array
@F.udf(returnType=ArrayType(StringType()))
def name_parts(full_name):
    if full_name is None:
        return None
    return full_name.split()

# Returning a struct
result_schema = StructType([
    StructField("domain", StringType(), True),
    StructField("is_valid", BooleanType(), True),
])

@F.udf(returnType=result_schema)
def parse_email(email):
    if email is None or "@" not in email:
        return (None, False)
    domain = email.split("@")[1]
    return (domain, True)

customers.withColumn("email_info", parse_email(F.col("email"))) \
    .select("id", "email_info.domain", "email_info.is_valid").show()
```

### Return type edge cases

| Edge case | Behavior |
|---|---|
| **Not specifying a return type** | Defaults to `StringType()`. A UDF returning an `int` will get silently coerced/stringified — a very common, hard-to-spot bug. **Always specify `returnType` explicitly.** |
| **Python function returns a type that doesn't match the declared `returnType`** | Spark does **not** raise an error immediately — the mismatch is often silently coerced to `null` at runtime, per-row, rather than failing the whole job. This makes bad return-type declarations dangerous because they fail *silently*, not loudly. |
| **Returning a Python `dict` for a `MapType` column** | Works, but keys/values must match the declared `MapType(keyType, valueType)` — a dict with mixed-type values will error or coerce unpredictably. |
| **Returning `NaN` for a `DoubleType`/`FloatType` UDF** | Passed through as-is (`NaN`, distinct from `null`) — be careful downstream, since `NaN != NaN` in comparisons and can behave unexpectedly in aggregations/joins. |
| **DDL string instead of type object** | `returnType="int"` or `returnType="struct<domain:string,is_valid:boolean>"` works too — sometimes more concise for complex nested types. |

---

## 3. UDF Registration (for SQL use)

If you want to call your UDF from **Spark SQL** (`spark.sql("SELECT my_udf(col) FROM ...")`), you must **register** it with the SparkSession catalog — a plain `F.udf(...)`-wrapped Python function is only usable from the DataFrame API by default, not automatically visible to SQL.

```python
# Register for use in spark.sql() string queries
spark.udf.register("initials_sql", initials, StringType())

customers.createOrReplaceTempView("customers_view")
spark.sql("SELECT id, name, initials_sql(name) AS initials FROM customers_view").show()
```

**Important distinction:**
```python
udf_obj = F.udf(initials, StringType())          # usable in DataFrame API only
spark.udf.register("initials_sql", initials, StringType())  # usable in BOTH SQL strings AND (via the returned object) DataFrame API
```
`spark.udf.register(...)` actually **returns** a DataFrame-API-usable UDF object too — so if you plan to use a UDF in both SQL and the DataFrame API, register it once and reuse the returned handle rather than defining it twice.

```python
my_udf = spark.udf.register("initials_sql", initials, StringType())
customers.withColumn("initials", my_udf(F.col("name"))).show()   # DataFrame API, same registered UDF
```

### Registration edge cases

| Edge case | Behavior |
|---|---|
| **Registering under a name that already exists** | Silently overwrites the previous registration (last one wins) — no warning, no error. Easy to accidentally shadow a built-in-sounding name. |
| **Re-registering across notebook cell re-runs** | Common in interactive development — harmless, but be aware a stale version can linger if a cell errors out mid-registration before you fix it and re-run. |
| **Scope of registration** | UDFs registered via `spark.udf.register()` are tied to the **current SparkSession** (and, on Databricks, typically the notebook's attached session) — they don't automatically persist across a new `spark-submit` job or a new cluster session. |

> **Databricks note:** On Unity Catalog-enabled workspaces, you can create **persistent SQL UDFs** at the catalog/schema level using `CREATE FUNCTION` in SQL (governed, permissioned, reusable across notebooks/jobs) — a different, more durable mechanism than the session-scoped `spark.udf.register()` shown here. Plain Python `F.udf`-style functions registered via `spark.udf.register()` remain session-scoped even on Databricks; use `CREATE FUNCTION ... AS ...` (Python UDF support varies by DBR version/UC config) if you need a governed, catalog-level function.

---

## 4. UDF Serialization Overhead — Why UDFs Are (Usually) Slow

This is the single most important performance concept in this topic. Understanding it is what tells you *when* a UDF is acceptable and when it isn't.

### What actually happens when a plain Python UDF runs

1. Spark's JVM executor has your DataFrame's rows in **Tungsten's compact binary format** (`UnsafeRow` — see Topic I6, Section 8).
2. To run your Python function, each row must be **serialized out of the JVM**, sent across a socket/pipe to a **separate Python worker process**.
3. The Python worker **deserializes** the row into a native Python object, runs your function **one row at a time**, and serializes the result back.
4. The JVM **deserializes** the result and reinserts it into the Tungsten row format to continue the query.

This round-trip (JVM → serialize → pipe → Python deserialize → compute → serialize → pipe → JVM deserialize) happens **for every single row**, and:
- It bypasses **Tungsten's** memory/CPU efficiency for that portion of the pipeline (Topic I6, Section 8).
- It's an **opaque black box to Catalyst** — filters can't be pushed through it, and it can't be reordered or fused via whole-stage codegen (Topic I6, Section 9).
- Row-at-a-time cross-process calls have real fixed overhead **per row**, independent of how simple the Python logic itself is.

```python
# Even a trivial UDF pays this overhead on every row
@F.udf(returnType=IntegerType())
def add_one(x):
    return x + 1 if x is not None else None

# vs. the equivalent native function, which stays entirely inside the JVM/Tungsten/Catalyst pipeline
customers.withColumn("amount_plus_1_native", F.col("amount") + 1)          # fast
customers.withColumn("amount_plus_1_udf", add_one(F.col("amount").cast("int")))  # slow, same result
```

**Edge case — the overhead scales with row count, not data complexity.** A UDF on 10 rows is unnoticeable. The same UDF on 500 million rows can dominate total job time even if the Python logic itself is a single line — because you're paying fixed per-row serialization cost 500 million times.

---

## 5. Native Spark Alternatives — Prefer These First

Before writing a UDF, always check whether `pyspark.sql.functions` already covers it. It usually does.

| Instead of a UDF for... | Use native function |
|---|---|
| Uppercasing/lowercasing text | `F.upper()`, `F.lower()` |
| String concatenation | `F.concat()`, `F.concat_ws()` |
| Conditional logic | `F.when(...).otherwise(...)` |
| Null handling / defaults | `F.coalesce()`, `F.ifnull()`, `F.nvl()` |
| Extracting substrings/regex | `F.substring()`, `F.regexp_extract()`, `F.regexp_replace()` |
| Date arithmetic | `F.date_add()`, `F.datediff()`, `F.months_between()` |
| Splitting a string into an array | `F.split()` |
| Array operations (map/filter over array elements) | `F.transform()`, `F.filter()`, `F.aggregate()` — **higher-order functions**, see below |
| JSON parsing | `F.from_json()`, `F.get_json_object()` |
| Rounding/math | `F.round()`, `F.ceil()`, `F.floor()`, `F.pow()`, `F.sqrt()` |
| Hashing | `F.sha2()`, `F.md5()`, `F.hash()` |

### Example: rewriting a UDF as native functions

```python
# UDF version (slow)
@F.udf(returnType=StringType())
def normalize_email(email):
    if email is None:
        return None
    return email.strip().lower()

# Native version (fast) — identical result
customers.withColumn("email_norm", F.lower(F.trim(F.col("email"))))
```

### Higher-order functions — the native alternative to array UDFs

A very common (and very avoidable) UDF pattern is looping over array columns in Python. Native **higher-order functions** cover almost all of this:

```python
arr_df = spark.createDataFrame([(1, [10, 20, 30]), (2, [5, None, 15])], ["id", "values"])

# transform() = native "map over array" -- no UDF needed
arr_df.withColumn("doubled", F.transform("values", lambda x: x * 2)).show()

# filter() = native "filter array elements"
arr_df.withColumn("non_null", F.filter("values", lambda x: x.isNotNull())).show()

# aggregate() = native "reduce over array"
arr_df.withColumn(
    "total", F.aggregate("values", F.lit(0), lambda acc, x: acc + F.coalesce(x, F.lit(0)))
).show()
```

**Edge case — when a UDF genuinely is needed:** Complex parsing logic with many branches, calling an external Python library with no Spark-native equivalent (e.g., a specific NLP tokenizer, a custom hashing/encryption scheme, complex regex-adjacent business rules that native functions can't express cleanly), or logic that's fundamentally row-by-row stateful in a way native vectorized functions don't support. In those cases: use a UDF, but prefer a **Pandas UDF** over a plain Python UDF (next section) whenever possible.

---

## 6. Pandas UDF (Vectorized UDF) — The Better Middle Ground

A **Pandas UDF** (formerly called "Vectorized UDF") uses **Apache Arrow** to transfer data between the JVM and Python in **batches** (as Pandas Series/DataFrames), instead of row-by-row — dramatically reducing the serialization overhead described in Section 4.

```python
from pyspark.sql.functions import pandas_udf
import pandas as pd

@pandas_udf(DoubleType())
def amount_with_tax(amount: pd.Series) -> pd.Series:
    # Runs on a whole batch (Pandas Series) at once, not row by row
    return amount * 1.18

customers.withColumn("amount_with_tax", amount_with_tax(F.col("amount"))).show()
```

**Why this is faster:** Arrow serializes an entire **batch** of rows into a compact columnar format in one operation, the Python side operates on that batch using **vectorized Pandas/NumPy operations** (fast, compiled C code under the hood — not a Python-level per-row loop), and the result batch is serialized back in one shot. Far fewer serialization round-trips, and the actual computation itself is vectorized rather than interpreted row-by-row.

### Enabling Arrow (usually on by default in modern Spark, but verify)

```python
print(spark.conf.get("spark.sql.execution.arrow.pyspark.enabled"))   # should be "true"
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
```

### Series-to-Series Pandas UDF (the most common type — shown above)
Input: one or more `pd.Series`. Output: one `pd.Series` of the same length. This is the direct vectorized replacement for a scalar row-wise UDF.

```python
@pandas_udf(StringType())
def normalize_email_pandas(email: pd.Series) -> pd.Series:
    return email.str.strip().str.lower()   # vectorized Pandas string ops, not a Python loop

customers.withColumn("email_norm", normalize_email_pandas(F.col("email"))).show()
```

### Pandas UDF edge cases

| Edge case | Behavior |
|---|---|
| **Batch size** | Controlled by `spark.sql.execution.arrow.maxRecordsPerBatch` (default 10,000) — the function is called once per batch of up to this many rows, not once per row and not once for the whole partition. Your function's logic must handle a `pd.Series` of *any* length up to this max, not assume a fixed size. |
| **Nulls within a batch** | Represented as Pandas `NaN`/`None` inside the Series — your vectorized logic must handle them (e.g., `.str` accessor methods on Pandas generally propagate nulls correctly, but custom arithmetic might not without an explicit `.fillna()` or null check). |
| **Non-vectorized code inside a Pandas UDF** | Writing a Python `for` loop over the incoming Series **defeats the purpose** — you get Arrow's batch-transfer speedup but lose the vectorized-computation speedup. Always use Pandas/NumPy vector operations inside the function body. |
| **Returning a Series of the wrong length** | Raises an error at runtime — the returned Series **must** exactly match the input batch's length; you cannot filter/drop rows inside a Series-to-Series Pandas UDF. |
| **Type mismatches between declared `returnType` and actual Pandas dtype** | Arrow attempts a cast; incompatible casts (e.g., a UDF returning Python strings for a declared `DoubleType()`) raise an error rather than silently coercing, unlike plain UDFs — a genuinely useful improvement in strictness. |

---

## 7. Grouped Pandas UDF (Concept)

A **Grouped Map Pandas UDF** operates on an **entire group** (from a `groupBy()`) as a **single Pandas DataFrame** at once — useful for per-group logic that's naturally expressed with Pandas (e.g., per-group normalization, per-group model scoring, custom per-group statistics not covered by native `agg()`).

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

output_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("amount_pct_of_group", DoubleType(), True),
])

# Note: grouping column here is illustrative ("age_bucket"); using applyInPandas (modern API)
def normalize_within_group(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.copy()
    total = pdf["amount"].sum()
    pdf["amount_pct_of_group"] = pdf["amount"] / total if total else None
    return pdf[["id", "name", "amount", "amount_pct_of_group"]]

grouped_result = (
    customers
    .withColumn("age_bucket", (F.coalesce(F.col("age"), F.lit(0)) / 10).cast("int") * 10)
    .groupBy("age_bucket")
    .applyInPandas(normalize_within_group, schema=output_schema)
)
grouped_result.show()
```

**API note:** The modern, recommended API is `DataFrame.groupBy(...).applyInPandas(func, schema)`. The older `@pandas_udf(..., PandasUDFType.GROUPED_MAP)` decorator style still works but is considered legacy/deprecated in favor of `applyInPandas`.

### Grouped Pandas UDF edge cases

| Edge case | Behavior |
|---|---|
| **Entire group must fit in memory on one executor** | Unlike a Series-to-Series Pandas UDF (which processes small batches), a grouped UDF materializes the **whole group** as one Pandas DataFrame in memory — a very large/skewed group (Topic I3's skew problem) can cause **executor OOM**. |
| **Schema must be declared upfront and match exactly** | The function's returned Pandas DataFrame's columns/order/types must match the declared `schema` — mismatches raise a runtime error, not a silent coercion. |
| **Grouping key is not automatically included in the function's input** | The Pandas DataFrame passed to your function contains all columns of that group **except** it does NOT automatically append derived info about which group it is — if you need the group key inside the function, make sure it's one of the actual columns in the DataFrame (as in the example, `age_bucket` is a real column, not injected magically). |
| **Empty groups** | If grouping produces zero rows for a particular key combination (rare, but possible after certain filter+group combinations), the function may not be called for that "group" at all — there's no group to iterate. |

---

## 8. Iterator Pandas UDF (Concept)

An **Iterator of Series → Iterator of Series** Pandas UDF processes a *stream* of batches within a partition, rather than a single Series at a time — primarily useful when you need to do **expensive setup once per partition** (e.g., loading a large ML model into memory) rather than repeating that setup for every batch.

```python
from typing import Iterator

@pandas_udf(DoubleType())
def scale_amount_iter(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
    # Expensive one-time setup happens ONCE here, before the loop --
    # e.g., loading a model, opening a connection, compiling a regex
    scale_factor = 1.18   # stand-in for something expensive to compute/load once

    for batch in batches:
        yield batch * scale_factor

customers.withColumn("amount_scaled", scale_amount_iter(F.col("amount"))).show()
```

**Why this exists / when to reach for it:** A regular Series-to-Series Pandas UDF is called once **per batch** — if your function needs to load a 2GB model from disk, a naive implementation would reload that model on **every batch call**, which is wasteful. The Iterator variant lets you do that expensive setup **once per partition** (outside the `for batch in batches` loop), then reuse it across every batch within that partition.

### Iterator Pandas UDF edge cases

| Edge case | Behavior |
|---|---|
| **Setup code placement matters** | Code **before** the `for batch in batches:` loop runs once per partition (correct place for model loading). Code **inside** the loop runs once per batch (same as a regular Pandas UDF) — misplacing expensive setup inside the loop defeats the entire purpose of choosing this UDF type. |
| **Must yield, not return, per batch** | The function signature is a **generator** (`Iterator[pd.Series] -> Iterator[pd.Series]`) — you `yield` a transformed Series for each incoming batch, not `return` a single value. |
| **Multiple input columns** | Also supported as `Iterator[Tuple[pd.Series, ...]] -> Iterator[pd.Series]` when the UDF takes multiple columns — each yielded item still corresponds to one full batch's worth of output. |
| **Partition-level state isn't shared across partitions** | Each partition's task runs in its own Python worker process — expensive setup done "once per partition" still repeats **once per partition**, not truly once globally across the whole job. For very high partition counts, this can still mean many redundant model loads; balance against Topic I3's partition-count/sizing guidance. |

---

## 9. UDF Limitations (General)

| Limitation | Detail |
|---|---|
| **No Catalyst optimization visibility** | Filters can't be pushed through a UDF call; predicate/column pruning stops "seeing" through it (Topic I6, Section 7). |
| **No whole-stage codegen fusion** | A UDF call breaks the generated-code chain for that portion of the plan (Topic I6, Section 9). |
| **Can't easily use closures over large objects** | Capturing a large object (e.g., a big dictionary or dataframe) inside a UDF closure means Spark must **serialize and ship that object to every task** — for large closures, this is slow and memory-heavy; prefer a **broadcast variable** instead for shared read-only data. |
| **Exceptions inside a UDF fail the whole task/job** | An unhandled Python exception on a single "bad" row (e.g., unexpected `None`, malformed string) crashes the task (and, after retries, the job) — always defensively handle `None`/malformed inputs inside UDF logic rather than assuming clean data. |
| **Return type is not inferred, must be declared** | Covered in Section 2 — the most common source of silent bugs. |
| **Cannot directly access other DataFrame columns not passed as arguments** | A UDF only sees the specific column(s) you pass into it as parameters — it cannot reach back into the full row or DataFrame implicitly (though `F.udf` can accept a `Row`/`struct` if you explicitly pass `F.struct(*cols)`). |
| **Harder to unit test / debug within Spark's distributed context** | Stack traces from UDF failures are wrapped in Spark's executor/Python-worker error reporting, often noisier than a plain Python traceback — see Section 12 for the recommended workaround (test the plain function separately). |

```python
# Broadcast variable example -- correct way to share large read-only lookup data with a UDF
lookup = {"IN": "India", "US": "USA", "UK": "United Kingdom"}
lookup_bc = spark.sparkContext.broadcast(lookup)

@F.udf(returnType=StringType())
def country_name(code):
    if code is None:
        return None
    return lookup_bc.value.get(code, "Unknown")

customers.withColumn("country_dummy", F.lit("IN")) \
    .withColumn("country_name", country_name(F.col("country_dummy"))).show()
```

---

## 10. Performance Implications — Summary Comparison

| Approach | Relative speed | Catalyst-visible? | Tungsten-friendly? | Best for |
|---|---|---|---|---|
| **Native `pyspark.sql.functions`** | Fastest | Yes (fully optimized/pushed-down) | Yes | Anything a built-in covers — always prefer this first |
| **Higher-order functions** (`transform`, `filter`, `aggregate` on arrays) | Fast | Yes | Yes | Array/map column logic that would otherwise need a UDF loop |
| **Pandas UDF (Series-to-Series)** | Moderate–Fast | No (still opaque), but batched I/O | Partial (Arrow-batched, vectorized compute) | Row-wise logic with no native equivalent, especially numeric/Pandas-friendly ops |
| **Iterator Pandas UDF** | Moderate–Fast | No | Partial | Same as above **plus** expensive one-time-per-partition setup (e.g., ML model loading) |
| **Grouped Pandas UDF (`applyInPandas`)** | Moderate (depends on group size) | No | Partial | Per-group custom logic not expressible via native `agg()` |
| **Plain Python UDF (row-at-a-time)** | Slowest | No | No (full serialize/deserialize per row) | Last resort — only when nothing above can express the logic |

**Rule of thumb, in priority order:** native functions → higher-order functions → Pandas UDF → plain Python UDF.

---

## 11. Testing UDFs

The cleanest approach: **keep the plain Python function separate from its Spark wrapper**, so you can unit test the actual logic without spinning up Spark at all.

```python
# logic.py -- plain Python, no Spark dependency, fully unit-testable
def initials(full_name):
    if full_name is None:
        return None
    parts = full_name.strip().split()
    return "".join(p[0].upper() for p in parts if p)

# --- plain unit test, no SparkSession needed, fast ---
def test_initials():
    assert initials("Alice Smith") == "AS"
    assert initials(None) is None
    assert initials("  ") == ""       # edge case: whitespace-only input
    assert initials("madonna") == "M" # edge case: single-word name

test_initials()
print("All plain-Python tests passed")
```

```python
# spark_udfs.py -- thin Spark wrapper around the tested logic
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
initials_udf = F.udf(initials, StringType())
```

### Integration-level testing (verifying the Spark wrapper itself)

```python
def test_initials_udf_integration():
    test_df = spark.createDataFrame([("Alice Smith",), (None,), ("  ",)], ["name"])
    result = test_df.withColumn("initials", initials_udf(F.col("name"))).collect()
    assert result[0]["initials"] == "AS"
    assert result[1]["initials"] is None
    assert result[2]["initials"] == ""

test_initials_udf_integration()
print("Integration test passed")
```

### Testing edge cases specifically worth covering
- **All-null column** — does the UDF handle a column that's entirely `None` without crashing?
- **Empty DataFrame (0 rows)** — the UDF should simply not be called; verify no error on an empty input.
- **Extreme/boundary values** — very long strings, `0`, negative numbers, empty strings vs. `None` (these are different!).
- **Type edge cases in Pandas UDFs** — a batch that's *entirely* `NaN`/`None`, since some vectorized Pandas operations behave differently on all-null Series than on partially-null ones.

**Edge case — don't skip the integration test entirely:** Unit-testing only the plain function catches logic bugs, but **not** UDF-registration bugs (wrong `returnType`, wrong column passed, serialization issues with certain object types) — those only surface when actually run through Spark, so keep a lightweight integration test alongside the plain-Python unit tests.

> **Databricks note:** For CI/testing on Databricks, consider running the plain-Python unit tests (no Spark needed) as fast, cheap tests in any standard Python CI runner, and reserve actual cluster-based integration tests (using a small job cluster or Databricks Connect) for verifying the Spark-wrapped behavior — this keeps most of your test suite fast and avoids spinning up compute for every trivial logic check.

---

## 12. Quick Reference / Cheat Sheet

```python
# --- Plain Python UDF ---
from pyspark.sql.types import StringType
my_udf = F.udf(my_python_func, StringType())          # explicit returnType always
df.withColumn("out", my_udf(F.col("in")))

# --- Registration for SQL use ---
spark.udf.register("my_udf_sql", my_python_func, StringType())
spark.sql("SELECT my_udf_sql(col) FROM view")

# --- Pandas UDF (Series-to-Series) ---
from pyspark.sql.functions import pandas_udf
@pandas_udf(DoubleType())
def scale(x: pd.Series) -> pd.Series:
    return x * 1.1

# --- Iterator Pandas UDF (expensive one-time setup per partition) ---
from typing import Iterator
@pandas_udf(DoubleType())
def scale_iter(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
    setup_once = 1.1          # expensive setup here, once per partition
    for batch in batches:
        yield batch * setup_once

# --- Grouped Pandas UDF ---
df.groupBy("key").applyInPandas(my_pandas_group_func, schema=output_schema)

# --- Broadcast variable (for large read-only lookups inside a UDF) ---
bc = spark.sparkContext.broadcast(my_large_dict)
# inside UDF: bc.value.get(key)

# --- Config ---
spark.conf.get("spark.sql.execution.arrow.pyspark.enabled")          # should be "true"
spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch")        # default 10000

# --- Prefer these BEFORE writing any UDF ---
F.when(...).otherwise(...)      # conditionals
F.coalesce(...)                 # null defaults
F.regexp_extract/replace(...)   # string/regex logic
F.transform/filter/aggregate(...)  # array logic
F.from_json(...)                # JSON parsing
```

---

## 13. Common Pitfalls Summary (Interview-Style Recap)

1. **Reaching for a UDF before checking `pyspark.sql.functions`** — most "I need a UDF for this" cases are already covered natively (Section 5).
2. **Not specifying `returnType`** — silently defaults to `StringType()`, causing quiet, hard-to-trace bugs.
3. **Assuming a return-type mismatch will error** — plain UDFs often silently coerce to `null` instead of failing loudly.
4. **Writing a Python `for` loop inside a Pandas UDF** — defeats vectorization; use Pandas/NumPy vector operations on the whole Series/DataFrame instead.
5. **Capturing large objects in a UDF closure instead of using a broadcast variable** — ships the object to every task repeatedly, slow and memory-heavy.
6. **Placing expensive setup (model loading) inside the per-batch loop of an Iterator Pandas UDF** — should be done once, before the loop, per partition.
7. **Not handling `None`/nulls defensively inside UDF logic** — an unhandled exception on one bad row can fail the entire task/job.
8. **Testing only through Spark, or only in plain Python, not both** — plain-Python tests catch logic bugs fast and cheap; a lightweight Spark integration test catches registration/type/wrapper bugs that plain-Python tests can't see.
9. **Forgetting that grouped Pandas UDFs materialize an entire group in memory** — a skewed group (Topic I3) can OOM an executor even if the overall dataset is modest.

---

*End of Topic I9. Same exhaustive, edge-case-first format as I3 and I6 — let me know the next topic and I'll continue the sequence.*
