# PySpark: NULLs, Duplicates & Data Quality — A Complete Beginner's Guide

This guide is written to be run **locally**, top to bottom, in a Jupyter notebook or a `.py`
script. Every topic has: a plain-English explanation, several runnable examples, and edge
cases that trip beginners up.

---

## 0. Local Setup

You need Java (Spark runs on the JVM) and PySpark itself.

```bash
# Check Java (Spark 3.5+ needs Java 8/11/17)
java -version

# Install PySpark (latest stable as of writing: 3.5.x)
pip install pyspark==3.5.1
```

Every example below assumes this boilerplate at the top of your script:

```python
from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("nulls-duplicates-dataquality")
    .master("local[*]")          # use all local cores
    .config("spark.sql.shuffle.partitions", "4")  # keep local runs fast/small
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")  # quieter logs, easier to read output
```

Keep this `spark` session alive across all sections — just paste new code below it.

---

## 1. NULL Semantics (the foundation for everything else)

Spark SQL uses **three-valued logic**: every boolean expression evaluates to `TRUE`,
`FALSE`, or **`UNKNOWN` (i.e., `NULL`)**. This is the single most important concept —
almost every "why didn't my filter work?" bug traces back to it.

Key rules to memorize:

| Expression | Result |
|---|---|
| `NULL = NULL` | `NULL` (not `TRUE`!) |
| `NULL <> NULL` | `NULL` |
| `NULL = 5` | `NULL` |
| `1 + NULL` | `NULL` |
| `'a' \|\| NULL` | `NULL` |
| `NULL AND FALSE` | `FALSE` (short-circuits) |
| `NULL AND TRUE` | `NULL` |
| `NULL OR TRUE` | `TRUE` (short-circuits) |
| `NULL OR FALSE` | `NULL` |
| `NOT NULL` | `NULL` |

A `WHERE`/`filter` only keeps rows where the condition is `TRUE`. Rows evaluating to
`NULL` are **dropped silently**, just like `FALSE` rows — this is the #1 source of
"missing rows" bugs.

### Example 1.1 — filtering with `=` silently drops nulls

```python
df = spark.createDataFrame(
    [(1, "A"), (2, None), (3, "A"), (4, None)],
    ["id", "grp"]
)
df.show()
# +---+----+
# | id| grp|
# +---+----+
# |  1|   A|
# |  2|null|
# |  3|   A|
# |  4|null|
# +---+----+

# WRONG expectation: "give me everything that is not A"
df.filter(df.grp != "A").show()
# +---+----+
# | id| grp|
# +---+----+
# +---+----+
# EMPTY! Because (None != "A") evaluates to NULL, not TRUE, so both null rows vanish.
```

### Example 1.2 — arithmetic and string ops propagate NULL

```python
df2 = spark.createDataFrame([(10, None), (None, 5), (3, 4)], ["a", "b"])
df2.withColumn("sum", F.col("a") + F.col("b")).show()
# a=10,b=null -> sum=null
# a=null,b=5  -> sum=null
# a=3,b=4     -> sum=7
```

### Example 1.3 — null-safe equality: `<=>` / `eqNullSafe`

Use this when you actually want `NULL = NULL` to be `TRUE`.

```python
df.filter(df.grp.eqNullSafe("A")).show()      # only exact matches to "A"
df.filter(~df.grp.eqNullSafe("A")).show()     # everything NOT "A", INCLUDING nulls
# +---+----+
# | id| grp|
# +---+----+
# |  2|null|
# |  4|null|
# +---+----+
```

### Example 1.4 — `CASE WHEN` / `when/otherwise` and NULL conditions

```python
df.withColumn(
    "flag",
    F.when(F.col("grp") == "A", "yes").otherwise("no")
).show()
# Careful: null rows fall into "otherwise" -> "no", NOT because grp is "not A" logically,
# but because (null == "A") is not TRUE, so it falls through.
```

### Edge cases

- `NULL` is **not** the same as an empty string `""` or `NaN` (floating point Not-a-Number).
  `NaN` follows IEEE rules (`NaN != NaN` is `TRUE` in Spark, unlike SQL NULL semantics)
  and Spark actually treats `NaN` as **larger than everything including NULL** when
  sorting, and `NaN = NaN` is `TRUE` in Spark's equality (Spark special-cases this,
  differing from standard IEEE 754!). Don't assume `isnan()` and `isNull()` are
  interchangeable.

```python
df3 = spark.createDataFrame([(1.0,), (float('nan'),), (None,)], ["x"])
df3.select("x", F.isnull("x").alias("is_null"), F.isnan("x").alias("is_nan")).show()
# +----+-------+------+
# |   x|is_null|is_nan|
# +----+-------+------+
# | 1.0|  false| false|
# | NaN|  false|  true|
# |null|   true|  null|   <- isnan(null) returns null, not false! (in older Spark versions
#                            this can even error on non-double columns)
# +----+-------+------+
```

---

## 2. `isNull()` / `isNotNull()`

The correct, null-safe way to test for nullness (never use `== None` or `= NULL`).

### Example 2.1 — basic filtering

```python
df.filter(df.grp.isNull()).show()      # rows where grp IS NULL
df.filter(df.grp.isNotNull()).show()   # rows where grp IS NOT NULL

# Equivalent SQL-style
df.filter("grp IS NULL").show()
df.filter("grp IS NOT NULL").show()
```

### Example 2.2 — using it inside `select` / `withColumn` to build flags

```python
df.withColumn("grp_missing", F.col("grp").isNull()).show()
```

### Example 2.3 — counting nulls per column (very common real task)

```python
from pyspark.sql.functions import col, sum as spark_sum, when

null_counts = df.select(
    [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns]
)
null_counts.show()
```

### Example 2.4 — combining with other conditions

```python
# rows where grp is null OR id is even
df.filter(df.grp.isNull() | (df.id % 2 == 0)).show()

# rows where grp is NOT null AND id > 1
df.filter(df.grp.isNotNull() & (df.id > 1)).show()
```

### Edge case: `isNull()` on a whole expression, not just a column

```python
df2.filter((F.col("a") + F.col("b")).isNull()).show()
# catches rows where the SUM is null (i.e., either a or b was null)
```

### Edge case: common mistake — using Python `is None` on a Column object

```python
# WRONG — this checks if the Column object itself is None, always False, doesn't run per-row
df.filter(df.grp == None)   # returns NULL for every row -> filters everything out silently!
```

---

## 3. `fillna` / `na.fill` (filling nulls with default values)

`df.fillna(...)` and `df.na.fill(...)` are **identical** — `fillna` is just a shortcut for
`na.fill`. Both support 3 call patterns.

### Example 3.1 — single value applied to all compatible columns

```python
df4 = spark.createDataFrame(
    [(1, "A", 10.0), (2, None, None), (3, "B", 30.0), (None, None, None)],
    ["id", "grp", "amount"]
)

# Fills ALL string columns with "unknown" (numeric columns untouched, type mismatch)
df4.fillna("unknown").show()

# Fills ALL numeric columns with 0 (string columns untouched)
df4.fillna(0).show()
```

### Example 3.2 — dict form: different fill value per column (most common in practice)

```python
df4.fillna({"grp": "unknown", "amount": 0.0, "id": -1}).show()
# +---+-------+------+
# | id|    grp|amount|
# +---+-------+------+
# |  1|      A|  10.0|
# |  2|unknown|   0.0|
# |  3|      B|  30.0|
# | -1|unknown|   0.0|
# +---+-------+------+
```

### Example 3.3 — restricting to a `subset` of columns

```python
df4.na.fill("unknown", subset=["grp"]).show()   # only touches grp, leaves amount null
```

### Example 3.4 — filling with an aggregate (e.g., column mean) — very common pattern

```python
mean_amount = df4.select(F.mean("amount")).first()[0]
df4.na.fill({"amount": mean_amount}).show()
```

### Example 3.5 — forward logic Spark does NOT do natively

`fillna` only fills with a **constant** you supply — it has no "forward fill from
previous row" mode like pandas. To forward-fill you need a window function:

```python
w = Window.orderBy("id").rowsBetween(Window.unboundedPreceding, 0)
df4.withColumn(
    "grp_ffill",
    F.last("grp", ignorenulls=True).over(w)
).show()
```

### Edge cases

- Type mismatch: `df.fillna("x", subset=["amount"])` where `amount` is numeric — Spark
  silently **ignores** it (no error), because the fill value's type doesn't match the
  column's type.
- `fillna(0)` will NOT fill boolean or complex/struct/array columns.
- Filling does **not** touch `NaN` for float columns unless you also handle it — `NaN` is
  a value, not a null, though `fillna` in Spark actually *does* replace `NaN` for numeric
  types too (unlike `isNull`). Verify on your version:

```python
df5 = spark.createDataFrame([(1.0,), (float('nan'),), (None,)], ["x"])
df5.na.fill(0.0).show()   # both NaN and null become 0.0 in most Spark versions
```

---

## 4. `dropna` / `na.drop` (removing rows containing nulls)

`dropna` is a shortcut for `na.drop` — same signature: `how`, `thresh`, `subset`.

### Example 4.1 — default behavior: drop row if **any** column is null

```python
df4.dropna().show()
# Only the row (3, "B", 30.0) survives if all 3 columns must be non-null,
# plus (1, "A", 10.0)
```

### Example 4.2 — `how="all"`: drop row only if **every** column is null

```python
df4.dropna(how="all").show()
# Drops only the fully-null row (None, None, None)
```

### Example 4.3 — `subset`: only consider specific columns

```python
df4.dropna(subset=["grp"]).show()          # drop rows where grp is null, ignore other cols
df4.dropna(how="all", subset=["grp", "amount"]).show()
```

### Example 4.4 — `thresh`: keep row if it has at least N non-null values

```python
df4.dropna(thresh=2).show()
# keeps rows with at least 2 non-null columns out of 3
```

### Edge cases

- `dropna()` with no args is equivalent to `dropna(how="any")` — beginners often expect
  `"all"` by default and get surprised when most of their data disappears.
- `thresh` overrides `how` if both given.
- Dropping nulls changes row counts — always `df.count()` before/after in production
  pipelines and log how many rows were dropped, otherwise silent data loss goes unnoticed.

```python
before = df4.count()
cleaned = df4.dropna()
after = cleaned.count()
print(f"Dropped {before - after} of {before} rows ({(before-after)/before:.1%})")
```

---

## 5. `coalesce()` (first non-null value across columns)

**Do not confuse this with `DataFrame.coalesce(numPartitions)`** (partition reduction) —
same word, completely different function. Here we mean `pyspark.sql.functions.coalesce`,
which returns the first non-null value from a list of columns/expressions, left to right.

### Example 5.1 — basic fallback chain

```python
df6 = spark.createDataFrame(
    [(1, "primary@x.com", None, None),
     (2, None, "secondary@x.com", None),
     (3, None, None, "fallback@x.com"),
     (4, None, None, None)],
    ["id", "primary_email", "secondary_email", "fallback_email"]
)

df6.withColumn(
    "best_email",
    F.coalesce("primary_email", "secondary_email", "fallback_email")
).show(truncate=False)
# id=4 -> best_email stays null (all inputs were null)
```

### Example 5.2 — coalesce with a literal default at the end

```python
df6.withColumn(
    "best_email",
    F.coalesce("primary_email", "secondary_email", "fallback_email", F.lit("no-email@x.com"))
).show(truncate=False)
```

### Example 5.3 — using coalesce inside arithmetic to treat null as zero

```python
df7 = spark.createDataFrame([(1, 100, None), (2, None, 50)], ["id", "a", "b"])
df7.withColumn("total", F.coalesce("a", F.lit(0)) + F.coalesce("b", F.lit(0))).show()
# id=1 -> 100+0=100 ; id=2 -> 0+50=50
# (compare to plain a+b, which would give NULL for both rows — see Section 1.2)
```

### Edge case: `coalesce` vs `fillna`

`fillna` fills nulls **within one column** with a constant/dict of constants.
`coalesce` picks the first non-null **across several columns/expressions**, and each
input can itself be a computed expression. They solve different problems and are often
combined.

---

## 6. Nulls in Expressions (general rules + practical patterns)

### Example 6.1 — string concatenation

```python
df8 = spark.createDataFrame([("John", "Doe"), ("Jane", None)], ["first", "last"])
df8.withColumn("full_name", F.concat_ws(" ", "first", "last")).show()
# concat_ws SKIPS nulls -> "Jane" (no trailing space)

df8.withColumn("full_name_raw", F.concat("first", "last")).show()
# plain concat() returns NULL for the whole thing if ANY input is null!
```

### Example 6.2 — comparisons in `WHERE` vs `CASE WHEN`

```python
df8.withColumn(
    "has_last_name",
    F.when(F.col("last").isNotNull() & (F.col("last") != ""), True).otherwise(False)
).show()
```

### Example 6.3 — `IN` clause and NULL

```python
df9 = spark.createDataFrame([(1,), (2,), (None,)], ["x"])
df9.filter(F.col("x").isin([1, 2])).show()
# only rows 1 and 2 — null never matches IN, and never matches NOT IN either!

df9.filter(~F.col("x").isin([1, 2])).show()
# EMPTY, not "row with null" — because NOT (NULL) is still NULL
```

### Example 6.4 — `LIKE` / regex on null strings

```python
df10 = spark.createDataFrame([("abc",), (None,)], ["s"])
df10.filter(F.col("s").like("a%")).show()      # null row silently excluded
```

### Edge case: sorting nulls

```python
df.orderBy("grp").show()                     # nulls sort FIRST by default in Spark
df.orderBy(F.col("grp").desc()).show()        # nulls sort LAST here
df.orderBy(F.col("grp").asc_nulls_last()).show()   # explicit control
df.orderBy(F.col("grp").desc_nulls_first()).show()
```

---

## 7. Nulls in Aggregations

### Example 7.1 — `count(col)` ignores nulls, `count(*)` does not

```python
df.select(
    F.count("*").alias("count_star"),      # counts ALL rows including nulls
    F.count("grp").alias("count_grp"),     # counts only non-null grp values
    F.countDistinct("grp").alias("count_distinct_grp")  # nulls excluded here too
).show()
```

### Example 7.2 — `sum`, `avg`, `min`, `max` all skip nulls automatically

```python
df4.select(
    F.sum("amount").alias("total"),
    F.avg("amount").alias("average"),   # averages only over non-null rows, NOT /total_rows
    F.min("amount"), F.max("amount")
).show()
```

**Common trap:** `avg` divides by the count of *non-null* values, not the total row
count. If you want "average including nulls treated as zero," you must `coalesce` first.

```python
df4.select(
    F.avg(F.coalesce("amount", F.lit(0.0))).alias("avg_treating_null_as_zero")
).show()
```

### Example 7.3 — `groupBy` with null as a group key

```python
df.groupBy("grp").count().show()
# +----+-----+
# | grp|count|
# +----+-----+
# |   A|    2|
# |null|    2|   <- Spark DOES group nulls together into their own bucket
# +----+-----+
```

### Example 7.4 — `collect_list` / `collect_set` drop nulls automatically

```python
df.groupBy().agg(F.collect_list("grp").alias("all_grps")).show(truncate=False)
# result: ["A", "A"]  -- the two nulls are silently omitted
```

### Example 7.5 — `first` / `last` with `ignorenulls`

```python
w = Window.partitionBy().orderBy("id")
df.select(
    F.first("grp", ignorenulls=True).over(w).alias("first_non_null"),
    F.last("grp", ignorenulls=True).over(w).alias("running_last_non_null")
).show()
```

---

## 8. Nulls in Joins

This is where beginners get burned most often — **null join keys never match**, in any
join type, including with themselves.

### Example 8.1 — inner join: null keys are always dropped

```python
left = spark.createDataFrame([(1, "a"), (2, "b"), (None, "c")], ["id", "val_l"])
right = spark.createDataFrame([(1, "x"), (None, "y"), (3, "z")], ["id", "val_r"])

left.join(right, on="id", how="inner").show()
# +---+-----+-----+
# | id|val_l|val_r|
# +---+-----+-----+
# |  1|    a|    x|
# +---+-----+-----+
# The two null-id rows do NOT match each other, even though both are "id IS NULL"!
```

### Example 8.2 — left join: unmatched (including null-key) rows keep nulls on the right side

```python
left.join(right, on="id", how="left").show()
# +----+-----+-----+
# |  id|val_l|val_r|
# +----+-----+-----+
# |   1|    a|    x|
# |   2|    b| null|
# |null|    c| null|
# +----+-----+-----+
```

### Example 8.3 — full outer join: shows unmatched rows from both sides separately

```python
left.join(right, on="id", how="full").show()
# both null-id rows appear as SEPARATE rows, not merged
```

### Example 8.4 — null-safe join using `eqNullSafe` (rarely needed, but useful to know)

```python
left.join(right, left.id.eqNullSafe(right.id), how="inner").show()
# +----+-----+----+-----+
# |  id|val_l|  id|val_r|
# +----+-----+----+-----+
# |   1|    a|   1|    x|
# |null|    c|null|    y|
# +----+-----+----+-----+
# NOW the null keys match each other, because <=> treats NULL=NULL as TRUE
```

### Edge case: filtering after a left join

```python
# Common mistake: trying to find "unmatched" rows with = instead of isNull
left.join(right, on="id", how="left") \
    .filter(F.col("val_r").isNull()) \
    .show()
# correct way to find left-only (anti-join style) rows
# Even better/faster: use how="left_anti"
left.join(right, on="id", how="left_anti").show()
```

---

## 9. Duplicate Detection

"Duplicate" can mean two different things: **exact full-row duplicates**, or
**duplicate keys** (same business key, different other columns). Always clarify which
one you need.

### Example 9.1 — detecting exact full-row duplicates

```python
df11 = spark.createDataFrame(
    [(1, "A", 100), (1, "A", 100), (2, "B", 200), (3, "C", 300), (3, "C", 999)],
    ["id", "name", "score"]
)

# Total rows vs distinct rows tells you if duplicates exist at all
print("total:", df11.count(), "distinct:", df11.distinct().count())

# Show the actual duplicate rows (appearing 2+ times, identical across ALL columns)
df11.groupBy(df11.columns).count().filter("count > 1").show()
```

### Example 9.2 — detecting duplicate *keys* (id repeated, values may differ)

```python
df11.groupBy("id").count().filter("count > 1").show()
# +---+-----+
# | id|count|
# +---+-----+
# |  1|    2|
# |  3|    2|
# +---+-----+
# Note id=1 rows are IDENTICAL, id=3 rows have the SAME id but DIFFERENT score —
# these are different problems (true dupes vs conflicting records)
```

### Example 9.3 — joining back to inspect which key duplicates are "true" dupes

```python
dupe_keys = df11.groupBy("id").count().filter("count > 1").select("id")
df11.join(dupe_keys, on="id", how="inner").orderBy("id").show()
```

### Edge case: nulls in duplicate detection

```python
df12 = spark.createDataFrame([(1, None), (1, None), (2, "x")], ["id", "val"])
df12.distinct().show()
# +---+----+
# | id| val|
# +---+----+
# |  1|null|
# |  2|   x|
# +---+----+
# distinct() DOES treat two nulls as equal for dedup purposes (unlike = comparisons!)
# This is a special case: dedup/groupBy/distinct use "null-safe" equality internally.
```

---

## 10. Keeping / Removing Duplicates

### Example 10.1 — `distinct()`: dedups considering ALL columns

```python
df11.distinct().show()
```

### Example 10.2 — `dropDuplicates()` with no args == `distinct()`

```python
df11.dropDuplicates().show()
```

### Example 10.3 — `dropDuplicates(subset=[...])`: dedup on specific columns only

Keeps an **arbitrary** row per group (Spark does not guarantee which one — this trips
people up who expect "first" or "last").

```python
df11.dropDuplicates(subset=["id"]).show()
# keeps ONE row per id, but WHICH row is not guaranteed/deterministic across runs
```

### Example 10.4 — deterministic "keep the row with max score per id" using a Window

This is the correct, production-safe way to control exactly which duplicate survives.

```python
w = Window.partitionBy("id").orderBy(F.col("score").desc())
ranked = df11.withColumn("rn", F.row_number().over(w))
kept = ranked.filter(F.col("rn") == 1).drop("rn")
kept.show()
```

### Example 10.5 — "keep first by a timestamp" pattern (very common in ETL)

```python
events = spark.createDataFrame(
    [(1, "2024-01-01", "v1"), (1, "2024-01-05", "v2"), (2, "2024-02-01", "v1")],
    ["id", "event_date", "value"]
)
w2 = Window.partitionBy("id").orderBy(F.col("event_date").asc())   # earliest first
events.withColumn("rn", F.row_number().over(w2)) \
      .filter("rn = 1").drop("rn").show()   # keeps EARLIEST record per id

w3 = Window.partitionBy("id").orderBy(F.col("event_date").desc())  # latest first
events.withColumn("rn", F.row_number().over(w3)) \
      .filter("rn = 1").drop("rn").show()   # keeps LATEST record per id
```

### Example 10.6 — removing duplicates entirely (drop ALL copies of a duplicated key)

```python
counts = df11.groupBy("id").count()
uniques_only = df11.join(counts.filter("count = 1").select("id"), on="id", how="inner")
uniques_only.show()
# only keeps rows whose id appears exactly once anywhere
```

### Edge cases

- `dropDuplicates` is **not** ordering-stable in a distributed cluster — never rely on
  "the first row Spark sees" without an explicit `orderBy` + window/`row_number`.
- `distinct()`/`dropDuplicates()` can be expensive (triggers a full shuffle) — on large
  data, prefer `dropDuplicates(subset=[...])` over full-row `distinct()` if you only care
  about a business key, since it's cheaper and gives you what you actually need.

---

## 11. Invalid Values (beyond just NULL)

Real-world "bad data" is usually **not** literal `NULL` — it's disguised as empty
strings, whitespace, sentinel values, or values violating business rules.

### Example 11.1 — empty string vs whitespace vs null are three different things

```python
df13 = spark.createDataFrame(
    [(1, "Alice"), (2, ""), (3, "   "), (4, None)],
    ["id", "name"]
)
df13.withColumn("is_null", F.col("name").isNull()) \
    .withColumn("is_empty", F.col("name") == "") \
    .withColumn("is_blank", F.trim(F.col("name")) == "") \
    .show()
# +---+-----+-------+--------+--------+
# | id| name|is_null|is_empty|is_blank|
# +---+-----+-------+--------+--------+
# |  1|Alice|  false|   false|   false|
# |  2|     |  false|    true|    true|
# |  3|     |  false|   false|    true|   <- "   " is not "" but IS blank after trim
# |  4| null|   true|    null|    null|
# +---+-----+-------+--------+--------+
```

### Example 11.2 — normalizing "empty-ish" values to real nulls (very common cleanup step)

```python
cleaned = df13.withColumn(
    "name_clean",
    F.when(F.trim(F.coalesce(F.col("name"), F.lit(""))) == "", None)
     .otherwise(F.trim(F.col("name")))
)
cleaned.show()
```

### Example 11.3 — sentinel / placeholder "fake nulls" (e.g., -1, "N/A", "unknown", 9999)

```python
df14 = spark.createDataFrame(
    [(1, 25), (2, -1), (3, 9999), (4, 40)], ["id", "age"]
)
df14.withColumn(
    "age_valid",
    F.when((F.col("age") < 0) | (F.col("age") > 120), None).otherwise(F.col("age"))
).show()
```

### Example 11.4 — range / domain validation with `when`

```python
orders = spark.createDataFrame(
    [(1, 100.0), (2, -50.0), (3, 0.0), (4, 999999999.0)], ["order_id", "amount"]
)
orders.withColumn(
    "amount_flag",
    F.when(F.col("amount") < 0, "NEGATIVE")
     .when(F.col("amount") == 0, "ZERO")
     .when(F.col("amount") > 1_000_000, "SUSPICIOUSLY_LARGE")
     .otherwise("OK")
).show()
```

### Example 11.5 — regex-based format validation (emails, IDs, dates as strings)

```python
users = spark.createDataFrame(
    [(1, "a@b.com"), (2, "not-an-email"), (3, None), (4, "x@y.co")],
    ["id", "email"]
)
users.withColumn(
    "email_valid",
    F.col("email").rlike(r"^[\w\.\-]+@[\w\.\-]+\.\w+$")
).show()
# note: rlike on a null column returns null, not false — combine with isNotNull if needed
users.withColumn(
    "email_valid",
    F.when(F.col("email").isNull(), False)
     .otherwise(F.col("email").rlike(r"^[\w\.\-]+@[\w\.\-]+\.\w+$"))
).show()
```

---

## 12. Basic Data-Quality Checks (putting it all together)

A minimal, reusable "data quality report" combining everything above — a pattern you'll
reuse constantly in real projects.

### Example 12.1 — completeness report (null % per column)

```python
def null_report(df):
    total = df.count()
    exprs = [
        F.round(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)) / total * 100, 2).alias(c)
        for c in df.columns
    ]
    return df.select(exprs)

null_report(df4).show()
```

### Example 12.2 — uniqueness check on a supposed primary key

```python
def check_unique_key(df, key_col):
    total = df.count()
    distinct = df.select(key_col).distinct().count()
    nulls = df.filter(F.col(key_col).isNull()).count()
    print(f"{key_col}: total={total}, distinct={distinct}, "
          f"nulls={nulls}, is_unique={total - nulls == distinct}")

check_unique_key(df11, "id")
```

### Example 12.3 — schema / type sanity check

```python
df4.printSchema()
expected_cols = {"id", "grp", "amount"}
actual_cols = set(df4.columns)
missing = expected_cols - actual_cols
extra = actual_cols - expected_cols
print("Missing columns:", missing, "| Unexpected columns:", extra)
```

### Example 12.4 — range check helper

```python
def range_check(df, col_name, min_val, max_val):
    bad = df.filter(
        (F.col(col_name) < min_val) | (F.col(col_name) > max_val)
    )
    n_bad = bad.count()
    print(f"{col_name}: {n_bad} rows outside [{min_val}, {max_val}]")
    return bad

range_check(df14, "age", 0, 120).show()
```

### Example 12.5 — a compact "quality scorecard" combining checks into one DataFrame

```python
def quality_scorecard(df, key_col=None):
    total = df.count()
    rows = []
    for c in df.columns:
        nulls = df.filter(F.col(c).isNull()).count()
        rows.append(Row(column=c, total=total, nulls=nulls,
                         pct_null=round(nulls / total * 100, 2) if total else None))
    report = spark.createDataFrame(rows)
    if key_col:
        distinct = df.select(key_col).distinct().count()
        print(f"Key '{key_col}' uniqueness: {distinct}/{total} distinct "
              f"({'UNIQUE' if distinct == total else 'HAS DUPLICATES'})")
    return report

quality_scorecard(df4, key_col="id").show()
```

### Example 12.6 — full pipeline snippet gluing it together

```python
raw = spark.createDataFrame(
    [(1, "Alice", 25, "a@x.com"),
     (2, "", -5, "bad-email"),
     (2, "", -5, "bad-email"),   # exact dup of row above
     (3, None, 999, None),
     (4, "Dana", 40, "d@x.com")],
    ["id", "name", "age", "email"]
)

# 1. Normalize blanks to null
step1 = raw.withColumn(
    "name", F.when(F.trim(F.coalesce("name", F.lit(""))) == "", None).otherwise(F.col("name"))
)

# 2. Flag invalid ranges/formats instead of silently dropping (safer for auditing)
step2 = step1.withColumn(
    "age_valid", F.col("age").between(0, 120)
).withColumn(
    "email_valid",
    F.when(F.col("email").isNull(), False)
     .otherwise(F.col("email").rlike(r"^[\w\.\-]+@[\w\.\-]+\.\w+$"))
)

# 3. Remove exact duplicate rows, keep first occurrence deterministically by id
w = Window.partitionBy(raw.columns).orderBy(F.lit(1))
step3 = step2.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# 4. Report
step3.show(truncate=False)
quality_scorecard(step3).show()
```

---

## Quick Reference Cheat Sheet

| Task | Function |
|---|---|
| Test for null | `col.isNull()` / `col.isNotNull()` |
| Fill nulls with constant(s) | `df.fillna(value)` / `df.na.fill({...})` |
| Drop rows with nulls | `df.dropna(how=, thresh=, subset=)` |
| First non-null across columns | `F.coalesce(c1, c2, ...)` |
| Null-safe equality | `col.eqNullSafe(other)` or `<=>` in SQL |
| Count non-null values | `F.count(col)` |
| Count all rows | `F.count("*")` |
| Full-row duplicates | `df.distinct()` / `df.dropDuplicates()` |
| Duplicates on specific columns | `df.dropDuplicates(subset=[...])` |
| Deterministic "keep one per key" | `Window` + `row_number()` + `filter(rn==1)` |
| Find unmatched rows after join | `how="left_anti"` |
| Null-matching join | `left.col.eqNullSafe(right.col)` |

---

Run every code block above in order inside one script/notebook session (they build on
`df`, `df4`, `df11`, etc. defined earlier) to see the actual output for yourself — that's
the fastest way to internalize null semantics.
