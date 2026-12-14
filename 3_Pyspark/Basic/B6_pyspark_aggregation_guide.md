# PySpark Aggregation — A Complete Beginner's Guide

This guide covers: `groupBy`, `agg`, `count`, `sum`, `avg`/`mean`, `min`, `max`,
`countDistinct`, `approx_count_distinct`, multiple aggregations, aliases, conditional
aggregation, aggregation after filtering, aggregation with expressions, and global aggregation.

Same format as the previous guides: one shared sample DataFrame, beginner explanations, many
examples, and edge cases called out explicitly. Copy into a `.py` file or notebook and run top
to bottom.

---

## 0. Setup — Run This First

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, when

spark = (
    SparkSession.builder
    .appName("AggregationGuide")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Sample sales/employee-style data — deliberately includes nulls, duplicates, zero values
data = [
    ("E001", "Alice",   "Engineering", "North", 85000.0, 29, 4.5,  120),
    ("E002", "Bob",     "Engineering", "North", 72000.0, 35, None, 95),
    ("E003", "Charlie", "Sales",       "South", None,    41, 3.2,  60),
    ("E004", "Diana",   "Sales",       "South", 61000.0, None, 4.8, 80),
    ("E005", "Eve",     "Sales",       "East",  95000.0, 26, 2.9,  110),
    ("E006", "Frank",   "Marketing",   "East",  0.0,     23, None, 0),
    ("E007", "Grace",   "Marketing",   "West",  58000.0, 52, 4.1,  45),
    ("E008", "Heidi",   "Engineering", "West",  99000.0, 31, 3.9,  130),
    ("E009", "Ivan",    "Engineering", "North", 85000.0, 29, 4.5,  120),  # duplicate of Alice's numbers
    ("E010", "Judy",    "Sales",       None,    67000.0, 38, 4.0,  70),
]

df = spark.createDataFrame(
    data,
    ["emp_id", "name", "dept", "region", "salary", "age", "rating", "deals_closed"]
)
df.show(truncate=False)
```

```
+------+-------+-----------+------+-------+----+------+------------+
|emp_id|name   |dept       |region|salary |age |rating|deals_closed|
+------+-------+-----------+------+-------+----+------+------------+
|E001  |Alice  |Engineering|North |85000.0|29  |4.5   |120         |
|E002  |Bob    |Engineering|North |72000.0|35  |NULL  |95          |
|E003  |Charlie|Sales      |South |NULL   |41  |3.2   |60          |
|E004  |Diana  |Sales      |South |61000.0|NULL|4.8   |80          |
|E005  |Eve    |Sales      |East  |95000.0|26  |2.9   |110         |
|E006  |Frank  |Marketing  |East  |0.0    |23  |NULL  |0           |
|E007  |Grace  |Marketing  |West  |58000.0|52  |4.1   |45          |
|E008  |Heidi  |Engineering|West  |99000.0|31  |3.9   |130         |
|E009  |Ivan   |Engineering|North |85000.0|29  |4.5   |120         |
|E010  |Judy   |Sales      |NULL  |67000.0|38  |4.0   |70          |
+------+-------+-----------+------+-------+----+------+------------+
```

Keep `df` in your session for every example below.

---

## 1. `groupBy()` — Grouping Rows

### What it is
`groupBy(col1, col2, ...)` groups rows that share the same value(s) in the given column(s) into
buckets. **On its own, `groupBy()` does nothing visible** — it returns a `GroupedData` object,
which needs an aggregation (`.count()`, `.agg()`, `.sum()`, etc.) to actually produce output.

### Examples

```python
# 1. Basic groupBy + count (the most common pattern)
df.groupBy("dept").count().show()

# 2. Grouping by multiple columns
df.groupBy("dept", "region").count().show()

# 3. EDGE CASE: groupBy() alone returns a GroupedData object, not a DataFrame — printing it
# does NOT show rows, and calling .show() directly on it fails
grouped = df.groupBy("dept")
print(grouped)   # <pyspark.sql.group.GroupedData object at ...>
try:
    grouped.show()
except Exception as e:
    print("Error:", str(e)[:150])   # GroupedData has no .show() -- must aggregate first

# 4. groupBy accepts column objects too, not just strings
df.groupBy(col("dept")).count().show()

# 5. Grouping by an EXPRESSION, not just a raw column (e.g., salary bucket)
df.groupBy(
    when(col("salary") >= 80000, "High")
    .when(col("salary") >= 50000, "Medium")
    .otherwise("Low or Missing").alias("salary_band")
).count().show()

# 6. EDGE CASE: NULL values form their OWN group — they are not dropped or merged into another group
df.groupBy("region").count().show()
# region = NULL (Judy's row) appears as its own group, shown as "NULL" — not silently excluded

# 7. Order of resulting groups is NOT guaranteed — always .orderBy() if you need consistent order
df.groupBy("dept").count().orderBy("dept").show()
```

### Edge cases
- `groupBy()` by itself produces a `GroupedData` object with **no visible rows** — you must
  chain an aggregation (`count`, `sum`, `avg`, `agg`, etc.) before calling `.show()`.
- **`NULL` values in the grouping column form their own group** — they are never silently
  dropped the way some SQL engines might handle them differently. Always double check whether
  a "NULL" group in your output is expected.
- Result row order is not guaranteed by default (depends on partitioning/shuffle) — add
  `.orderBy()` explicitly whenever order matters for readability or downstream logic.
- `groupBy` and `groupby` (lowercase b) are both valid — `groupby` is an alias for `groupBy`
  provided for pandas-style familiarity.

---

## 2. `agg()` — General-Purpose Aggregation

### What it is
`.agg(...)` is the flexible, general aggregation method — used after `groupBy()` (for grouped
aggregation) or directly on a DataFrame (for a single overall/global aggregation, see Section
15). It accepts one or more aggregate expressions built from `pyspark.sql.functions`.

### Examples

```python
# 1. Single aggregation via agg() instead of the shortcut method
df.groupBy("dept").agg(F.count("*").alias("emp_count")).show()

# 2. Multiple aggregations in one call (the main reason to prefer agg() over shortcut methods)
df.groupBy("dept").agg(
    F.count("*").alias("emp_count"),
    F.avg("salary").alias("avg_salary"),
    F.max("salary").alias("max_salary")
).show()

# 3. agg() using a dictionary shorthand — quick but less flexible (one function per column only)
df.groupBy("dept").agg({"salary": "avg", "age": "max"}).show()
# NOTE: dict keys must be unique, so you CANNOT do two different aggregations on the SAME
# column this way (e.g., both avg AND max of salary) — use the function-call style for that

# 4. EDGE CASE: dict-style agg() produces ugly default column names — hard to alias cleanly
df.groupBy("dept").agg({"salary": "avg"}).show()
# column name becomes "avg(salary)" -- to rename, you'd need a separate withColumnRenamed call

# 5. Combining agg() with groupBy on multiple columns
df.groupBy("dept", "region").agg(
    F.sum("deals_closed").alias("total_deals"),
    F.count("*").alias("emp_count")
).show()

# 6. agg() directly on the whole DataFrame (no groupBy) -> one overall summary row
df.agg(F.avg("salary").alias("overall_avg_salary")).show()
```

### Edge cases
- The **dictionary shorthand** (`{"col": "func"}`) is convenient but limited: you cannot apply
  two different functions to the same column, and the output column names are unfriendly
  (`"avg(salary)"`) — the explicit function-call style with `.alias()` is preferred for any
  real project.
- `agg()` used without a prior `groupBy()` performs a **global aggregation** — the whole
  DataFrame is treated as one group, producing exactly one output row (see Section 15).
- Aggregate function arguments can be **column names (strings)** or **Column expressions** —
  `F.avg("salary")` and `F.avg(col("salary"))` are equivalent.

---

## 3. `count()` — Counting Rows

### What it is
Counts rows. Comes in two flavors: `GroupedData.count()` (a shortcut, no arguments, counts all
rows per group) and `F.count(col)` (used inside `.agg()`, more flexible — can count a specific
column or `"*"`).

### Examples

```python
# 1. Shortcut method — count of rows per group
df.groupBy("dept").count().show()

# 2. Equivalent using agg() + F.count("*") — counts ALL rows, including those with nulls anywhere
df.groupBy("dept").agg(F.count("*").alias("row_count")).show()

# 3. EDGE CASE: F.count(col_name) counts only NON-NULL values in that column — different from count("*")!
df.groupBy("dept").agg(
    F.count("*").alias("total_rows"),
    F.count("rating").alias("non_null_ratings")
).show()
# "Engineering" total_rows may be 3, but non_null_ratings might be 2 (Bob's rating is NULL)

# 4. Counting rows in the WHOLE DataFrame (no grouping) — an action, returns a Python int directly
total_rows = df.count()
print(total_rows)   # e.g., 10 -- NOTE: this is DIFFERENT from df.agg(F.count("*")) which returns a DataFrame

# 5. Global count via agg() (returns a 1-row DataFrame, not a plain int)
df.agg(F.count("*").alias("total")).show()

# 6. Counting with a condition (see also Section 12 — conditional aggregation)
df.groupBy("dept").agg(
    F.count(when(col("rating") >= 4.0, True)).alias("high_rated_count")
).show()

# 7. EDGE CASE: count(col) vs count(*) matters a LOT when the column has nulls
df.select(F.count("region").alias("non_null_regions"), F.count("*").alias("all_rows")).show()
# region has 1 null (Judy) -> non_null_regions = 9, all_rows = 10
```

### Edge cases
- **`df.count()` (no groupBy) is an eager action** that returns a plain Python `int`
  immediately — very different from `df.agg(F.count("*"))`, which is lazy and returns a
  1-row **DataFrame**. Mixing these up is a common source of `"DataFrame object has no
  attribute ..."` type errors.
- **`F.count("*")` counts every row** (nulls included), while **`F.count("colname")` counts
  only non-null values in that column** — this distinction matters constantly in real data
  quality checks.
- `GroupedData.count()` (the shortcut with no arguments) is always equivalent to
  `agg(F.count("*").alias("count"))` — the output column is literally named `"count"`.

---

## 4. `sum()` — Summing Values

### What it is
Adds up numeric values in a column, per group (or globally).

### Examples

```python
# 1. Shortcut method
df.groupBy("dept").sum("salary").show()
# output column name: "sum(salary)"

# 2. Preferred: agg() + F.sum() + alias
df.groupBy("dept").agg(F.sum("salary").alias("total_salary")).show()

# 3. Summing multiple columns at once with the shortcut method
df.groupBy("dept").sum("salary", "deals_closed").show()
# produces "sum(salary)" and "sum(deals_closed)" columns

# 4. EDGE CASE: sum() ignores/skips NULL values — it does NOT treat them as zero, and does NOT
# error, it just excludes them from the total (this matches SQL standard behavior)
df.groupBy("dept").agg(F.sum("salary").alias("total_salary")).show()
# Sales dept: Charlie's NULL salary is simply excluded from the sum, not counted as $0

# 5. EDGE CASE: summing a column where ALL values in a group are NULL -> result is NULL, not 0
null_grp = spark.createDataFrame([("A", None), ("A", None), ("B", 5)], ["grp", "val"])
null_grp.groupBy("grp").agg(F.sum("val").alias("total")).show()
# group "A" -> total is NULL (not 0!)

# 6. Summing an expression, not just a raw column
df.groupBy("dept").agg(F.sum(col("salary") * 0.1).alias("total_bonus_pool")).show()

# 7. Global sum (no groupBy)
df.agg(F.sum("deals_closed").alias("company_total_deals")).show()
```

### Edge cases
- **`sum()` silently skips `NULL` values** — it does not error and does not treat them as `0`.
- **If every value in a group is `NULL`, the summed result is `NULL`**, not `0`. If you want
  `0` instead, wrap the column with `F.coalesce(col("x"), F.lit(0))` before summing.
- `sum()` can overflow for very large values depending on the underlying numeric type — cast to
  `LongType`/`DoubleType`/`DecimalType` up front for large-scale financial data to avoid
  silent overflow wraparound.

---

## 5. `avg()` / `mean()` — Average

### What it is
Computes the arithmetic mean of a numeric column, per group (or globally). `avg()` and `mean()`
are **exact synonyms** in PySpark — they behave identically.

### Examples

```python
# 1. Shortcut method
df.groupBy("dept").avg("salary").show()   # column name: "avg(salary)"
df.groupBy("dept").mean("salary").show()  # identical result, column name: "avg(salary)" too!

# 2. Preferred: agg() + F.avg()/F.mean() + alias
df.groupBy("dept").agg(F.avg("salary").alias("avg_salary")).show()
df.groupBy("dept").agg(F.mean("salary").alias("avg_salary")).show()   # same result

# 3. EDGE CASE: avg() ignores NULLs when computing the average — it does NOT count them as 0
# in either the numerator OR the denominator
avg_demo = spark.createDataFrame([("A", 10.0), ("A", None), ("A", 20.0)], ["grp", "val"])
avg_demo.groupBy("grp").agg(F.avg("val").alias("avg_val")).show()
# avg = (10 + 20) / 2 = 15.0, NOT (10 + 0 + 20) / 3 = 10.0 -- the NULL row doesn't count toward the denominator either

# 4. Rounding the average for cleaner display
df.groupBy("dept").agg(F.round(F.avg("salary"), 2).alias("avg_salary")).show()

# 5. Average of an expression
df.groupBy("dept").agg(F.avg(col("deals_closed") / 12.0).alias("avg_monthly_deals")).show()

# 6. Global average (no groupBy)
df.agg(F.avg("rating").alias("overall_avg_rating")).show()

# 7. EDGE CASE: average of a group where ALL values are null -> NULL, not 0 or an error
avg_demo2 = spark.createDataFrame([("A", None), ("A", None)], ["grp", "val"])
avg_demo2.groupBy("grp").agg(F.avg("val").alias("avg_val")).show()   # -> NULL
```

### Edge cases
- `avg()` and `mean()` are truly identical — use whichever reads better; there is no functional
  difference or performance difference.
- **Nulls are excluded from both the sum and the count** used internally — they don't drag the
  average down toward zero, which is the mathematically correct (and SQL-standard) behavior,
  but surprises people expecting "treat missing as 0."
- A group where every value is `NULL` produces a `NULL` average (not `0`, not a divide-by-zero
  error).

---

## 6. `min()` / `max()` — Minimum and Maximum

### What it is
Returns the smallest/largest value in a column, per group (or globally). Works on numeric,
string (lexicographic), and date/timestamp columns.

### Examples

```python
# 1. Shortcut methods
df.groupBy("dept").min("salary").show()
df.groupBy("dept").max("salary").show()

# 2. Preferred: agg() + F.min()/F.max() + alias
df.groupBy("dept").agg(
    F.min("salary").alias("min_salary"),
    F.max("salary").alias("max_salary")
).show()

# 3. min()/max() on STRING columns — lexicographic (alphabetical) comparison, not by length or numeric value
df.groupBy("dept").agg(F.min("name").alias("first_alphabetically"), F.max("name").alias("last_alphabetically")).show()

# 4. EDGE CASE: min()/max() ignore NULLs (same pattern as sum/avg) — they never return NULL
# unless EVERY value in the group is NULL
df.groupBy("dept").agg(F.min("rating").alias("min_rating"), F.max("rating").alias("max_rating")).show()
# Engineering has one NULL rating (Bob) but min/max still correctly find 3.9 / 4.5, ignoring the null

# 5. min()/max() where ALL values in a group are null
null_grp2 = spark.createDataFrame([("A", None), ("A", None)], ["grp", "val"])
null_grp2.groupBy("grp").agg(F.min("val").alias("min_val")).show()   # -> NULL

# 6. Getting min/max of a computed expression
df.groupBy("dept").agg(F.max(col("salary") * 1.1).alias("max_salary_with_raise")).show()

# 7. Global min/max (no groupBy)
df.agg(F.min("salary").alias("company_min"), F.max("salary").alias("company_max")).show()

# 8. Finding the ROW with the max value (min/max only give the VALUE, not the whole row!) —
# common beginner need, solved with a window function or orderBy+limit pattern
from pyspark.sql.window import Window
w = Window.partitionBy("dept").orderBy(F.desc("salary"))
df.withColumn("rank", F.row_number().over(w)).filter(col("rank") == 1).drop("rank").show(truncate=False)
```

### Edge cases
- `min()`/`max()` **ignore `NULL`s** just like `sum`/`avg` — a group's min/max is unaffected by
  null entries unless literally every value is null (then the result is `NULL`).
- On **string columns**, min/max is lexicographic — `"Zebra"` is "greater than" `"Apple"`, and
  numbers-as-strings sort by character (`"9" > "10"` as strings!). Cast to numeric type first
  if you need numeric ordering.
- `min()`/`max()` only return the **value**, not the entire row it came from — if you need the
  full row associated with the max value per group, use a window function (`row_number()` /
  `rank()`) as shown in Example 8, not `agg(F.max(...))`.

---

## 7. `countDistinct()` — Counting Unique Values

### What it is
Counts the number of **distinct (unique)** non-null values in a column (or combination of
columns), per group or globally. This is an **exact** count (contrast with
`approx_count_distinct`, Section 8).

### Examples

```python
from pyspark.sql.functions import countDistinct

# 1. Basic usage
df.groupBy("dept").agg(countDistinct("region").alias("unique_regions")).show()

# 2. Counting distinct combinations of MULTIPLE columns
df.groupBy("dept").agg(countDistinct("region", "age").alias("unique_region_age_pairs")).show()

# 3. EDGE CASE: countDistinct ignores NULL values entirely — a NULL does not count as "one distinct value"
df.agg(countDistinct("region").alias("unique_regions")).show()
# region has a NULL (Judy) and values North/South/East/West -> result is 4, NOT 5
# (the NULL is excluded, not counted as its own distinct category)

# 4. Comparing count() vs countDistinct() to spot duplicates
df.groupBy("dept").agg(
    F.count("*").alias("total_rows"),
    countDistinct("salary").alias("distinct_salaries")
).show()
# Engineering: 4 rows but only 3 distinct salaries (Alice and Ivan both earn 85000.0 -- a duplicate!)

# 5. Global distinct count (no groupBy)
df.agg(countDistinct("dept").alias("num_departments")).show()

# 6. Alternative syntax: df.select(...).distinct().count() -- gives the same numeric answer
# but as an eager Python int via an action, not a lazy DataFrame column
distinct_depts = df.select("dept").distinct().count()
print(distinct_depts)

# 7. countDistinct on an expression
df.agg(countDistinct(F.when(col("rating") >= 4.0, col("emp_id"))).alias("high_rated_emp_count")).show()
```

### Edge cases
- **`NULL` is never counted as a distinct value** — `countDistinct` effectively counts unique
  *non-null* entries. If a column has values `[A, B, NULL, NULL]`, `countDistinct` returns `2`,
  not `3`.
- Passing multiple columns counts distinct **combinations** (tuples) of those columns together,
  not the sum of each column's individual distinct count.
- `countDistinct` inside `.agg()` (lazy, returns a DataFrame column) is functionally similar to
  `df.select(...).distinct().count()` (eager, returns a Python int) but they are different
  code paths — don't mix up when you need a DataFrame result vs. a plain number.
- Exact `countDistinct` can be **expensive** on very large datasets/high-cardinality columns
  (it requires a full shuffle to deduplicate) — for huge data where an approximate answer is
  fine, prefer `approx_count_distinct` (next section).

---

## 8. `approx_count_distinct()` — Approximate Unique Count (Fast, Large-Scale)

### What it is
Uses the **HyperLogLog** algorithm to estimate the number of distinct values with bounded
error, much faster and more memory-efficient than exact `countDistinct` on very large or
high-cardinality datasets. Accepts an optional `rsd` (relative standard deviation) parameter to
control the accuracy/speed tradeoff.

### Examples

```python
from pyspark.sql.functions import approx_count_distinct

# 1. Basic usage — default error rate (rsd = 0.05, i.e. ~5% relative error)
df.groupBy("dept").agg(approx_count_distinct("region").alias("approx_unique_regions")).show()

# 2. Comparing exact vs approximate on our small dataset (should match closely/exactly at this scale)
df.agg(
    countDistinct("salary").alias("exact_distinct_salaries"),
    approx_count_distinct("salary").alias("approx_distinct_salaries")
).show()
# On small data these often match EXACTLY, but the guarantee is only approximate

# 3. Controlling precision with the rsd parameter (lower = more accurate, but slower/more memory)
df.agg(
    approx_count_distinct("salary", 0.01).alias("tight_estimate"),   # ~1% error, more precise
    approx_count_distinct("salary", 0.20).alias("loose_estimate")    # ~20% error, faster
).show()

# 4. EDGE CASE: on small datasets, approx_count_distinct() may STILL differ slightly from the
# true count, because the algorithm is probabilistic even at small scale
tiny = spark.createDataFrame([(i % 7,) for i in range(1000)], ["x"])
tiny.agg(
    countDistinct("x").alias("exact"),                 # will be exactly 7
    approx_count_distinct("x").alias("approx")          # USUALLY 7, but not mathematically guaranteed
).show()

# 5. When to use which: exact for correctness-critical / small-to-medium data,
# approximate for exploratory analysis on very large (billions of rows) datasets
# where a small error margin is an acceptable tradeoff for major speed/memory gains

# 6. approx_count_distinct on NULL-containing column — same null-exclusion behavior as countDistinct
df.agg(approx_count_distinct("region").alias("approx_regions")).show()   # NULL still excluded
```

### Edge cases
- **This is a probabilistic algorithm** — even on the exact same data, results can (rarely)
  differ slightly from the true distinct count; it is bounded by the `rsd` parameter but not
  guaranteed to be exact, even for small datasets.
- Default `rsd` is `0.05` (5% max estimation error) — lowering it (e.g., `0.01`) increases
  accuracy at the cost of more memory/compute; this function's main value proposition only
  shows up at large scale (millions+ of distinct values), where exact `countDistinct` becomes
  slow or memory-heavy due to shuffling.
- Like `countDistinct`, `NULL` values are excluded from the estimate.
- For small local datasets (the kind you'd test on your laptop), you likely won't see any real
  benefit over `countDistinct` — this function's advantages appear at big-data scale.

---

## 9. Multiple Aggregations in One Call

### What it is
Computing several different aggregate statistics simultaneously in a single `.agg()` call —
far more efficient than chaining separate aggregation queries, since Spark computes all of them
in a single pass over the grouped data.

### Examples

```python
# 1. Multiple different aggregate functions on different columns
df.groupBy("dept").agg(
    F.count("*").alias("emp_count"),
    F.sum("salary").alias("total_salary"),
    F.avg("salary").alias("avg_salary"),
    F.min("salary").alias("min_salary"),
    F.max("salary").alias("max_salary"),
    F.avg("rating").alias("avg_rating")
).show()

# 2. Multiple aggregations on the SAME column (impossible with the dict shorthand from Section 2!)
df.groupBy("dept").agg(
    F.min("salary").alias("min_salary"),
    F.max("salary").alias("max_salary"),
    F.avg("salary").alias("avg_salary"),
    (F.max("salary") - F.min("salary")).alias("salary_range")
).show()

# 3. Combining count, countDistinct, sum, and avg together
df.groupBy("dept").agg(
    F.count("*").alias("total_rows"),
    countDistinct("region").alias("unique_regions"),
    F.sum("deals_closed").alias("total_deals"),
    F.round(F.avg("deals_closed"), 1).alias("avg_deals")
).show()

# 4. EDGE CASE: aggregations execute in a SINGLE pass over the data — computing 10 stats is
# NOT 10x slower than computing 1 (much more efficient than chaining 10 separate .agg() calls
# and joining the results back together)
result = df.groupBy("dept").agg(
    F.count("*").alias("c"), F.sum("salary").alias("s"), F.avg("salary").alias("a"),
    F.min("age").alias("mn_age"), F.max("age").alias("mx_age")
)
result.explain()   # inspect the physical plan -- one aggregate stage, not five

# 5. Aggregating with a mix of grouped columns and multiple stats, then sorting the result
df.groupBy("dept").agg(
    F.count("*").alias("emp_count"),
    F.round(F.avg("salary"), 0).alias("avg_salary")
).orderBy(F.desc("avg_salary")).show()
```

### Edge cases
- Always prefer **one `.agg()` call with many aggregate expressions** over multiple separate
  `.agg()` calls chained or joined together — Spark computes them all together efficiently in
  one shuffle/pass.
- You genuinely **cannot** apply two different functions to the same column using the
  dictionary shorthand (Section 2) — the function-call style is required whenever you need
  `min` and `max` (or similar) on the same column.
- Order of aggregate expressions in the `.agg()` call determines the order of output columns —
  purely cosmetic, but useful to know for readable output.

---

## 10. Aliases in Aggregation

### What it is
Renaming aggregate output columns with `.alias()` — essential because default aggregate column
names (`"avg(salary)"`, `"count(1)"`, etc.) are unwieldy and hard to reference downstream.

### Examples

```python
# 1. Without alias — ugly, hard-to-use default names
df.groupBy("dept").agg(F.avg("salary")).show()
df.groupBy("dept").agg(F.avg("salary")).columns   # -> ['dept', 'avg(salary)']

# 2. With alias — clean, referenceable names
df.groupBy("dept").agg(F.avg("salary").alias("avg_salary")).show()
df.groupBy("dept").agg(F.avg("salary").alias("avg_salary")).columns   # -> ['dept', 'avg_salary']

# 3. EDGE CASE: unaliased columns with special characters (parentheses) require BACKTICKS to
# reference later in SQL-style expressions — a strong reason to always alias
unaliased = df.groupBy("dept").agg(F.avg("salary"))
unaliased.filter(col("`avg(salary)`") > 70000).show()      # works, but awkward
unaliased.select(col("avg(salary)")).show()                 # ALSO works without backticks outside SQL strings
# still much safer and more readable to just alias in the first place:
aliased = df.groupBy("dept").agg(F.avg("salary").alias("avg_salary"))
aliased.filter(col("avg_salary") > 70000).show()

# 4. Aliasing to match downstream schema expectations (e.g., before writing to a table)
df.groupBy("dept").agg(
    F.count("*").alias("employee_count"),
    F.sum("salary").alias("payroll_total")
).show()

# 5. Chaining a rename after the fact if you forgot to alias upfront
renamed = df.groupBy("dept").agg(F.avg("salary")).withColumnRenamed("avg(salary)", "avg_salary")
renamed.show()

# 6. Aliasing computed (multi-step) aggregate expressions
df.groupBy("dept").agg(
    (F.sum("salary") / F.count("*")).alias("manual_avg_salary")   # equivalent to F.avg but built manually
).show()
```

### Edge cases
- Skipping `.alias()` doesn't cause an error, but produces column names containing parentheses
  and function names (`"avg(salary)"`) that are awkward to reference in later `.select()` /
  `.filter()` calls and error-prone if written to external systems (e.g., some file formats or
  BI tools reject special characters in column names).
- Always alias every aggregate expression as a matter of habit — it costs nothing and prevents
  a whole category of "column not found" / quoting headaches later in the pipeline.

---

## 11. Conditional Aggregation

### What it is
Applying an aggregate function only to rows matching a condition, typically by combining
`when()`/`otherwise()` **inside** the aggregate function call — the Spark equivalent of SQL's
`SUM(CASE WHEN ... THEN ... END)` pattern.

### Examples

```python
# 1. Counting rows matching a condition, per group
df.groupBy("dept").agg(
    F.count(when(col("rating") >= 4.0, True)).alias("high_rated_count")
).show()
# count() ignores NULLs, and when(cond, True) produces NULL for non-matching rows,
# so this effectively counts ONLY rows where the condition is true

# 2. Summing only values that meet a condition
df.groupBy("dept").agg(
    F.sum(when(col("region") == "North", col("salary")).otherwise(0)).alias("north_salary_total")
).show()

# 3. Multiple conditional aggregations in one call — common for pivot-style summaries
df.groupBy("dept").agg(
    F.sum(when(col("region") == "North", 1).otherwise(0)).alias("north_count"),
    F.sum(when(col("region") == "South", 1).otherwise(0)).alias("south_count"),
    F.sum(when(col("region") == "East", 1).otherwise(0)).alias("east_count"),
    F.sum(when(col("region") == "West", 1).otherwise(0)).alias("west_count")
).show()

# 4. Conditional average — average of only the rows meeting a condition
df.groupBy("dept").agg(
    F.avg(when(col("deals_closed") > 0, col("deals_closed"))).alias("avg_deals_when_active")
).show()
# rows where deals_closed is NOT > 0 contribute a NULL from when(), which avg() then ignores

# 5. EDGE CASE: using .otherwise(0) vs leaving it out (implicit NULL) changes the result for avg()!
df.groupBy("dept").agg(
    F.avg(when(col("deals_closed") > 50, col("deals_closed"))).alias("avg_without_otherwise"),
    F.avg(when(col("deals_closed") > 50, col("deals_closed")).otherwise(0)).alias("avg_with_otherwise_0")
).show()
# WITHOUT otherwise: only counts/averages rows meeting the condition (nulls excluded from avg's denominator)
# WITH otherwise(0): includes non-matching rows AS ZERO in the average, pulling it down significantly

# 6. Conditional countDistinct
df.groupBy("dept").agg(
    countDistinct(when(col("rating") >= 4.0, col("emp_id"))).alias("distinct_high_rated_emps")
).show()

# 7. Percentage/ratio pattern using conditional sum + total count
df.groupBy("dept").agg(
    (F.sum(when(col("rating") >= 4.0, 1).otherwise(0)) / F.count("*") * 100)
    .alias("pct_high_rated")
).show()
```

### Edge cases
- **Whether you add `.otherwise(...)` inside the `when()` dramatically changes aggregate
  results**, especially for `avg()`: without `.otherwise()`, non-matching rows become `NULL`
  and are excluded from both the average's numerator AND denominator; with
  `.otherwise(0)`, non-matching rows count as `0` and ARE included in the denominator, which
  usually pulls the average down. Decide deliberately which behavior you want (Example 5 shows
  both).
- `F.count(when(condition, True))` is the standard idiom for "count only rows matching a
  condition" — it works because `count()` ignores nulls and `when()` without `.otherwise()`
  produces `NULL` for non-matches.
- This pattern is the backbone of manual "pivot table" style aggregation (Example 3) when you
  want fixed, known category columns rather than a dynamic `.pivot()` call.

---

## 12. Aggregation After Filtering

### What it is
Applying `.filter()` (or `.where()`, its alias) **before** `.groupBy().agg(...)` to restrict
which rows participate in the aggregation at all — different from conditional aggregation
(Section 11), which keeps all groups but changes what counts *within* each group.

### Examples

```python
# 1. Basic filter-then-aggregate
df.filter(col("salary") > 60000).groupBy("dept").agg(
    F.count("*").alias("emp_count"),
    F.avg("salary").alias("avg_salary")
).show()

# 2. EDGE CASE: filtering BEFORE groupBy can make an entire group DISAPPEAR from the result
# if no rows survive the filter for that group -- unlike conditional aggregation, which keeps
# the group but may produce NULL/0 for it
df.filter(col("rating") > 4.5).groupBy("dept").agg(F.count("*").alias("count")).show()
# Only rows with rating > 4.5 survive -- some departments might vanish ENTIRELY from the output
# if NONE of their rows meet this threshold, rather than showing up with count = 0

# 3. Comparing "filter first" vs "conditional aggregation" side by side
# Filter first -- Marketing might disappear if no rows qualify:
df.filter(col("rating") >= 4.0).groupBy("dept").agg(F.count("*").alias("high_rated")).show()

# Conditional aggregation -- EVERY department still appears, with 0 if none qualify:
df.groupBy("dept").agg(
    F.sum(when(col("rating") >= 4.0, 1).otherwise(0)).alias("high_rated")
).show()

# 4. Filtering on a column NOT used in grouping or the final output
df.filter(col("age") >= 30).groupBy("dept").agg(F.avg("salary").alias("avg_salary_30plus")).show()

# 5. Filtering out nulls before aggregating (common data-quality step)
df.filter(col("salary").isNotNull()).groupBy("dept").agg(
    F.avg("salary").alias("avg_salary"),
    F.count("*").alias("rows_with_valid_salary")
).show()

# 6. Combining multiple filter conditions before aggregating
df.filter((col("salary") > 50000) & (col("dept") != "Marketing")).groupBy("dept").agg(
    F.sum("deals_closed").alias("total_deals")
).show()

# 7. Filtering AFTER aggregation instead — this is what HAVING does in SQL (see next example)
df.groupBy("dept").agg(F.avg("salary").alias("avg_salary")).filter(col("avg_salary") > 65000).show()
# This keeps ALL departments in the aggregation step, then filters the GROUP-LEVEL results --
# conceptually different from filtering rows before aggregating (Example 1)
```

### Edge cases
- **Filtering before `groupBy` can cause entire groups to disappear** from the output if zero
  rows survive the filter for that group — this is different from conditional aggregation
  (Section 11), which always preserves every group and just changes what's counted inside it.
  Choose deliberately based on whether missing groups should be silently dropped or explicitly
  shown as zero/null.
- Filtering **after** aggregation (`.groupBy().agg(...).filter(...)`) is the equivalent of
  SQL's `HAVING` clause — it filters on the aggregated result, not the raw rows. This is a
  distinct step from filtering before aggregation and produces different semantics (Example 7).
- `.where()` is a pure alias for `.filter()` — functionally identical, just SQL-flavored naming.

---

## 13. Aggregation With Expressions

### What it is
Aggregate functions don't have to operate on a raw column — they can wrap arbitrary Column
expressions (arithmetic, string functions, `when()`, casts, etc.), letting you compute
sophisticated derived statistics directly inside `.agg()`.

### Examples

```python
# 1. Aggregating a computed expression instead of a raw column
df.groupBy("dept").agg(
    F.sum(col("salary") * 0.10).alias("total_bonus_pool")   # 10% bonus per employee, summed
).show()

# 2. Combining multiple raw columns into an expression before aggregating
df.groupBy("dept").agg(
    F.avg(col("deals_closed") / F.greatest(col("age"), lit(1))).alias("avg_deals_per_age_year")
).show()

# 3. Post-aggregation arithmetic — combining two aggregate RESULTS into a new derived metric
df.groupBy("dept").agg(
    F.sum("salary").alias("total_salary"),
    F.sum("deals_closed").alias("total_deals")
).withColumn(
    "salary_per_deal",
    F.round(col("total_salary") / F.when(col("total_deals") == 0, None).otherwise(col("total_deals")), 2)
).show()
# note the guard against divide-by-zero using when() -- see edge cases below

# 4. Using string/date functions inside aggregation logic (grouping by an expression AND
# aggregating an expression together)
df.groupBy(F.substring(col("name"), 1, 1).alias("first_letter")).agg(
    F.count("*").alias("count")
).orderBy("first_letter").show()

# 5. Aggregating with F.expr() for SQL-style syntax
df.groupBy("dept").agg(
    F.expr("avg(salary) as avg_salary"),
    F.expr("sum(deals_closed) as total_deals")
).show()

# 6. EDGE CASE: expressions inside aggregate functions still propagate NULL the normal way —
# e.g., salary * 0.1 for a NULL salary is still NULL, and gets excluded from sum() as usual
df.filter(col("dept") == "Sales").select("name", "salary", (col("salary") * 0.1).alias("bonus")).show()
# Charlie's NULL salary -> NULL bonus -> excluded from any subsequent SUM, not treated as 0

# 7. Rounding/formatting the FINAL aggregate result for display
df.groupBy("dept").agg(
    F.round(F.avg("salary"), 2).alias("avg_salary"),
    F.format_number(F.sum("salary"), 2).alias("total_salary_formatted")
).show(truncate=False)
```

### Edge cases
- Deriving a new metric from **two aggregate results** (like `salary_per_deal` in Example 3)
  requires a follow-up `.withColumn()` **after** the `.agg()` call — you cannot divide one
  aggregate by another inside the same `.agg()` call directly referencing their own aliases
  (aliases aren't visible to sibling expressions within the same `.agg()`).
- Watch for **divide-by-zero** when combining aggregate results afterward — as covered
  earlier, division by zero yields `NULL` (not an error) in Spark, but it's good practice to
  guard explicitly with `when()` for clarity, as shown in Example 3.
- Expressions passed into aggregate functions still follow normal null-propagation rules from
  the string/arithmetic guides — a `NULL` produced by the inner expression is excluded from
  `sum`/`avg`/`min`/`max` just like a raw null column value would be.

---

## 14. Global Aggregation (No `groupBy`)

### What it is
Calling `.agg(...)` directly on a DataFrame **without** a preceding `.groupBy()` treats the
**entire DataFrame as one single group**, producing exactly **one output row** with overall
summary statistics.

### Examples

```python
# 1. Basic global aggregation
df.agg(
    F.count("*").alias("total_employees"),
    F.avg("salary").alias("company_avg_salary"),
    F.sum("deals_closed").alias("company_total_deals")
).show()

# 2. Global aggregation returns exactly ONE row, always (as a DataFrame, not a scalar!)
result = df.agg(F.avg("salary").alias("avg_salary"))
result.show()          # still a DataFrame with 1 row and 1 column
print(result.count())  # -> 1 (always, for a global aggregation with no groupBy)

# 3. Extracting the single scalar value out of a global aggregation (common beginner need)
avg_salary_value = df.agg(F.avg("salary").alias("avg_salary")).collect()[0]["avg_salary"]
print(avg_salary_value)   # a plain Python float now, not a DataFrame

# alternative extraction syntax:
avg_salary_value2 = df.agg(F.avg("salary")).first()[0]
print(avg_salary_value2)

# 4. Multiple global stats combined
df.agg(
    F.min("salary").alias("min_salary"),
    F.max("salary").alias("max_salary"),
    F.avg("salary").alias("avg_salary"),
    F.stddev("salary").alias("stddev_salary"),
    countDistinct("dept").alias("num_departments")
).show()

# 5. EDGE CASE: global aggregation on an EMPTY DataFrame still returns exactly one row --
# but with NULL values for most aggregates (except count, which correctly shows 0)
empty_df = df.filter(col("salary") > 999999999)   # no rows will match
empty_df.agg(
    F.count("*").alias("cnt"),
    F.avg("salary").alias("avg_salary"),
    F.sum("salary").alias("sum_salary")
).show()
# cnt -> 0 (count of nothing is legitimately 0)
# avg_salary, sum_salary -> NULL (can't average/sum zero values, so NULL is returned, not 0 or an error)

# 6. Using global aggregation results to compute a "percent of total" per group (common pattern)
total_deals = df.agg(F.sum("deals_closed")).collect()[0][0]
df.groupBy("dept").agg(F.sum("deals_closed").alias("dept_deals")).withColumn(
    "pct_of_total", F.round(col("dept_deals") / lit(total_deals) * 100, 1)
).show()

# 7. Global aggregation with conditional logic (no grouping, just one filtered-and-summarized number)
df.agg(
    F.sum(when(col("rating") >= 4.0, 1).otherwise(0)).alias("total_high_rated_employees")
).show()
```

### Edge cases
- Global aggregation **always returns exactly one row** as a **DataFrame**, never a plain
  Python scalar automatically — you must explicitly `.collect()[0][...]` or `.first()[0]` to
  pull out a raw value for use in further Python logic (as in Example 3 and 6).
- On an **empty DataFrame** (zero rows), `count()`-based aggregates correctly return `0`, but
  `sum`/`avg`/`min`/`max`-based aggregates return `NULL` — there's no numeric "0" fallback
  automatically, since summing/averaging zero values is mathematically undefined for min/max/avg.
- Global aggregation is conceptually just `groupBy()` with zero grouping columns — the same
  aggregate functions, null-handling behavior, and conditional-aggregation patterns from
  earlier sections all apply identically here.

---

## Quick Reference Cheat Sheet

| Concept | Import / Usage | Gotcha |
|---|---|---|
| `groupBy(col...)` | `df.groupBy("dept")` | Returns `GroupedData`, not a DataFrame — needs an aggregation chained on |
| `agg(...)` | `df.groupBy(...).agg(F.sum(...), ...)` | Preferred over dict shorthand for multiple/aliased aggregations |
| `count()` | `.count()` / `F.count("*")` / `F.count("col")` | `count("*")` counts all rows; `count("col")` skips nulls in that column |
| `sum()` | `F.sum("col")` | Skips nulls; all-null group → `NULL`, not `0` |
| `avg()` / `mean()` | `F.avg("col")` / `F.mean("col")` | Identical functions; nulls excluded from both numerator and denominator |
| `min()` / `max()` | `F.min("col")` / `F.max("col")` | Ignores nulls; string columns sort lexicographically |
| `countDistinct()` | `F.countDistinct("col")` | Excludes nulls from the count; exact but can be costly at scale |
| `approx_count_distinct()` | `F.approx_count_distinct("col", rsd)` | Probabilistic estimate; use for very large/high-cardinality data |
| Multiple aggregations | one `.agg(f1, f2, f3, ...)` call | Computed in a single pass — don't chain separate `.agg()` calls |
| Aliases | `.alias("name")` on each aggregate | Always alias; default names have parentheses and are unwieldy |
| Conditional aggregation | `F.sum(when(cond, val).otherwise(...))` | Presence/absence of `.otherwise()` changes `avg()`'s denominator |
| Filter before aggregation | `df.filter(...).groupBy(...).agg(...)` | Can make whole groups vanish if no rows survive |
| Filter after aggregation | `df.groupBy(...).agg(...).filter(...)` | Equivalent to SQL's `HAVING` |
| Aggregation with expressions | `F.sum(col("a") * col("b"))` | Cross-aggregate math needs a follow-up `.withColumn()` |
| Global aggregation | `df.agg(...)` (no `groupBy`) | Always 1 row; empty DataFrame → count=0 but sum/avg/min/max=NULL |

## General Rules to Remember

1. **`groupBy()` alone does nothing visible** — always chain `.count()`, `.agg()`, or another
   aggregation method.
2. **Nulls are excluded, not zeroed**, by `sum`, `avg`, `min`, `max`, `count(col)`, and
   `countDistinct` — an all-null group yields `NULL` (except `count`, which yields `0`).
3. **`count("*")` vs `count("column")` are different** — the former counts all rows, the latter
   only non-null values in that column.
4. **Prefer the explicit function-call style with `.alias()`** over the dictionary shorthand —
   it's the only way to apply multiple functions to the same column and get readable output
   names.
5. **Filtering before vs. after aggregation are semantically different** — before can drop
   whole groups; after (like SQL `HAVING`) filters the summarized results while keeping every
   group in the initial computation.
6. **Conditional aggregation's `.otherwise()` choice matters a lot for `avg()`** — decide
   whether non-matching rows should be excluded (no `.otherwise()`) or counted as zero
   (`.otherwise(0)`).
7. **Global aggregation (`.agg()` with no `groupBy`) always returns a 1-row DataFrame**, not a
   raw Python value — extract with `.collect()[0][0]` or `.first()[0]` when you need a scalar.

---

## Running This Guide Locally

```bash
pip install pyspark   # requires Java 8/11/17 installed and JAVA_HOME set
python your_script.py
```
