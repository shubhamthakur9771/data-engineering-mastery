# PySpark: Joins — A Complete Beginner's Guide

Run this locally, top to bottom, in a notebook or `.py` script. Every topic has a plain
explanation, several runnable examples, and edge cases.

---

## 0. Setup

```bash
pip install pyspark==3.5.1
```

```python
from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("joins-guide")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
```

We'll reuse these two small DataFrames throughout most sections:

```python
employees = spark.createDataFrame(
    [(1, "Alice", 10), (2, "Bob", 20), (3, "Carol", None), (4, "Dave", 40)],
    ["emp_id", "name", "dept_id"]
)

departments = spark.createDataFrame(
    [(10, "Engineering"), (20, "Sales"), (30, "Marketing"), (None, "Unassigned")],
    ["dept_id", "dept_name"]
)

employees.show()
# +------+-----+-------+
# |emp_id| name|dept_id|
# +------+-----+-------+
# |     1|Alice|     10|
# |     2|  Bob|     20|
# |     3|Carol|   null|
# |     4| Dave|     40|
# +------+-----+-------+

departments.show()
# +-------+-----------+
# |dept_id|  dept_name|
# +-------+-----------+
# |     10|Engineering|
# |     20|      Sales|
# |     30|  Marketing|
# |   null| Unassigned|
# +-------+-----------+
```

Note on purpose: `Carol` has no department (`dept_id=None`), `Dave`'s dept (40) doesn't
exist in `departments`, `Marketing` (30) has no employees, and there's a null-key row on
both sides to demonstrate join null behavior later.

---

## 1. Inner Join

Keeps only rows where the join key matches on **both** sides. This is the default `how`
if you don't specify one.

### Example 1.1 — basic inner join

```python
employees.join(departments, on="dept_id", how="inner").show()
# +-------+------+-----+-----------+
# |dept_id|emp_id| name|  dept_name|
# +-------+------+-----+-----------+
# |     10|     1|Alice|Engineering|
# |     20|     2|  Bob|      Sales|
# +-------+------+-----+-----------+
# Carol (null dept) dropped, Dave (dept 40, doesn't exist) dropped,
# Marketing (no employees) dropped.
```

### Example 1.2 — `how` defaults to inner if omitted

```python
employees.join(departments, on="dept_id").show()   # identical result to above
```

### Example 1.3 — inner join is symmetric (order of tables doesn't change row content)

```python
departments.join(employees, on="dept_id", how="inner").show()
# same matched rows, just column order differs
```

### Edge case: matching on a null key never happens in a plain inner join

Both tables have a `dept_id = null` row, but they will **never** match each other in a
standard join — see Section 15 (Null Behavior) for the full explanation and the
null-safe workaround.

---

## 2. Left Join (a.k.a. Left Outer Join)

Keeps **all rows from the left table**, filling right-side columns with `null` when
there's no match.

### Example 2.1 — basic left join

```python
employees.join(departments, on="dept_id", how="left").show()
# +-------+------+-----+-----------+
# |dept_id|emp_id| name|  dept_name|
# +-------+------+-----+-----------+
# |     10|     1|Alice|Engineering|
# |     20|     2|  Bob|      Sales|
# |   null|     3|Carol|       null|
# |     40|     4| Dave|       null|
# +-------+------+-----+-----------+
# ALL 4 employees kept. Carol and Dave get null dept_name.
```

### Example 2.2 — accepted spellings (all equivalent)

```python
employees.join(departments, on="dept_id", how="left").show()
employees.join(departments, on="dept_id", how="left_outer").show()
employees.join(departments, on="dept_id", how="leftouter").show()
```

### Example 2.3 — using a left join to find "employees with no matching department"

```python
employees.join(departments, on="dept_id", how="left") \
    .filter(F.col("dept_name").isNull()) \
    .show()
# returns Carol and Dave — the "unmatched" rows
# (better tool for exactly this: left_anti, see Section 6)
```

---

## 3. Right Join (a.k.a. Right Outer Join)

Keeps **all rows from the right table**, filling left-side columns with `null` when
there's no match. Just the mirror image of a left join — in practice most people avoid
`right` and just swap table order + use `left`, but it's good to recognize.

### Example 3.1 — basic right join

```python
employees.join(departments, on="dept_id", how="right").show()
# +-------+------+-----+-----------+
# |dept_id|emp_id| name|  dept_name|
# +-------+------+-----+-----------+
# |     10|     1|Alice|Engineering|
# |     20|     2|  Bob|      Sales|
# |     30|  null| null|  Marketing|
# |   null|  null| null| Unassigned|
# +-------+------+-----+-----------+
# ALL 4 departments kept. Marketing and the null-dept row get null employee columns.
```

### Example 3.2 — right join is equivalent to swapping tables and left-joining

```python
departments.join(employees, on="dept_id", how="left").show()
# same result set as Example 3.1 (column order differs)
```

### Edge case

`right_outer` / `rightouter` are accepted spellings too. There is no functional
difference between `df1.join(df2, how="right")` and `df2.join(df1, how="left")` other
than column ordering — pick whichever reads more naturally in your pipeline.

---

## 4. Full Outer Join

Keeps **all rows from both sides**, matched where possible, `null`-filled on whichever
side didn't match.

### Example 4.1 — basic full outer join

```python
employees.join(departments, on="dept_id", how="full").show()
# +-------+------+-----+-----------+
# |dept_id|emp_id| name|  dept_name|
# +-------+------+-----+-----------+
# |   null|     3|Carol|       null|
# |   null|  null| null| Unassigned|
# |     10|     1|Alice|Engineering|
# |     20|     2|  Bob|      Sales|
# |     30|  null| null|  Marketing|
# |     40|     4| Dave|       null|
# +-------+------+-----+-----------+
# Everything appears: matched rows, unmatched employees, unmatched departments.
# Notice the two null-dept_id rows do NOT merge into one row (see Section 15).
```

### Example 4.2 — accepted spellings

```python
employees.join(departments, on="dept_id", how="full").show()
employees.join(departments, on="dept_id", how="outer").show()
employees.join(departments, on="dept_id", how="fullouter").show()
employees.join(departments, on="dept_id", how="full_outer").show()
```

### Example 4.3 — using full outer join to reconcile two datasets

```python
# classic use case: find rows that exist on only one side (data reconciliation)
employees.join(departments, on="dept_id", how="full") \
    .filter(F.col("name").isNull() | F.col("dept_name").isNull()) \
    .show()
```

---

## 5. Left Semi Join

Returns rows from the **left table only** (no right-side columns at all) where a match
exists in the right table. Think of it as a "filter using another table," like a SQL
`WHERE EXISTS`.

### Example 5.1 — basic left semi join

```python
employees.join(departments, on="dept_id", how="left_semi").show()
# +-------+------+-----+
# |dept_id|emp_id| name|
# +-------+------+-----+
# |     10|     1|Alice|
# |     20|     2|  Bob|
# +-------+------+-----+
# Only employee columns are returned. No dept_name column at all, even though it
# "matched" — semi join never brings in right-side columns.
```

### Example 5.2 — accepted spelling

```python
employees.join(departments, on="dept_id", how="leftsemi").show()
```

### Example 5.3 — semi join vs inner join + select — same rows, cleaner intent

```python
# These are equivalent for this shape of query, but semi join is faster
# (no duplication if the right table has multiple matches per key) and clearer intent.
inner_then_select = employees.join(departments, on="dept_id", how="inner").select(employees["*"])
semi = employees.join(departments, on="dept_id", how="left_semi")
```

### Edge case: semi join never duplicates left rows even with multiple right matches

```python
dept_multi = spark.createDataFrame(
    [(10, "Engineering"), (10, "Eng-Annex")], ["dept_id", "dept_name"]
)
employees.join(dept_multi, on="dept_id", how="inner").show()   # Alice appears TWICE
employees.join(dept_multi, on="dept_id", how="left_semi").show()  # Alice appears ONCE
```

---

## 6. Left Anti Join

Returns rows from the **left table only** where **no match** exists in the right table.
The exact opposite of left semi — this is the idiomatic way to find "what's missing."

### Example 6.1 — basic left anti join

```python
employees.join(departments, on="dept_id", how="left_anti").show()
# +-------+------+-----+
# |dept_id|emp_id| name|
# +-------+------+-----+
# |   null|     3|Carol|
# |     40|     4| Dave|
# +-------+------+-----+
# Employees whose dept_id has no matching department row.
```

### Example 6.2 — accepted spelling

```python
employees.join(departments, on="dept_id", how="leftanti").show()
```

### Example 6.3 — this is the correct replacement for "left join + filter isNull"

```python
# Prefer this (single-pass, no wide intermediate result, clearer intent):
employees.join(departments, on="dept_id", how="left_anti").show()

# over this (works, but wasteful — builds full left join first, then filters):
employees.join(departments, on="dept_id", how="left") \
    .filter(F.col("dept_name").isNull()).select(employees["*"])
```

### Edge case: left anti join and null keys

Because a `null` join key never matches anything (see Section 15), Carol's null
`dept_id` automatically qualifies as "unmatched" and shows up in the anti join — even
though `departments` also has a null-key row.

---

## 7. Cross Join

Produces the **Cartesian product** — every row of the left table paired with every row
of the right table. No join key involved. Use with care: result size = `len(left) *
len(right)`, which explodes fast.

### Example 7.1 — explicit cross join

```python
sizes = spark.createDataFrame([("S",), ("M",), ("L",)], ["size"])
colors = spark.createDataFrame([("Red",), ("Blue",)], ["color"])

sizes.crossJoin(colors).show()
# +----+-----+
# |size|color|
# +----+-----+
# |   S|  Red|
# |   S| Blue|
# |   M|  Red|
# |   M| Blue|
# |   L|  Red|
# |   L| Blue|
# +----+-----+
# 3 x 2 = 6 rows — every combination, useful for generating all size/color SKU pairs.
```

### Example 7.2 — `join(..., how="cross")` is equivalent

```python
sizes.join(colors, how="cross").show()
```

### Example 7.3 — Spark blocks accidental cross joins by default

```python
# If you write a .join() with NO "on" condition and NOT how="cross", Spark 3.x
# will actually still run it as a cross join by default in most configs, but if
# spark.sql.crossJoin.enabled is False (older defaults) you'd get:
# AnalysisException: Detected implicit cartesian product ... use crossJoin or enable
# spark.sql.crossJoin.enabled=true

# Safe pattern: always be explicit
sizes.crossJoin(colors).show()
```

### Edge case: accidental cross joins from a mistyped join condition

```python
# BUG: comma between DataFrames in SQL-style without a WHERE clause = cross join
spark.sql("""
  SELECT * FROM employees_view, departments_view
""")  # if you forget the WHERE dept match, you silently get a cartesian product
```

---

## 8. Single-Column Joins

The simplest and most common case — join on exactly one shared key column.

### Example 8.1 — string column name shortcut (avoids duplicate column)

```python
employees.join(departments, on="dept_id", how="inner").show()
# "dept_id" appears ONCE in the output — Spark automatically de-dupes when you pass
# a column NAME (string) to "on", instead of a boolean expression.
```

### Example 8.2 — explicit boolean condition (keeps BOTH dept_id columns — see Section 12)

```python
employees.join(departments, employees.dept_id == departments.dept_id, how="inner").show()
# +------+-----+-------+-------+-----------+
# |emp_id| name|dept_id|dept_id|  dept_name|
# +------+-----+-------+-------+-----------+
# ...two dept_id columns now, ambiguous if referenced by name later!
```

**Rule of thumb:** prefer `on="col_name"` (string form) for single-column equi-joins —
it avoids the duplicate-column headache entirely.

---

## 9. Multiple-Column Joins (composite keys)

### Example 9.1 — list of column names (string form, no duplicates)

```python
sales = spark.createDataFrame(
    [(2024, 1, 100.0), (2024, 2, 200.0), (2025, 1, 150.0)],
    ["year", "month", "revenue"]
)
targets = spark.createDataFrame(
    [(2024, 1, 90.0), (2024, 2, 210.0), (2025, 3, 50.0)],
    ["year", "month", "target"]
)

sales.join(targets, on=["year", "month"], how="inner").show()
# +----+-----+-------+------+
# |year|month|revenue|target|
# +----+-----+-------+------+
# |2024|    1|  100.0|  90.0|
# |2024|    2|  200.0| 210.0|
# +----+-----+-------+------+
# both key columns appear ONCE each
```

### Example 9.2 — explicit multi-condition boolean expression (duplicates keys)

```python
sales.join(
    targets,
    (sales.year == targets.year) & (sales.month == targets.month),
    how="inner"
).show()
# now year and month EACH appear twice — must disambiguate with aliases (Section 11)
```

### Example 9.3 — composite key left join to find months with no target set

```python
sales.join(targets, on=["year", "month"], how="left_anti").show()
# +----+-----+-------+
# |year|month|revenue|
# +----+-----+-------+
# |2025|    1|  150.0|
# +----+-----+-------+
```

---

## 10. Expression Joins (non-equi joins / conditions beyond simple equality)

Join conditions don't have to be `=`. Any boolean expression works — ranges,
inequalities, `LIKE`, multiple ANDed/ORed conditions.

### Example 10.1 — range join (e.g., matching a value into a bucket/tier table)

```python
transactions = spark.createDataFrame(
    [(1, 45.0), (2, 120.0), (3, 300.0)], ["txn_id", "amount"]
)
tiers = spark.createDataFrame(
    [("bronze", 0.0, 99.99), ("silver", 100.0, 199.99), ("gold", 200.0, 999.99)],
    ["tier", "min_amt", "max_amt"]
)

transactions.join(
    tiers,
    (transactions.amount >= tiers.min_amt) & (transactions.amount <= tiers.max_amt),
    how="inner"
).select("txn_id", "amount", "tier").show()
# +------+------+------+
# |txn_id|amount|  tier|
# +------+------+------+
# |     1|  45.0|bronze|
# |     2| 120.0|silver|
# |     3| 300.0|  gold|
# +------+------+------+
```

### Example 10.2 — inequality join (e.g., "events after the reference date")

```python
events = spark.createDataFrame([(1, "2024-01-10")], ["id", "event_date"])
promos = spark.createDataFrame(
    [("SPRING", "2024-01-01", "2024-03-31"), ("SUMMER", "2024-06-01", "2024-08-31")],
    ["promo", "start_date", "end_date"]
)
events.join(
    promos,
    (events.event_date >= promos.start_date) & (events.event_date <= promos.end_date)
).show()
```

### Example 10.3 — combining equality AND inequality (common in SCD/time-window joins)

```python
prices = spark.createDataFrame(
    [("AAPL", "2024-01-01", "2024-06-30", 150.0),
     ("AAPL", "2024-07-01", "2024-12-31", 180.0)],
    ["symbol", "valid_from", "valid_to", "price"]
)
orders2 = spark.createDataFrame([(1, "AAPL", "2024-08-15")], ["order_id", "symbol", "order_date"])

orders2.join(
    prices,
    (orders2.symbol == prices.symbol) &
    (orders2.order_date >= prices.valid_from) &
    (orders2.order_date <= prices.valid_to),
    how="inner"
).select("order_id", orders2.symbol, "order_date", "price").show()
# classic "point-in-time" / slowly-changing-dimension lookup pattern
```

### Edge case: expression joins can't use the `on="col_name"` string shortcut

Because the condition isn't a simple shared-name equality, you must use full boolean
expressions with DataFrame-qualified columns (`df1.col`, `df2.col`), which means you'll
usually need aliases too (next section) to keep things readable and unambiguous.

---

## 11. Aliases

Aliasing DataFrames lets you refer to same-named columns unambiguously, especially
important for self-joins and expression joins.

### Example 11.1 — basic alias usage

```python
e = employees.alias("e")
d = departments.alias("d")

e.join(d, e.dept_id == d.dept_id, how="inner") \
 .select(e.emp_id, e.name, d.dept_name) \
 .show()
```

### Example 11.2 — alias with `F.col("alias.column")` string syntax

```python
e.join(d, F.col("e.dept_id") == F.col("d.dept_id"), how="inner") \
 .select(F.col("e.name"), F.col("d.dept_name")) \
 .show()
```

### Example 11.3 — self-join requires aliases (otherwise totally ambiguous)

```python
emp2 = spark.createDataFrame(
    [(1, "Alice", None), (2, "Bob", 1), (3, "Carol", 1), (4, "Dave", 2)],
    ["emp_id", "name", "manager_id"]
)

staff = emp2.alias("staff")
mgr = emp2.alias("mgr")

staff.join(mgr, F.col("staff.manager_id") == F.col("mgr.emp_id"), how="left") \
     .select(
         F.col("staff.name").alias("employee"),
         F.col("mgr.name").alias("manager")
     ).show()
# +--------+-------+
# |employee|manager|
# +--------+-------+
# |   Alice|   null|
# |     Bob|  Alice|
# |   Carol|  Alice|
# |    Dave|    Bob|
# +--------+-------+
```

### Edge case: aliasing does NOT rename columns in the schema, only in reference scope

```python
e.printSchema()   # still shows "emp_id", "name", "dept_id" -- alias is a join-time label,
                   # not a permanent rename. Use withColumnRenamed for that.
```

---

## 12. Duplicate Column Names

Happens whenever you join on an explicit boolean condition (instead of the `on="name"`
string shortcut) and both sides share a column name. Left unresolved, this becomes a
runtime `AnalysisException` the moment you try to reference that column name.

### Example 12.1 — the problem

```python
joined = employees.join(departments, employees.dept_id == departments.dept_id, how="inner")
joined.columns
# ['emp_id', 'name', 'dept_id', 'dept_id', 'dept_name']  <- dept_id appears TWICE

joined.select("dept_id").show()
# AnalysisException: Reference 'dept_id' is ambiguous, could be: dept_id, dept_id.
```

### Example 12.2 — fix 1: use the `on="col_name"` string form (best when a simple equi-join)

```python
employees.join(departments, on="dept_id", how="inner").columns
# ['dept_id', 'emp_id', 'name', 'dept_name']  <- single dept_id, dedup automatic
```

### Example 12.3 — fix 2: alias + explicit select, dropping the redundant column

```python
e, d = employees.alias("e"), departments.alias("d")
resolved = e.join(d, F.col("e.dept_id") == F.col("d.dept_id"), how="inner") \
            .select(F.col("e.emp_id"), F.col("e.name"),
                     F.col("e.dept_id"), F.col("d.dept_name"))
resolved.show()
```

### Example 12.4 — fix 3: rename before joining

```python
d_renamed = departments.withColumnRenamed("dept_id", "dept_id_right")
employees.join(d_renamed, employees.dept_id == d_renamed.dept_id_right, how="inner") \
         .drop("dept_id_right") \
         .show()
```

### Example 12.5 — fix 4: `.drop()` the duplicate right-side column post-join

```python
joined2 = employees.join(departments, employees.dept_id == departments.dept_id, how="left")
joined2.drop(departments.dept_id).show()   # keep only the left-side dept_id
```

---

## 13. Selecting Post-Join Columns

### Example 13.1 — selecting via original DataFrame references (works even after join)

```python
e, d = employees.alias("e"), departments.alias("d")
result = e.join(d, F.col("e.dept_id") == F.col("d.dept_id"), how="left")
result.select(e.emp_id, e.name, d.dept_name).show()
```

### Example 13.2 — `select("*")` after single-column `on=` join (no ambiguity)

```python
employees.join(departments, on="dept_id", how="inner").select("*").show()
```

### Example 13.3 — reordering / renaming columns post-join

```python
employees.join(departments, on="dept_id", how="left") \
    .select(
        F.col("emp_id"),
        F.col("name").alias("employee_name"),
        F.col("dept_name").alias("department")
    ).show()
```

### Example 13.4 — dropping unwanted columns post-join

```python
employees.join(departments, on="dept_id", how="left").drop("dept_id").show()
```

### Edge case: `df["col"]` vs `F.col("col")` after a self-join

After joining a DataFrame with an alias of itself, plain `F.col("name")` is ambiguous
(two columns are literally both named `name`). You must use the alias-qualified form
(`F.col("staff.name")`) or the object reference (`staff.name`) — see Section 11.

---

## 14. Basic Broadcast Join

A **broadcast join** ships a small table's full data to every executor, avoiding a
shuffle of the large table. Use when one side is small enough to fit comfortably in
executor memory (rule of thumb: a few hundred MB or less — Spark's default auto-broadcast
threshold is 10MB, configurable).

### Example 14.1 — explicit broadcast hint

```python
from pyspark.sql.functions import broadcast

employees.join(broadcast(departments), on="dept_id", how="inner").show()
```

### Example 14.2 — inspect the physical plan to confirm it's a `BroadcastHashJoin`

```python
employees.join(broadcast(departments), on="dept_id", how="inner").explain()
# look for "BroadcastHashJoin" in the plan output — confirms it worked
```

### Example 14.3 — checking/adjusting the auto-broadcast threshold

```python
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")   # default: 10485760 (10MB)

# Spark will auto-broadcast small tables under this size WITHOUT an explicit hint.
# Raise it if your small table is a bit bigger but still safe to broadcast:
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)  # 50MB

# Or disable auto-broadcast entirely (forces shuffle joins unless hinted):
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
```

### Example 14.4 — SQL-style broadcast hint

```python
employees.createOrReplaceTempView("employees_view")
departments.createOrReplaceTempView("departments_view")

spark.sql("""
    SELECT /*+ BROADCAST(d) */ e.*, d.dept_name
    FROM employees_view e
    JOIN departments_view d ON e.dept_id = d.dept_id
""").show()
```

### Edge case: broadcasting a table that's too large

```python
# Forcing broadcast() on a genuinely large DataFrame can cause driver/executor
# out-of-memory errors or very slow collection — only broadcast tables you KNOW are
# small (dimension/lookup tables), never broadcast the "big" side of a join.
```

---

## 15. Null Behavior in Joins (deep dive)

Covered briefly above; consolidated here because it's the single most common source of
"missing rows" bugs in join logic.

### Example 15.1 — null keys never match, in ANY join type, even each other

```python
left_n = spark.createDataFrame([(1, "a"), (None, "b")], ["k", "v_l"])
right_n = spark.createDataFrame([(1, "x"), (None, "y")], ["k", "v_r"])

left_n.join(right_n, on="k", how="inner").show()
# +---+---+---+
# |  k|v_l|v_r|
# +---+---+---+
# |  1|  a|  x|
# +---+---+---+
# The two null-k rows do NOT match each other.
```

### Example 15.2 — this means full outer join shows null keys as TWO separate rows

```python
left_n.join(right_n, on="k", how="full").show()
# +----+----+----+
# |   k| v_l| v_r|
# +----+----+----+
# |null|   b|null|
# |null|null|   y|
# |   1|   a|   x|
# +----+----+----+
```

### Example 15.3 — null-safe join with `eqNullSafe` merges them into one row

```python
left_n.join(right_n, left_n.k.eqNullSafe(right_n.k), how="full").show()
# +----+----+----+----+
# |   k| v_l|   k| v_r|
# +----+----+----+----+
# |null|   b|null|   y|   <- now matched into ONE row
# |   1|   a|   1|   x|
# +----+----+----+----+
```

### Example 15.4 — finding "unmatched" rows correctly (don't use `= ` for this)

```python
# CORRECT: left_anti already handles nulls properly
employees.join(departments, on="dept_id", how="left_anti").show()

# ALSO CORRECT: left join + isNull check
employees.join(departments, on="dept_id", how="left") \
    .filter(F.col("dept_name").isNull()).show()
```

### Example 15.5 — nulls introduced BY the join (unmatched side) vs nulls that already existed

Be careful distinguishing "this value was null in the source data" from "this value is
null because there was no match." After a left join, `dept_name IS NULL` could mean
either the department genuinely has no name (unlikely here) or there was no match at
all — usually the latter, but always verify with your business key.

```python
employees.join(departments, on="dept_id", how="left") \
    .select("emp_id", "dept_id", "dept_name") \
    .withColumn("match_status",
        F.when(F.col("dept_id").isNull(), "NO_DEPT_ASSIGNED")
         .when(F.col("dept_name").isNull(), "DEPT_NOT_FOUND")
         .otherwise("MATCHED")
    ).show()
```

---

## 16. Join Validation (sanity-checking your join before trusting the output)

Joins are the #1 cause of silent row-count bugs (fan-out duplication, unexpected drops).
Always validate.

### Example 16.1 — row count sanity check (fan-out detection)

```python
before = employees.count()
after = employees.join(departments, on="dept_id", how="left").count()
print(f"employees before: {before}, after left join: {after}")
if after > before:
    print("WARNING: join caused fan-out — right side has duplicate keys!")
```

### Example 16.2 — check for duplicate keys on the "lookup" side before joining

```python
dupe_keys = departments.groupBy("dept_id").count().filter("count > 1")
if dupe_keys.count() > 0:
    print("WARNING: departments has duplicate dept_id values — join may fan out:")
    dupe_keys.show()
```

### Example 16.3 — verify expected match rate (how many rows actually matched)

```python
joined = employees.join(departments, on="dept_id", how="left")
total = joined.count()
matched = joined.filter(F.col("dept_name").isNotNull()).count()
print(f"Match rate: {matched}/{total} ({matched/total:.1%})")
```

### Example 16.4 — confirm join keys have compatible types before joining

```python
employees.printSchema()     # dept_id: long (or int)
departments.printSchema()   # dept_id: long (or int)
# If types differ (e.g., one is StringType, other IntegerType), Spark may still join
# but silently produce ZERO matches due to implicit cast edge cases — always check.
```

### Example 16.5 — use `left_anti` both directions to see what's missing on each side

```python
print("Employees with no matching dept:")
employees.join(departments, on="dept_id", how="left_anti").show()

print("Departments with no employees:")
departments.join(employees, on="dept_id", how="left_anti").show()
```

### Example 16.6 — assert row-count expectations in a pipeline (fail fast)

```python
expected_rows = employees.count()
result = employees.join(departments, on="dept_id", how="left")
assert result.count() == expected_rows, \
    f"Left join changed row count! expected {expected_rows}, got {result.count()}"
```

---

## Quick Reference Cheat Sheet

| Join type | `how=` value(s) | Keeps |
|---|---|---|
| Inner | `"inner"` (default) | Only matched rows |
| Left outer | `"left"`, `"left_outer"`, `"leftouter"` | All left rows |
| Right outer | `"right"`, `"right_outer"`, `"rightouter"` | All right rows |
| Full outer | `"full"`, `"outer"`, `"full_outer"`, `"fullouter"` | All rows, both sides |
| Left semi | `"left_semi"`, `"leftsemi"` | Left rows with a match (left cols only) |
| Left anti | `"left_anti"`, `"leftanti"` | Left rows with NO match (left cols only) |
| Cross | `.crossJoin()` or `how="cross"` | Every combination (Cartesian product) |

| Task | How |
|---|---|
| Avoid duplicate join-key column | `on="col_name"` (string), not a boolean expr |
| Disambiguate same-named columns | `.alias("x")` + `F.col("x.col")` or `df.col` |
| Self-join | Two aliases of the same DataFrame |
| Non-equi / range join | Boolean expression with `<`, `>`, `BETWEEN`-style logic |
| Ship small table to all executors | `F.broadcast(small_df)` |
| Check for fan-out before joining | `groupBy(key).count().filter("count > 1")` on the "lookup" side |
| Find unmatched rows | `how="left_anti"` (not `left join + filter`, though that also works) |
| Match null keys together | `left.col.eqNullSafe(right.col)` |

---

Run the blocks in order — later sections reuse `employees`, `departments`, `e`, `d`, etc.
defined earlier in the file.
