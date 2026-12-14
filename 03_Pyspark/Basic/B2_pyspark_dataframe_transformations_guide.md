# PySpark DataFrame Transformations — Complete Beginner Guide

This guide covers every topic you listed, with runnable examples and edge cases. It assumes you're running PySpark locally (e.g., `pip install pyspark`, Java 8/11/17 installed).

---

## 0. Setup — Run this first

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("DataFrameTransformations") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")  # reduce noisy logs on local runs

data = [
    (1, "Alice", 29, "Sales",     55000.0, "alice@corp.com",   ["python", "sql"]),
    (2, "Bob",   35, "Engineering", 85000.0, "bob@corp.com",   ["java", "scala"]),
    (3, "carol", 41, "Engineering", 95000.0, "carol@corp.com", ["python", "spark", "sql"]),
    (4, "Dave",  23, "Sales",     42000.0, None,               ["excel"]),
    (5, "Eve",   35, "Marketing", 61000.0, "eve@corp.com",     None),
    (6, None,    31, "Sales",     55000.0, "unknown@corp.com", []),
    (7, "Frank", None, "Engineering", None, "frank@corp.com",  ["python"]),
]

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("dept", StringType(), True),
    StructField("salary", DoubleType(), True),
    StructField("email", StringType(), True),
    StructField("skills", ArrayType(StringType()), True),
])

df = spark.createDataFrame(data, schema)
df.show(truncate=False)
```

Output:
```
+---+-----+----+-----------+-------+----------------+--------------------+
|id |name |age |dept       |salary |email           |skills              |
+---+-----+----+-----------+-------+----------------+--------------------+
|1  |Alice|29  |Sales      |55000.0|alice@corp.com  |[python, sql]       |
|2  |Bob  |35  |Engineering|85000.0|bob@corp.com    |[java, scala]       |
|3  |carol|41  |Engineering|95000.0|carol@corp.com  |[python, spark, sql]|
|4  |Dave |23  |Sales      |42000.0|null            |[excel]             |
|5  |Eve  |35  |Marketing  |61000.0|eve@corp.com    |null                |
|6  |null |31  |Sales      |55000.0|unknown@corp.com|[]                  |
|7  |Frank|null|Engineering|null   |frank@corp.com  |[python]            |
+---+-----+----+-----------+-------+----------------+--------------------+
```

We'll reuse this `df` throughout. Deliberately messy — has nulls, empty arrays, mixed-case strings — so edge cases actually show up.

**Key beginner mindset:** DataFrame transformations are **lazy**. `df.select(...)` doesn't compute anything — it just builds a plan. Only "actions" like `.show()`, `.collect()`, `.count()` trigger execution. This matters because errors from bad column names sometimes only surface at action time, not at the transformation line.

---

## 1. `select` — choosing columns

```python
# By string name
df.select("name", "age").show()

# By Column object (needed for expressions)
df.select(F.col("name"), F.col("age") + 1).show()

# Mixing strings and expressions
df.select("id", (F.col("salary") * 1.1).alias("salary_with_raise")).show()

# Select all columns
df.select("*").show()

# Select using a list (very common pattern)
cols = ["id", "name", "dept"]
df.select(cols).show()

# Select with a computed/derived column inline
df.select("name", F.upper("name").alias("name_upper")).show()
```

### Edge cases
- `df.select("naem")` → **AnalysisException** at execution time (typo not caught until Spark resolves the plan). Always double check column names with `df.columns`.
- `df.select("name", "age", "name")` → duplicate column allowed, both appear; but referencing `df["name"]` afterward becomes ambiguous.
- Selecting a column that doesn't exist yet (e.g., before `withColumn` creates it) fails — order of operations matters.
- `select("*")` after a join with same-named columns on both sides causes **ambiguous column reference** errors downstream — alias DataFrames before joining to avoid this.

---

## 2. `selectExpr` — SQL-string-based select

Lets you write SQL expressions as strings instead of `F.col(...)` chains.

```python
df.selectExpr("id", "name", "salary * 1.1 as salary_with_raise").show()

df.selectExpr("upper(name) as name_upper", "age + 1 as age_next_year").show()

# CASE WHEN logic directly in SQL string
df.selectExpr(
    "name",
    "CASE WHEN salary >= 60000 THEN 'high' WHEN salary IS NULL THEN 'unknown' ELSE 'low' END as salary_band"
).show()
```

### Edge cases
- `selectExpr` uses **SQL syntax**, not Python — `salary * 1.1` works, but Python-only syntax like `salary ** 2` does NOT (SQL uses `pow(salary, 2)`).
- String must be valid Spark SQL; a typo (e.g., missing `as`) gives a parse error, not a Python error — read the error message carefully, it references SQL grammar.
- `selectExpr("*")` works too, same as `select("*")`.
- Column names with spaces/special chars need backticks: `selectExpr("`first name`")`.

---

## 3. `filter` / `where` — row filtering

`filter` and `where` are **100% identical** — `where` exists only because it reads more like SQL. Use whichever you prefer.

```python
df.filter(F.col("age") > 30).show()
df.where(F.col("age") > 30).show()          # identical result

# String-expression form (SQL-like)
df.filter("age > 30").show()
df.where("dept = 'Sales'").show()

# Comparison against null — see edge cases below
df.filter(F.col("email").isNull()).show()
df.filter(F.col("email").isNotNull()).show()
```

### Edge cases
- **Nulls are excluded by default from equality/comparison filters.** `df.filter(F.col("age") > 30)` silently drops rows where `age` is null (row id=7) — it does NOT error, it just isn't included. Beginners often expect null rows to show up somewhere; they don't unless you explicitly test `isNull()`.
- `df.filter(F.col("age") != 35)` also drops nulls — `!=` against null is neither true nor false, it's *unknown*, so the row is excluded.
- String-expression filters (`"age > 30"`) can't easily reference Python variables — use f-strings carefully (risk of SQL injection-like bugs if values come from user input) or prefer the `F.col` form for anything dynamic.
- Chaining multiple `.filter()` calls is equivalent to AND-ing them: `df.filter(...).filter(...)` — useful for readability.

---

## 4. Multiple conditions — `and` / `or` / `not`

**Never use Python's `and`, `or`, `not` keywords on Columns** — they don't work correctly (Python doesn't let you override boolean logic this way). Use `&`, `|`, `~` instead, and **always wrap each condition in parentheses**.

```python
# AND
df.filter((F.col("age") > 25) & (F.col("dept") == "Sales")).show()

# OR
df.filter((F.col("dept") == "Sales") | (F.col("dept") == "Marketing")).show()

# NOT
df.filter(~(F.col("dept") == "Engineering")).show()
# equivalent, often clearer:
df.filter(F.col("dept") != "Engineering").show()

# Combining AND + OR (parentheses control precedence, just like math)
df.filter(
    (F.col("dept") == "Engineering") & ((F.col("salary") > 90000) | (F.col("age") < 30))
).show()
```

### Edge cases
- **Missing parentheses is the #1 beginner bug.** `F.col("age") > 25 & F.col("dept") == "Sales"` breaks silently or throws a confusing error, because `&` has higher operator precedence than `>` in Python. Always parenthesize each comparison individually.
- `df.filter(F.col("age") > 25 and F.col("dept") == "Sales")` → raises `ValueError: Cannot convert column into bool` — a very common first-week error. This is because Python's `and` tries to call `__bool__()` on a Column, which Spark disallows.
- `~` negates including nulls carefully: `~F.col("age").isNull()` is the same as `.isNotNull()` — prefer the explicit method for readability.

---

## 5. `isin` — membership test

```python
df.filter(F.col("dept").isin("Sales", "Marketing")).show()

# From a Python list (common pattern — unpack with *)
depts = ["Sales", "Marketing"]
df.filter(F.col("dept").isin(*depts)).show()

# Negation
df.filter(~F.col("dept").isin(*depts)).show()
```

### Edge cases
- `isin` with an empty list: `F.col("dept").isin(*[])` → matches nothing (always False), doesn't error, but easy footgun if your filter list is built dynamically and ends up empty.
- `isin` does NOT match null values, even if `None` is in your list: `F.col("email").isin(None, "eve@corp.com")` will not catch rows where email is null — you need a separate `.isNull()` check combined with `|`.
- Case-sensitive: `"sales"` won't match `"Sales"`. Normalize case first if needed (see `like`/string functions below).

---

## 6. `between` — inclusive range filter

```python
df.filter(F.col("age").between(25, 35)).show()
# equivalent to: (age >= 25) & (age <= 35) — BOTH ENDS INCLUSIVE
```

### Edge cases
- **Both bounds are inclusive** — a common assumption mistake (some people expect exclusive upper bound like Python `range()`).
- Rows with null in the compared column are excluded, same null behavior as any comparison.
- Works on dates/timestamps too: `F.col("order_date").between("2024-01-01", "2024-12-31")`.
- If `lower > upper`, it just returns zero rows (no error).

---

## 7. `like` — SQL-style pattern matching (case-sensitive, simple wildcards)

Wildcards: `%` = any sequence of characters, `_` = exactly one character.

```python
df.filter(F.col("email").like("%corp.com")).show()      # ends with corp.com
df.filter(F.col("name").like("A%")).show()               # starts with A
df.filter(F.col("name").like("_ob")).show()               # exactly 3 chars ending in "ob" -> Bob
```

### Edge cases
- `like` is **case-sensitive** by default: `like("alice%")` will NOT match `"Alice"`. Use `F.lower(F.col("name")).like("alice%")` to do case-insensitive matching.
- Nulls: `like` on a null column returns null (excluded from filter), not an error.
- Literal `%` or `_` in your search string must be escaped with backslash: `like("50\\%")` to match a literal percent sign.
- `ilike` (case-insensitive `like`) is available in Spark 3.3+: `F.col("name").ilike("alice%")` — simpler than manually lower-casing.

---

## 8. `rlike` — regex pattern matching

```python
# Names starting with a vowel (case-sensitive here)
df.filter(F.col("name").rlike("^[AEIOU]")).show()

# Emails from "corp.com" domain specifically
df.filter(F.col("email").rlike("@corp\\.com$")).show()

# Multiple allowed prefixes using regex alternation
df.filter(F.col("dept").rlike("^(Sales|Marketing)$")).show()
```

### Edge cases
- Regex is standard Java regex syntax (not Python `re` syntax) — mostly overlaps, but escape characters like `\\.` (double backslash in Python strings) can trip people up.
- `rlike` on null returns null → excluded, same as `like`.
- No built-in case-insensitive flag directly — use `(?i)` inline flag: `rlike("(?i)^alice")`.
- Performance: regex filters are slower than `like`/`isin`/equality on large data — use only when you actually need pattern flexibility.

---

## 9. `distinct` — remove exact duplicate rows

```python
df.select("dept").distinct().show()

# distinct() on the whole DataFrame — every column must match to count as duplicate
df.distinct().show()
```

### Edge cases
- `distinct()` compares **entire rows** — two rows differing in even one column (like `id`) are NOT duplicates of each other. If your DataFrame has a unique `id` column, `df.distinct()` will do nothing (every row is already "distinct").
- Null-vs-null: two rows with `NULL` in the same column are treated as equal for distinct-comparison purposes (unlike SQL's three-valued logic elsewhere) — Spark treats `NULL == NULL` as true specifically for dedup purposes.
- `distinct()` triggers a full shuffle on large data — expensive on big datasets; there's no way around it since it needs to compare all rows.

---

## 10. `dropDuplicates` — remove duplicates by subset of columns

```python
# Same as distinct() when no columns specified
df.dropDuplicates().show()

# Dedup based on specific column(s) only — keeps ONE row per unique dept
df.dropDuplicates(["dept"]).show()

# Dedup by combination of columns
df.dropDuplicates(["dept", "age"]).show()
```

### Edge cases
- **Which row is kept when there are duplicates is not guaranteed/deterministic** unless you sort first. If you need a specific row (e.g., "keep the highest salary"), sort before dropping duplicates, or better, use window functions (`row_number()` over a partition) for deterministic control.
- `dropDuplicates(["dept"])` on our sample data keeps only 3 rows (one per department) — arbitrary which one, run it twice on a distributed cluster and you might not always get the same row (though on `local[*]` with small data it's often stable, don't rely on it).
- Column subset must exist — typo raises `AnalysisException`.

---

## 11. `withColumn` — add or replace a column

```python
# Add a new column
df.withColumn("salary_k", F.col("salary") / 1000).show()

# Replace an existing column (same name = overwrite)
df.withColumn("name", F.upper(F.col("name"))).show()

# Conditional column with when/otherwise
df.withColumn(
    "seniority",
    F.when(F.col("age") >= 35, "senior")
     .when(F.col("age") >= 28, "mid")
     .otherwise("junior")
).show()

# Column referencing another newly created column IN THE SAME chain
df.withColumn("bonus", F.col("salary") * 0.1) \
  .withColumn("total_comp", F.col("salary") + F.col("bonus")) \
  .show()
```

### Edge cases
- **`withColumn` in a loop is a well-known anti-pattern**: calling it hundreds of times (`for col in many_cols: df = df.withColumn(...)`) creates a huge query plan and can crash with `StackOverflowError` on large column counts. Use `.select()` with a list of expressions instead for many columns at once.
- `withColumn("salary", ...)` **silently overwrites** the existing `salary` column — no warning. If you meant to add a new column, double-check the name isn't already used.
- New column depends on nulls: `F.col("age") >= 35` where age is null → `when` condition evaluates to null/false-ish, falls through to `.otherwise()` — good to verify with `.otherwise("unknown")` explicitly if null handling matters.
- Order of chained `.withColumn()` calls matters if later ones reference earlier ones (as shown in `bonus`/`total_comp` example) — Spark resolves top-to-bottom.

---

## 12. `withColumnRenamed` — rename a single column

```python
df.withColumnRenamed("dept", "department").show()

# Renaming multiple columns — chain calls, or use a loop/dict
rename_map = {"dept": "department", "id": "employee_id"}
df2 = df
for old, new in rename_map.items():
    df2 = df2.withColumnRenamed(old, new)
df2.show()

# Alternative for many columns: toDF() with full column list
df.toDF(*["emp_id", "emp_name", "emp_age", "department", "emp_salary", "emp_email", "emp_skills"]).show()
```

### Edge cases
- Renaming a column that doesn't exist: `withColumnRenamed("nonexistent", "x")` does **not** raise an error — it just does nothing silently. Easy to miss a typo this way; verify with `.columns` afterward.
- Renaming to a name that already exists creates duplicate column names — later `select("that_name")` becomes ambiguous.
- `withColumnRenamed` only handles top-level column names, not nested struct fields (see Section 17 for nested renaming).

---

## 13. `drop` — remove columns

```python
df.drop("email").show()

# Drop multiple columns
df.drop("email", "skills").show()

# Drop using a list (unpack with *)
cols_to_drop = ["email", "skills"]
df.drop(*cols_to_drop).show()
```

### Edge cases
- Dropping a column that doesn't exist: **no error**, it's silently ignored (unlike `select` which errors on a missing column). This asymmetry surprises beginners.
- `drop` after a join with duplicate column names (e.g., both DataFrames have `id`) — dropping by string name might drop *both* if ambiguous; better to drop using the DataFrame-qualified column: `df.drop(df2["id"])`.
- Dropping all columns still leaves a DataFrame with zero columns but the same row count — `df.drop(*df.columns).count()` still returns the row count.

---

## 14. `alias` — rename column or DataFrame reference

```python
# Column alias (very common inside select/withColumn)
df.select(F.col("salary").alias("annual_salary")).show()

# DataFrame alias — essential for self-joins or disambiguating joins
df1 = df.alias("a")
df2 = df.alias("b")
joined = df1.join(df2, F.col("a.dept") == F.col("b.dept"), "inner")
joined.select(F.col("a.name"), F.col("b.name").alias("colleague_name")).show()
```

### Edge cases
- Without DataFrame `.alias()`, self-joins produce **ambiguous column reference** errors when you try to select columns by plain name (`"name"`) — Spark can't tell which side you mean.
- Column alias only changes the display name in the *current* select — it doesn't persist as a rename if you reselect the original column name elsewhere without reapplying alias.
- Chained aliases: `F.col("salary").alias("x").alias("y")` — only the last one wins.

---

## 15. `sort` / `orderBy` — sorting rows

`sort` and `orderBy` are **identical** (same as filter/where) — use whichever reads better.

```python
df.sort("age").show()                       # ascending by default
df.orderBy("age").show()                     # identical

# Descending
df.orderBy(F.col("age").desc()).show()
df.sort(F.desc("age")).show()                # equivalent shortcut

# Multiple columns, mixed direction
df.orderBy(F.col("dept").asc(), F.col("salary").desc()).show()

# String shorthand (single column only easily)
df.orderBy("dept", ascending=False).show()

# Multi-column with per-column ascending list
df.orderBy(["dept", "salary"], ascending=[True, False]).show()
```

### Edge cases
- **Null ordering**: by default, nulls sort **first** in ascending order and **last** in descending order. Override explicitly with `F.col("age").asc_nulls_last()` or `.desc_nulls_first()` if that default doesn't match your need — this trips up a lot of beginners doing "top N" queries where a null accidentally lands first.
- Sorting a large DataFrame is expensive (full shuffle) — avoid sorting before heavy transformations; sort as late as possible, ideally right before `.show()` or writing output.
- `orderBy` does not guarantee stable row order across partitions unless you sort by a unique tiebreaker column — ties on the sort column can appear in any order.

---

## 16. `limit` — take the first N rows

```python
df.limit(3).show()

# Common combo: sort then limit = "top N" pattern
df.orderBy(F.col("salary").desc()).limit(3).show()
```

### Edge cases
- `limit()` **without a preceding sort** returns an arbitrary N rows — not necessarily the "first" in any meaningful sense on a distributed dataset, since partitions are processed in parallel with no guaranteed order. Always sort first if you need deterministic "top N".
- `limit(0)` returns an empty DataFrame (valid, no error) — useful for grabbing just the schema: `df.limit(0)`.
- `limit(n)` where `n` > row count just returns all rows, no error.
- Unlike `filter`, `limit` is NOT lazily "free" — it can still trigger significant computation upstream since Spark needs to know which rows to keep.

---

## 17. Selecting nested fields (structs / arrays)

Let's build a nested example:

```python
nested_data = [
    (1, ("Alice", {"city": "NYC", "zip": "10001"}), ["python", "sql"]),
    (2, ("Bob",   {"city": "LA",  "zip": "90001"}), ["java"]),
]
nested_schema = StructType([
    StructField("id", IntegerType()),
    StructField("profile", StructType([
        StructField("name", StringType()),
        StructField("address", StructType([
            StructField("city", StringType()),
            StructField("zip", StringType()),
        ])),
    ])),
    StructField("skills", ArrayType(StringType())),
])
ndf = spark.createDataFrame(nested_data, nested_schema)
ndf.printSchema()
ndf.show(truncate=False)
```

```python
# Dot notation to reach nested struct fields
ndf.select("profile.name", "profile.address.city").show()

# Same thing with col() + getField / dot chaining
ndf.select(F.col("profile.name"), F.col("profile.address.zip")).show()

# Pull ALL fields out of a struct at once with dot-star
ndf.select("profile.*").show()          # flattens name, address (still nested) into top-level

# Array indexing (0-based)
ndf.select(F.col("skills")[0].alias("first_skill")).show()

# Array functions
ndf.select(F.size("skills").alias("num_skills")).show()
ndf.select(F.array_contains("skills", "python").alias("knows_python")).show()
ndf.select(F.explode("skills").alias("skill")).show()   # one row per array element

# Renaming a nested field requires rebuilding the struct
ndf.withColumn(
    "profile",
    F.struct(
        F.col("profile.name").alias("full_name"),
        F.col("profile.address").alias("address")
    )
).select("profile.full_name").show()
```

### Edge cases
- `select("profile.name")` works with dot notation directly in a string **only if there's no ambiguity** — if a top-level column is literally named `"profile.name"` (with a dot in the name, rare but possible from messy CSV headers), you must use backticks: ``F.col("`profile.name`")``.
- `explode()` on a **null array** drops the row entirely (produces zero rows for that record) — use `F.explode_outer()` if you want to keep a row with null for empty/null arrays.
- `explode()` on an **empty array `[]`** (not null) also produces zero rows for that record — same caveat, `explode_outer` preserves it as one row with null.
- Indexing an array out of bounds, e.g., `F.col("skills")[10]` when array has 2 elements, returns `null`, not an error.
- `withColumnRenamed` cannot rename nested fields directly — you must reconstruct the struct with `F.struct(...)` as shown above, or use `df.withColumn("profile", F.col("profile").withField("name", ...))` (Spark 3.1+, more surgical for single-field edits).

---

## 18. Chaining transformations

Since transformations are lazy and return new DataFrames, you chain them fluently:

```python
result = (
    df
    .filter(F.col("age").isNotNull())
    .filter((F.col("dept") == "Engineering") | (F.col("dept") == "Sales"))
    .withColumn("salary_band", F.when(F.col("salary") >= 70000, "high").otherwise("standard"))
    .select("id", "name", "dept", "salary", "salary_band")
    .dropDuplicates(["dept", "salary_band"])
    .orderBy(F.col("salary").desc())
    .limit(5)
)
result.show()
```

### Edge cases
- Wrap the whole chain in parentheses `(...)` (as above) instead of using `\` line continuations — cleaner and less error-prone with trailing whitespace bugs.
- Each step returns a **new** DataFrame (original `df` is never mutated) — if you don't reassign or chain, earlier `.filter()` calls have no effect: `df.filter(...)  # does nothing if you don't capture the result!`
- Long chains are lazy — nothing runs until an action (`.show()`, `.count()`, `.collect()`, `.write...`). If you want to inspect an intermediate step for debugging, add a temporary `.show()` mid-chain (breaks the fluent style but is fine for debugging) or split into named variables.
- Order matters for correctness even though Spark may reorder for *optimization* internally (predicate pushdown, etc.) — logically write filters before expensive column computations to make plans easier to reason about, but don't assume execution order matches code order exactly (check `.explain()` if curious).
- Use `.explain()` on a chained result to see the physical query plan — genuinely useful once you're past the basics, to check if filters got pushed down efficiently.

---

## Quick Reference Cheat-Sheet

| Function | Purpose | Common gotcha |
|---|---|---|
| `select` | choose/compute columns | typo in column name → error only at execution |
| `selectExpr` | SQL-string select | must be valid SQL syntax, not Python |
| `filter` / `where` | row filtering | identical functions; nulls silently excluded |
| `&` `\|` `~` | combine conditions | never use Python `and`/`or`/`not`; always parenthesize |
| `isin` | membership test | doesn't match `None`/null values |
| `between` | range filter | both bounds inclusive |
| `like` | wildcard match | case-sensitive; use `ilike` for case-insensitive |
| `rlike` | regex match | Java regex syntax, not Python `re` |
| `distinct` | dedup whole rows | compares ALL columns |
| `dropDuplicates` | dedup by subset | which row survives isn't guaranteed unless sorted |
| `withColumn` | add/replace column | overwrites silently if name exists; avoid loops |
| `withColumnRenamed` | rename one column | silently no-ops if name doesn't exist |
| `drop` | remove column(s) | silently no-ops if name doesn't exist |
| `alias` | rename col/DF | essential for self-joins |
| `sort` / `orderBy` | ordering | nulls first (asc) / last (desc) by default |
| `limit` | take N rows | non-deterministic unless sorted first |
| nested access | `struct.field`, `arr[i]`, `explode` | `explode` drops nulls/empties unless `explode_outer` |

---

## Suggested practice exercises (using the `df` from Section 0)

1. Select `name` and `email`, replacing null emails with `"no-email"` using `F.coalesce`.
2. Filter for employees in `Sales` or `Marketing` earning more than 50,000, sorted by salary descending.
3. Add a column `email_domain` by extracting everything after `@` (hint: `F.split` or `F.regexp_extract`).
4. Use `dropDuplicates` to get one employee per department with the highest salary (hint: sort first).
5. Explode the `skills` array and count how many employees know `"python"`.

Try writing these yourself before checking a solution — that's the fastest way this sticks.
