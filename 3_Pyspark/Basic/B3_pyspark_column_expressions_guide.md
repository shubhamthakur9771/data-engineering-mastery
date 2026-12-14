# PySpark Column Expressions — A Complete Beginner's Guide

This guide covers: `col`, `lit`, `alias`, `cast`, arithmetic expressions, comparison expressions,
boolean expressions, `when`/`otherwise`, nested conditions, `expr`, `coalesce`, null-safe logic,
and column-to-column comparisons.

Every example uses **one shared sample DataFrame** so you can copy this whole file into a `.py`
script or a Jupyter/Databricks notebook and run it top to bottom on your local machine.

---

## 0. Setup — Run This First

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, BooleanType
)

# Local SparkSession — uses all cores on your machine ("local[*]")
spark = (
    SparkSession.builder
    .appName("ColumnExpressionsGuide")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")  # small value, good for local/small data
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")  # hide noisy INFO/WARN logs

# Sample data — deliberately includes nulls, zeros, negatives, duplicates, string numbers
data = [
    ("E001", "Alice",   "Engineering", 85000.0, 29, "M", 4.5,  "2019-03-15"),
    ("E002", "Bob",     "Engineering", 72000.0, 35, "M", None, "2016-07-01"),
    ("E003", "Charlie", "Sales",       None,    41, "M", 3.2,  "2010-01-20"),
    ("E004", "Diana",   "Sales",       61000.0, None, "F", 4.8, "2021-11-11"),
    ("E005", "Eve",     None,          95000.0, 26, "F", 2.9,  "2022-05-05"),
    ("E006", "Frank",   "Marketing",   0.0,     23, "M", None, None),
    ("E007", "Grace",   "Marketing",   58000.0, 52, "F", 4.1,  "1998-09-09"),
    ("E008", None,      "Engineering", 99000.0, 31, None, 3.9, "2018-02-28"),
]

schema = StructType([
    StructField("emp_id",     StringType(),  True),
    StructField("name",       StringType(),  True),
    StructField("dept",       StringType(),  True),
    StructField("salary",     DoubleType(),  True),
    StructField("age",        IntegerType(), True),
    StructField("gender",     StringType(),  True),
    StructField("rating",     DoubleType(),  True),
    StructField("join_date",  StringType(),  True),
])

df = spark.createDataFrame(data, schema)
df.show(truncate=False)
df.printSchema()
```

```
+------+-------+-----------+-------+----+------+------+----------+
|emp_id|name   |dept       |salary |age |gender|rating|join_date |
+------+-------+-----------+-------+----+------+------+----------+
|E001  |Alice  |Engineering|85000.0|29  |M     |4.5   |2019-03-15|
|E002  |Bob    |Engineering|72000.0|35  |M     |NULL  |2016-07-01|
|E003  |Charlie|Sales      |NULL   |41  |M     |3.2   |2010-01-20|
|E004  |Diana  |Sales      |61000.0|NULL|F     |4.8   |2021-11-11|
|E005  |Eve    |NULL       |95000.0|26  |F     |2.9   |2022-05-05|
|E006  |Frank  |Marketing  |0.0    |23  |M     |NULL  |NULL      |
|E007  |Grace  |Marketing  |58000.0|52  |F     |4.1   |1998-09-09|
|E008  |NULL   |Engineering|99000.0|31  |NULL  |3.9   |2018-02-28|
+------+-------+-----------+-------+----+------+------+----------+
```

Keep this `df` in your session — every topic below reuses it.

---

## 1. `col()` — Referencing a Column

### What it is
`col("name")` creates a **Column object** — a reference/expression pointing to a column, *not*
the actual data. Spark builds a query plan from Column objects; nothing executes until an
action like `.show()` or `.collect()` runs.

### Why you need it
Plain strings work for simple selects (`df.select("name")`), but the moment you want to
transform, compare, or combine columns, you need `col()` (or `df["name"]` / `df.name`).

### Examples

```python
from pyspark.sql.functions import col

# 1. Basic reference
df.select(col("name")).show()

# 2. Equivalent ways to reference a column
df.select(df["name"]).show()
df.select(df.name).show()

# 3. col() lets you build expressions — plain strings CANNOT do this
df.select(col("salary") * 12).show()          # works
# df.select("salary" * 12)                     # ERROR: can't multiply a str

# 4. Referencing columns from two different DataFrames (avoids ambiguity in joins)
df2 = df.select("emp_id", "dept")
joined = df.alias("a").join(df2.alias("b"), "emp_id")
joined.select(col("a.dept"), col("b.dept")).show()

# 5. Using col() inside filter
df.filter(col("age") > 30).show()

# 6. Common beginner mistake — column doesn't exist yet
try:
    df.select(col("bonus")).show()
except Exception as e:
    print("Error:", str(e)[:120])   # AnalysisException: column not found
```

### Edge cases
- `col("nonexistent")` does NOT error immediately — it's lazy. The error (`AnalysisException`)
  only appears when Spark analyzes/executes the plan (e.g., at `.show()`).
- Column names with spaces or special characters need backticks in `expr()`/SQL strings, e.g.
  `col("`first name`")`, but `col("first name")` (no backticks) works fine outside SQL strings.
- `df["colname"]` and `col("colname")` behave identically for a single DataFrame, but `df["x"]`
  is tied to that specific DataFrame object — useful for disambiguating self-joins.

---

## 2. `lit()` — Literal (Constant) Values

### What it is
`lit(value)` wraps a plain Python value (number, string, boolean, `None`, etc.) into a Column,
so it can be used in expressions alongside real columns.

### Why you need it
If you try `df.withColumn("country", "India")`, Spark thinks `"India"` is a **column name**, not
a string value, and throws an error. `lit("India")` tells Spark "this is a constant value."

### Examples

```python
from pyspark.sql.functions import lit

# 1. Adding a constant column
df.withColumn("country", lit("India")).select("name", "country").show()

# 2. WRONG way (common beginner mistake) — Spark looks for a column literally named "India"
try:
    df.withColumn("country", "India").show()
except Exception as e:
    print("Error:", str(e)[:150])

# 3. Numeric literal in arithmetic
df.withColumn("salary_with_bonus", col("salary") + lit(5000)).show()

# 4. Boolean literal
df.withColumn("is_active", lit(True)).show()

# 5. Null literal — must specify type or Spark infers NullType, which can break unions/writes
df.withColumn("notes", lit(None).cast("string")).show()

# 6. lit() inside a comparison (both sides need to be Columns conceptually,
#    but Spark auto-wraps plain Python literals in comparisons — see Section 6)
df.filter(col("dept") == lit("Sales")).show()   # same as col("dept") == "Sales"

# 7. Using lit() with an array/list as a literal column value
from pyspark.sql.functions import array
df.withColumn("tags", array(lit("emp"), lit("verified"))).select("name", "tags").show()
```

### Edge cases
- `lit(None)` without `.cast()` creates a column of type `NullType`, which some operations
  (writing to Parquet, `unionByName`) reject. Always cast: `lit(None).cast("string")`.
- `lit(5)` is an `int` literal (IntegerType by default); if you need a `double`, use
  `lit(5.0)` or `.cast("double")`.
- You almost never need `lit()` in a `filter`/`when` condition like `col("x") == "Sales"` —
  Spark auto-converts the right-hand Python value. Use `lit()` explicitly when the literal is
  the *left* side, e.g. `lit(100) - col("age")`, or when passing it into a function that
  expects a Column, e.g. `array(lit(1), lit(2))`.

---

## 3. `alias()` — Renaming a Column/Expression

### What it is
`.alias("new_name")` renames the output of a column or expression. Without it, computed
columns get long, ugly auto-generated names.

### Examples

```python
# 1. Basic rename
df.select(col("name").alias("employee_name")).show()

# 2. Without alias — Spark generates an unreadable name
df.select(col("salary") * 12).show()
# Output column name: "(salary * 12)"

# 3. With alias — clean and readable
df.select((col("salary") * 12).alias("annual_salary")).show()

# 4. Aliasing multiple expressions at once
df.select(
    col("name").alias("employee"),
    (col("salary") * 12).alias("annual_salary"),
    (col("age") + 1).alias("age_next_year")
).show()

# 5. alias() vs withColumnRenamed() — alias works in select-expressions and is chainable;
#    withColumnRenamed renames an existing column on the DataFrame directly
df.withColumnRenamed("name", "employee_name").show()

# 6. Aliasing for use in joins to avoid ambiguous column errors
a = df.alias("a")
b = df.alias("b")
a.join(b, col("a.emp_id") == col("b.emp_id")).select(
    col("a.name").alias("name_a"), col("b.name").alias("name_b")
).show()

# 7. SQL "AS" equivalent inside expr()
df.selectExpr("salary * 12 AS annual_salary").show()
```

### Edge cases
- Forgetting `.alias()` on a computed column doesn't cause an error, just an ugly/unstable name
  — this breaks code that later references that column by name.
- Aliasing a whole **DataFrame** (`df.alias("a")`) is different from aliasing a **column**
  (`col("x").alias("y")`) — the DataFrame alias is for disambiguating joins/self-joins.
- Duplicate output column names (e.g., selecting `salary` twice without aliasing one) will not
  error at `.select()` time but can cause `AnalysisException: Reference is ambiguous` later.

---

## 4. `cast()` — Type Conversion

### What it is
`.cast(dataType)` converts a column's data type — e.g., string → integer, double → string,
string → date. Type mismatches (like comparing a string column to a number) are one of the
most common sources of `None`/wrong results in Spark, so casting deliberately matters.

### Examples

```python
from pyspark.sql.types import IntegerType, StringType, DoubleType, DateType

# 1. String to integer
df2 = spark.createDataFrame([("101",), ("202",), ("abc",)], ["code_str"])
df2.withColumn("code_int", col("code_str").cast(IntegerType())).show()

# 2. Double to string
df.withColumn("salary_str", col("salary").cast(StringType())).show()

# 3. Two syntaxes — cast(DataType()) vs cast("typename")
df.withColumn("age_double", col("age").cast(DoubleType())).show()
df.withColumn("age_double2", col("age").cast("double")).show()   # identical result

# 4. String to date
df.withColumn("join_date_parsed", col("join_date").cast(DateType())).show()

# 5. EDGE CASE: invalid cast does NOT throw an error — it silently returns NULL
df2.withColumn("code_int", col("code_str").cast("int")).show()
# "abc" -> NULL, no exception raised (this trips up many beginners!)

# 6. EDGE CASE: casting float to int truncates (does not round)
spark.createDataFrame([(4.9,), (4.1,), (-4.9,)], ["x"]) \
    .withColumn("x_int", col("x").cast("int")).show()
# 4.9 -> 4, 4.1 -> 4, -4.9 -> -4  (truncation toward zero, not floor/round)

# 7. EDGE CASE: casting a badly formatted date string also returns NULL, not an error
spark.createDataFrame([("2021-13-40",)], ["bad_date"]) \
    .withColumn("d", col("bad_date").cast("date")).show()   # -> NULL (month 13 invalid)

# 8. Casting boolean to int
spark.createDataFrame([(True,), (False,)], ["flag"]) \
    .withColumn("flag_int", col("flag").cast("int")).show()   # True->1, False->0

# 9. Checking how many casts silently failed (best practice)
result = df2.withColumn("code_int", col("code_str").cast("int"))
result.filter(col("code_int").isNull() & col("code_str").isNotNull()).show()
# shows rows where casting silently failed — use this pattern to validate data
```

### Edge cases (important!)
- **Invalid casts return `NULL`, they do not raise exceptions** (under default settings). This
  is the #1 gotcha — always check for unexpected nulls after casting untrusted string data.
- Since Spark 3.x, you can flip this behavior with
  `spark.conf.set("spark.sql.ansi.enabled", "true")`, which makes invalid casts throw runtime
  errors instead of silently nulling — useful for catching bad data early.
- Float→int casting **truncates** toward zero; it does not round.
- Casting `None`/`null` always produces `null` regardless of target type.
- Casting a string with leading/trailing whitespace (e.g., `" 123 "`) to int generally works
  (Spark trims), but non-numeric characters anywhere in the string cause a `NULL`.

---

## 5. Arithmetic Expressions

### What it is
Standard math operators (`+ - * / % **`) work directly on Column objects.

### Examples

```python
# 1. Addition / Subtraction
df.withColumn("salary_plus_1000", col("salary") + 1000).show()
df.withColumn("salary_minus_1000", col("salary") - 1000).show()

# 2. Multiplication
df.withColumn("annual_salary", col("salary") * 12).show()

# 3. Division
df.withColumn("half_salary", col("salary") / 2).show()

# 4. Modulo (remainder)
df.withColumn("age_mod_2", col("age") % 2).show()

# 5. Power
df.withColumn("age_squared", col("age") ** 2).show()
# equivalent function form:
from pyspark.sql.functions import pow as spow
df.withColumn("age_squared2", spow(col("age"), 2)).show()

# 6. Combining multiple columns
df.withColumn("score", (col("salary") / 1000) + (col("rating") * 10)).show()

# 7. EDGE CASE: arithmetic with NULL -> result is NULL (propagates, doesn't error)
# e.g. Charlie's salary is None -> salary + 1000 is NULL, not 1000 or an error
df.withColumn("salary_plus_1000", col("salary") + 1000) \
  .filter(col("emp_id") == "E003").show()

# 8. EDGE CASE: division by zero -> NULL in Spark (unlike Python's ZeroDivisionError)
spark.createDataFrame([(10, 0), (10, 2)], ["a", "b"]) \
    .withColumn("div", col("a") / col("b")).show()
# 10/0 -> NULL, no exception

# 9. EDGE CASE: integer division vs float division
spark.createDataFrame([(7, 2)], ["a", "b"]).select(
    (col("a") / col("b")).alias("true_div"),          # 3.5 (Spark / always gives double)
    F.floor(col("a") / col("b")).alias("floor_div")   # 3   (use floor() for integer division)
).show()

# 10. Useful helper functions for arithmetic
df.select(
    F.round(col("salary") / 1000, 2).alias("k_salary"),
    F.abs(col("age") - 30).alias("age_diff_from_30"),
    F.ceil(col("rating")).alias("rating_ceil"),
    F.floor(col("rating")).alias("rating_floor")
).show()
```

### Edge cases
- **Any arithmetic involving `NULL` produces `NULL`** — Spark never throws on null math.
- **Division by zero produces `NULL`**, not an exception (very different from Python).
- `/` always returns a floating-point result in Spark SQL, even for two integers — use
  `F.floor()` or `.cast("int")` if you want integer/truncated division.
- Overflow: adding/multiplying large integers can silently overflow depending on the column's
  type (e.g., `IntegerType` max ~2.1 billion) unless you cast to `LongType`/`DoubleType` first.

---

## 6. Comparison Expressions

### What it is
Operators `== != < <= > >=` compare column values and return a **Boolean column**
(`True`, `False`, or `None`).

### Examples

```python
# 1. Equality — NOTE: use == (double equals), Python's is/eq doesn't apply here
df.filter(col("dept") == "Sales").show()

# 2. Inequality
df.filter(col("dept") != "Sales").show()

# 3. Greater than / less than
df.filter(col("age") > 30).show()
df.filter(col("salary") <= 70000).show()

# 4. Chaining comparisons in filter with multiple conditions (see Section 7 for boolean logic)
df.filter((col("age") > 25) & (col("age") < 40)).show()

# 5. isin() — checking membership in a list
df.filter(col("dept").isin("Sales", "Marketing")).show()

# 6. between() — inclusive range check
df.filter(col("age").between(25, 35)).show()

# 7. String comparisons (lexicographic, case-sensitive)
df.filter(col("name") > "Charlie").show()   # names alphabetically after "Charlie"

# 8. EDGE CASE: comparing with NULL never returns True or False — it returns NULL/Unknown
df.filter(col("salary") == None).show()          # returns EMPTY result — WRONG approach!
df.filter(col("salary").isNull()).show()          # CORRECT way to check for null

# 9. EDGE CASE: `!=` also fails silently against NULL, same reason
df.filter(col("salary") != 61000).show()   # rows with NULL salary are silently excluded

# 10. EDGE CASE: type mismatch in comparison — comparing string col to int
df3 = spark.createDataFrame([("100",), ("200",)], ["code_str"])
df3.filter(col("code_str") == 100).show()
# Spark implicitly casts and this MAY work, but it's safer to cast explicitly:
df3.filter(col("code_str").cast("int") == 100).show()

# 11. Using comparison operators as function equivalents
df.filter(col("age").gt(30)).show()     # same as col("age") > 30
df.filter(col("age").lt(30)).show()     # same as col("age") < 30
df.filter(col("age").geq(30)).show()    # >=
df.filter(col("age").leq(30)).show()    # <=
```

### Edge cases
- **`col("x") == None` does NOT work** — always use `.isNull()` / `.isNotNull()`. This is the
  single most common bug for people moving from pandas/SQL to Spark.
- Any comparison where one side is `NULL` evaluates to `NULL` (three-valued logic: True /
  False / Unknown). A `filter()` keeps only rows where the condition is exactly `True` —
  `NULL` rows are dropped, which silently removes data if you're not careful.
- Comparing incompatible types (e.g., string vs. struct) throws an `AnalysisException` at
  plan time; comparing "compatible-looking" types (string vs int) usually auto-casts but can
  hide data-quality problems — prefer explicit `.cast()`.

---

## 7. Boolean Expressions (AND / OR / NOT)

### What it is
Combine multiple Boolean columns using `&` (AND), `|` (OR), `~` (NOT).
**Important:** use `& | ~`, NOT Python's `and or not` — those don't work on Spark Columns.

### Examples

```python
# 1. AND
df.filter((col("dept") == "Engineering") & (col("salary") > 80000)).show()

# 2. OR
df.filter((col("dept") == "Sales") | (col("dept") == "Marketing")).show()

# 3. NOT
df.filter(~(col("dept") == "Sales")).show()
df.filter(col("dept") != "Sales").show()   # equivalent alternative

# 4. Combining AND/OR — ALWAYS use parentheses around each condition
df.filter(
    ((col("dept") == "Engineering") & (col("salary") > 80000)) |
    (col("age") < 25)
).show()

# 5. EDGE CASE: forgetting parentheses causes an operator-precedence error
try:
    df.filter(col("dept") == "Sales" & col("salary") > 50000).show()
except Exception as e:
    print("Error:", str(e)[:150])
    # '&' binds tighter than '==' in Python, producing a nonsensical expression

# 6. EDGE CASE: using Python's `and`/`or` fails outright
try:
    df.filter((col("age") > 25) and (col("salary") > 50000)).show()
except Exception as e:
    print("Error:", str(e)[:150])
    # Python tries to convert the Column to a bool -> "ambiguous" error

# 7. Combining boolean logic with null checks
df.filter(col("salary").isNotNull() & (col("salary") > 60000)).show()

# 8. Boolean columns used directly as values (not just in filter)
df.withColumn("is_senior", col("age") > 40).show()
df.withColumn("is_top_rated", (col("rating") > 4.0) & col("rating").isNotNull()).show()

# 9. EDGE CASE: NULL propagation through AND/OR (three-valued logic)
# True  & NULL -> NULL   |   False & NULL -> False
# True  | NULL -> True   |   False | NULL -> NULL
spark.createDataFrame([(True, None), (False, None)], ["a", "b"]) \
    .select(
        col("a"), col("b"),
        (col("a") & col("b")).alias("a_and_b"),
        (col("a") | col("b")).alias("a_or_b")
    ).show()
```

### Edge cases
- `and`, `or`, `not` are Python keywords and **cannot be overloaded** for Column objects —
  Spark raises an error if you try. Always use `& | ~`.
- Operator precedence: `&` and `|` bind **tighter** than comparisons in Python, so
  `col("x") == 1 & col("y") == 2` is parsed wrong. **Always wrap each condition in
  parentheses.**
- Three-valued logic: `False & NULL = False`, but `True & NULL = NULL` — and similarly
  `True | NULL = True`, but `False | NULL = NULL`. This matters when nulls are mixed into
  boolean logic used in filters.

---

## 8. `when()` / `otherwise()` — Conditional Logic

### What it is
The Spark equivalent of SQL's `CASE WHEN ... THEN ... ELSE ... END`, or Python's if/elif/else,
but built with Column expressions.

### Examples

```python
from pyspark.sql.functions import when

# 1. Simple when/otherwise
df.withColumn(
    "salary_band",
    when(col("salary") > 80000, "High")
    .otherwise("Low")
).show()

# 2. Multiple conditions (chained when — like elif)
df.withColumn(
    "salary_band",
    when(col("salary") > 80000, "High")
    .when(col("salary") > 60000, "Medium")
    .when(col("salary") > 0, "Low")
    .otherwise("Unknown")
).show()

# 3. EDGE CASE: omitting .otherwise() -> unmatched rows become NULL, not an error
df.withColumn(
    "salary_band",
    when(col("salary") > 80000, "High")
).show()
# rows that don't satisfy any `when` get NULL

# 4. when() with multiple AND/OR conditions
df.withColumn(
    "category",
    when((col("dept") == "Engineering") & (col("salary") > 80000), "Senior Eng")
    .when((col("dept") == "Sales") | (col("dept") == "Marketing"), "Business")
    .otherwise("Other")
).show()

# 5. when() combined with null checks — very common real-world pattern
df.withColumn(
    "rating_status",
    when(col("rating").isNull(), "Not Rated")
    .when(col("rating") >= 4.0, "Excellent")
    .otherwise("Needs Improvement")
).show()

# 6. Using when() to safely handle a column that might be NULL before doing math
df.withColumn(
    "safe_salary",
    when(col("salary").isNull(), 0.0).otherwise(col("salary"))
).show()

# 7. when() as a value inside another expression (not just withColumn)
df.select(
    "name",
    (when(col("gender") == "M", "Mr.").when(col("gender") == "F", "Ms.")
     .otherwise("")).alias("title")
).show()

# 8. EDGE CASE: order matters! First matching condition wins (like elif, not independent ifs)
df.withColumn(
    "band_wrong_order",
    when(col("salary") > 0, "Low")        # this catches EVERYTHING > 0 first!
    .when(col("salary") > 80000, "High")  # never reached for high salaries
    .otherwise("Unknown")
).select("salary", "band_wrong_order").show()
# Demonstrates why condition order (most specific first) matters
```

### Edge cases
- Missing `.otherwise()` results in `NULL` for unmatched rows (not an error) — decide
  deliberately whether that's what you want.
- `when` conditions are evaluated **top to bottom**, and the **first match wins** — order
  conditions from most specific to least specific (mirrors Python's if/elif/else).
- `when()` can only be chained onto another `when()` or preceded directly by nothing — you
  cannot do `col("x").when(...)`; it must start as `F.when(...)`.

---

## 9. Nested Conditions

### What it is
Putting a `when()` expression inside another `when()`'s branch, or nesting boolean logic
inside conditions — for multi-level decision trees.

### Examples

```python
# 1. Nested when() inside a when() branch
df.withColumn(
    "classification",
    when(
        col("dept") == "Engineering",
        when(col("salary") > 80000, "Senior Engineer").otherwise("Junior Engineer")
    ).when(
        col("dept") == "Sales",
        when(col("salary") > 60000, "Senior Sales").otherwise("Junior Sales")
    ).otherwise("Other Department")
).select("name", "dept", "salary", "classification").show(truncate=False)

# 2. Nested conditions with multiple factors (salary AND rating AND age)
df.withColumn(
    "tier",
    when(col("salary").isNull() | col("rating").isNull(), "Incomplete Data")
    .when(
        (col("salary") > 80000),
        when(col("rating") >= 4.0, "Tier 1 - Top Performer")
        .otherwise("Tier 2 - High Pay, Needs Improvement")
    )
    .when(
        (col("salary") <= 80000),
        when(col("rating") >= 4.0, "Tier 3 - Underpaid Star")
        .otherwise("Tier 4 - Standard")
    )
    .otherwise("Unclassified")
).select("name", "salary", "rating", "tier").show(truncate=False)

# 3. Nested conditions using boolean logic instead of nested when() (often more readable)
df.withColumn(
    "flag",
    when((col("dept") == "Engineering") & (col("salary") > 80000) & (col("rating") > 4.0),
         "Star Engineer")
    .when((col("dept") == "Engineering") & (col("salary") > 80000),
         "Senior Engineer")
    .when(col("dept") == "Engineering",
         "Engineer")
    .otherwise("Non-Engineer")
).select("name", "dept", "salary", "rating", "flag").show(truncate=False)

# 4. EDGE CASE: deeply nested when() can silently produce NULL if an inner otherwise() is missing
df.withColumn(
    "risky",
    when(
        col("dept") == "Sales",
        when(col("salary") > 100000, "Very High")   # <-- no .otherwise() on inner when!
    ).otherwise("Not Sales")
).select("name", "dept", "salary", "risky").show()
# Sales employees with salary <= 100000 (or NULL) get NULL, not a friendly default —
# always add .otherwise() to EVERY level of nesting you build.
```

### Edge cases
- Every level of nested `when()` needs its **own** `.otherwise()`, or that branch silently
  falls through to `NULL` even if the *outer* `otherwise()` exists.
- Deep nesting hurts readability fast — beyond 2 levels, prefer flattening into combined
  boolean conditions (see Example 3 above) or use `expr()` with SQL `CASE WHEN` (Section 10).
- Nested `when()` still follows first-match-wins at each level independently.

---

## 10. `expr()` — SQL Expressions as Strings

### What it is
`expr("sql string")` lets you write a raw SQL expression and use it as a Column — useful for
complex `CASE WHEN`, functions not yet wrapped in PySpark, or just readability preference.

### Examples

```python
from pyspark.sql.functions import expr

# 1. Basic arithmetic via expr()
df.withColumn("annual_salary", expr("salary * 12")).show()

# 2. Equivalent of when/otherwise using SQL CASE WHEN
df.withColumn(
    "salary_band",
    expr("CASE WHEN salary > 80000 THEN 'High' " +
         "WHEN salary > 60000 THEN 'Medium' " +
         "ELSE 'Low' END")
).show()

# 3. String functions via expr()
df.withColumn("name_upper", expr("upper(name)")).show()
df.withColumn("name_len", expr("length(name)")).show()

# 4. expr() referencing multiple columns
df.withColumn("salary_per_age", expr("salary / age")).show()

# 5. selectExpr() — shortcut for select(expr(...)) on multiple columns at once
df.selectExpr(
    "name",
    "salary * 12 AS annual_salary",
    "CASE WHEN age > 30 THEN 'Senior' ELSE 'Junior' END AS seniority"
).show()

# 6. Column names with spaces/special chars need backticks INSIDE expr()
df_special = df.withColumnRenamed("salary", "base salary")
df_special.select(expr("`base salary` * 2 AS double_salary")).show()

# 7. EDGE CASE: expr() is NOT validated until execution — typos fail late, not at write time
bad = df.withColumn("x", expr("salry * 2"))   # typo: "salry"
try:
    bad.show()
except Exception as e:
    print("Error:", str(e)[:150])   # AnalysisException, only triggered on action

# 8. Mixing expr() with normal column API (fully interoperable)
df.withColumn("bonus", expr("salary * 0.1") + lit(500)).show()

# 9. col("x") vs expr("x") — functionally identical for a plain column name
df.select(col("name")).show()
df.select(expr("name")).show()   # same result
```

### Edge cases
- `expr()` strings are parsed as **SQL**, so use SQL syntax (`AND`/`OR`/`NOT`, not `& | ~`;
  `'string'` not `"string"` for literals in some contexts — though double quotes usually work
  too).
- Errors inside `expr()` strings (typos, unknown functions) only surface when the query is
  *analyzed/executed* — not when you write the line of Python code. This makes debugging
  slightly harder than with the type-checked Column API.
- Overusing `expr()` sacrifices Python-side autocomplete/type-checking — best for genuinely
  complex `CASE WHEN` logic or SQL functions without a direct PySpark wrapper.

---

## 11. `coalesce()` — First Non-Null Value

### What it is
`coalesce(col1, col2, ..., colN)` returns the **first non-null value** across the given
columns/literals, evaluated left to right. Classic use: fallback/default values.

### Examples

```python
from pyspark.sql.functions import coalesce

# 1. Basic fallback to a literal default
df.withColumn("salary_filled", coalesce(col("salary"), lit(0.0))).show()

# 2. Fallback across multiple columns (first non-null wins)
df.withColumn(
    "contact_dept",
    coalesce(col("dept"), lit("Unassigned"))
).select("name", "dept", "contact_dept").show()

# 3. Coalescing three or more columns — e.g., preferred_name, nickname, name
df2 = df.withColumn("nickname", lit(None).cast("string"))
df2.withColumn(
    "display_name",
    coalesce(col("nickname"), col("name"), lit("Unknown Employee"))
).select("name", "nickname", "display_name").show()

# 4. EDGE CASE: if ALL inputs are null, result is null (coalesce doesn't force a value)
spark.createDataFrame([(None, None)], ["a", "b"]) \
    .withColumn("result", coalesce(col("a"), col("b"))).show()
# result -> NULL

# 5. coalesce() with mismatched types — Spark tries to unify types, can cast unexpectedly
spark.createDataFrame([(None, "5")], ["a", "b"]) \
    .withColumn("result", coalesce(col("a").cast("int"), col("b").cast("int"))).show()

# 6. Using coalesce() before arithmetic to avoid NULL propagation (very common pattern)
df.withColumn(
    "total_comp",
    coalesce(col("salary"), lit(0.0)) + coalesce(col("rating"), lit(0.0)) * 1000
).select("name", "salary", "rating", "total_comp").show()

# 7. coalesce() vs when(col.isNull(), ...).otherwise(...) — coalesce is shorter for simple
#    "use this, else that" logic; when/otherwise is better for multi-branch logic
df.withColumn("a", coalesce(col("salary"), lit(0))).show()
df.withColumn("b", when(col("salary").isNull(), 0).otherwise(col("salary"))).show()
# 'a' and 'b' produce identical results here
```

### Edge cases
- `coalesce()` returns `NULL` if **every** argument is `NULL` — it's not a guarantee against
  nulls, just a "try these in order" mechanism.
- Mixing incompatible types across arguments can trigger implicit casting to a common type
  (e.g., int + string -> string) which may not be what you expect — cast explicitly beforehand.
- `coalesce()` short-circuits conceptually (returns first non-null) but all arguments are still
  part of the expression tree — this is rarely a performance concern for simple column values.

---

## 12. Null-Safe Logic

### What it is
Regular `==` returns `NULL` (not `True`/`False`) when either side is `NULL`, which silently
drops rows in filters and misbehaves in joins. Spark provides null-safe tools:
`isNull()`, `isNotNull()`, `eqNullSafe()` (the `<=>` operator in SQL), and `fillna`/`na.fill`.

### Examples

```python
# 1. isNull() / isNotNull() — the correct way to check for null
df.filter(col("salary").isNull()).show()
df.filter(col("salary").isNotNull()).show()

# 2. eqNullSafe() — null-safe equality ("<=>" in SQL): treats NULL == NULL as True
df.withColumn(
    "salary_is_zero_or_null",
    col("salary").eqNullSafe(0.0)
).select("name", "salary", "salary_is_zero_or_null").show()

# 3. Comparing regular == vs eqNullSafe with two nullable columns
cmp_df = spark.createDataFrame(
    [(1, None), (None, None), (5, 5), (5, 6)], ["a", "b"]
)
cmp_df.select(
    col("a"), col("b"),
    (col("a") == col("b")).alias("regular_eq"),          # NULL when either side is NULL
    col("a").eqNullSafe(col("b")).alias("null_safe_eq")  # True/False always, treats NULL=NULL as True
).show()

# 4. EDGE CASE: this is CRUCIAL for joins — regular == silently drops rows where join
# keys are null on both sides; eqNullSafe keeps them matched
left = spark.createDataFrame([(1, "x"), (None, "y")], ["id", "val_l"])
right = spark.createDataFrame([(1, "a"), (None, "b")], ["id", "val_r"])

left.join(right, col("id") == col("id")).show()          # rarely what you want; ambiguous + drops nulls
left.join(right, left.id.eqNullSafe(right.id)).show()    # matches NULL to NULL correctly

# 5. Filling nulls with na.fill() / fillna() — column-safe defaults
df.na.fill({"salary": 0.0, "rating": 0.0, "dept": "Unknown"}).show()
# equivalent:
df.fillna({"salary": 0.0, "rating": 0.0, "dept": "Unknown"}).show()

# 6. Dropping rows with nulls in specific columns
df.na.drop(subset=["salary"]).show()      # drops rows where salary is null
df.na.drop(how="any").show()              # drops rows with ANY null
df.na.drop(how="all").show()              # drops rows where ALL columns are null

# 7. Null-safe logic inside when()
df.withColumn(
    "salary_check",
    when(col("salary").eqNullSafe(0.0), "Zero Salary")
    .when(col("salary").isNull(), "Missing Salary")
    .otherwise("Has Salary")
).select("name", "salary", "salary_check").show()

# 8. isNaN() vs isNull() — NaN (Not a Number) is DIFFERENT from NULL in floating point columns
import math
nan_df = spark.createDataFrame([(1.0,), (float('nan'),), (None,)], ["x"])
nan_df.select(
    col("x"),
    col("x").isNull().alias("is_null"),
    F.isnan(col("x")).alias("is_nan")
).show()
# NaN -> is_null=False, is_nan=True  |  None -> is_null=True, is_nan=NULL (careful!)
```

### Edge cases
- `col("x") == None` in Python does not even build a valid null check the way you'd expect —
  Python evaluates `== None` specially in some contexts; **always** use `.isNull()`.
- `eqNullSafe` (`<=>`) is essential for **join keys that can be null** — a normal `==` join
  silently excludes rows where both keys are null, which is rarely the intended behavior.
- `isnan()` only applies to floating-point columns and is conceptually different from
  `isNull()` — a `NaN` is a defined-but-invalid number; `NULL` is the *absence* of a value.
  Don't assume `isNull()` catches `NaN`s or vice versa.
- `na.fill()` only fills columns whose type matches the fill value's type unless you pass a
  dict mapping column name -> value explicitly (safest approach, shown above).

---

## 13. Column-to-Column Comparisons

### What it is
Comparing two columns of the *same row* against each other (not a column against a constant).
Very common in data-quality checks, deduplication, and business-rule validation.

### Examples

```python
# 1. Basic column-to-column comparison
salary_hist = df.withColumn("prev_salary", col("salary") - 5000)
salary_hist.withColumn("got_raise", col("salary") > col("prev_salary")).show()

# 2. Comparing two date-like columns (as strings first, then properly as dates)
dated = spark.createDataFrame(
    [("2020-01-01", "2021-01-01"), ("2022-05-05", "2021-01-01")],
    ["start_date", "end_date"]
)
dated.withColumn(
    "starts_before_ends",
    col("start_date").cast("date") < col("end_date").cast("date")
).show()

# 3. Difference between two numeric columns
df.withColumn("rating_vs_avg", col("rating") - lit(4.0)).show()

# 4. Comparing a column to a computed aggregate (e.g., overall average) using crossJoin/window
from pyspark.sql.window import Window
avg_salary = df.agg(F.avg("salary")).collect()[0][0]
df.withColumn("above_avg_salary", col("salary") > lit(avg_salary)).show()

# Better (dynamic) approach using a Window function — no manual collect() needed:
w = Window.partitionBy()
df.withColumn("avg_salary_all", F.avg("salary").over(w)) \
  .withColumn("above_avg_salary", col("salary") > col("avg_salary_all")) \
  .select("name", "salary", "avg_salary_all", "above_avg_salary").show()

# 5. EDGE CASE: comparing columns where one might be NULL -> comparison result is NULL,
# not False — filters silently drop these rows (see Section 12 for the fix)
salary_hist2 = df.withColumn("prev_salary", lit(None).cast("double"))
salary_hist2.filter(col("salary") > col("prev_salary")).show()   # EMPTY! all NULL comparisons

# 6. Column-to-column string comparison
df.withColumn(
    "name_matches_dept_initial",
    F.substring(col("name"), 1, 1) == F.substring(col("dept"), 1, 1)
).select("name", "dept", "name_matches_dept_initial").show()

# 7. Using greatest()/least() across columns (column-to-column, but returns a value not bool)
df3 = df.withColumn("target_salary", lit(70000.0))
df3.withColumn(
    "higher_of_two",
    F.greatest(col("salary"), col("target_salary"))
).withColumn(
    "lower_of_two",
    F.least(col("salary"), col("target_salary"))
).select("name", "salary", "target_salary", "higher_of_two", "lower_of_two").show()

# 8. EDGE CASE: greatest()/least() ignore NULLs unless ALL inputs are NULL
spark.createDataFrame([(None, 5), (None, None)], ["a", "b"]) \
    .select(F.greatest(col("a"), col("b")).alias("g")).show()
# row1 -> 5 (NULL ignored), row2 -> NULL (all inputs null)
```

### Edge cases
- If either column being compared is `NULL`, the comparison result is `NULL` — it silently
  disappears from `filter()` results rather than counting as `False`. Use `coalesce()` or
  explicit null checks when column-to-column comparisons matter for data quality.
- `greatest()`/`least()` behave differently from `>`/`<` regarding nulls: they **ignore** nulls
  among their inputs (returning the best non-null value) rather than propagating `NULL`,
  *unless every* input is null.
- Comparing columns of different types (e.g., string date vs actual `DateType`) can silently
  produce wrong results due to implicit casting/lexicographic string comparison instead of
  chronological comparison — always cast both sides to the same type first.

---

## Quick Reference Cheat Sheet

| Concept | Import | One-liner |
|---|---|---|
| `col` | `from pyspark.sql.functions import col` | Reference a column: `col("age")` |
| `lit` | `from pyspark.sql.functions import lit` | Wrap a constant: `lit(100)` |
| `alias` | (Column method) | Rename output: `col("age").alias("years")` |
| `cast` | (Column method) | Change type: `col("age").cast("string")` |
| Arithmetic | `+ - * / % **` | `col("a") + col("b")` |
| Comparison | `== != > < >= <=` | `col("a") > 10` |
| Boolean | `& \| ~` | `(col("a") > 1) & (col("b") < 5)` |
| `when/otherwise` | `from pyspark.sql.functions import when` | `when(cond, val).otherwise(default)` |
| `expr` | `from pyspark.sql.functions import expr` | `expr("salary * 12")` |
| `coalesce` | `from pyspark.sql.functions import coalesce` | `coalesce(col("a"), lit(0))` |
| Null-safe | `.isNull() .isNotNull() .eqNullSafe()` | `col("a").eqNullSafe(col("b"))` |

## General Rules to Remember (applies across ALL topics above)

1. **Never use `col("x") == None`** — always `.isNull()` / `.isNotNull()`.
2. **Never use Python's `and/or/not`** on Columns — always `& | ~`, with parentheses around
   each condition.
3. **Arithmetic and comparisons involving `NULL` produce `NULL`**, not an error and not `False`.
4. **Invalid `.cast()` returns `NULL` silently** (unless ANSI mode is enabled) — validate after
   casting untrusted data.
5. **`when()` is first-match-wins**, evaluated top-to-bottom — order conditions carefully, and
   add `.otherwise()` at every nested level you introduce.
6. Always **run `.show()` or `.collect()`** to actually trigger these lazy transformations —
   nothing executes (and analysis errors don't surface) until an action is called.

---

## Running This Guide Locally

```bash
pip install pyspark   # requires Java 8/11/17 installed and JAVA_HOME set
python your_script.py
```

If you're on a very recent JDK (21+) with an older PySpark version, you may see warnings about
unsupported Java versions — installing JDK 17 alongside your default Java and pointing
`JAVA_HOME` at it resolves most local compatibility issues.
