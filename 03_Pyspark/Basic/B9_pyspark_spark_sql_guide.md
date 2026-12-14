# PySpark: Spark SQL — A Complete Beginner's Guide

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
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("spark-sql-guide")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
```

Sample data we'll use throughout:

```python
employees = spark.createDataFrame(
    [(1, "Alice", "Engineering", 85000, 2021),
     (2, "Bob", "Sales", 62000, 2020),
     (3, "Carol", "Engineering", 95000, 2019),
     (4, "Dave", "Sales", 58000, 2022),
     (5, "Eve", "Marketing", 71000, 2023),
     (6, "Frank", "Engineering", 105000, 2018),
     (7, "Grace", None, 60000, 2021)],
    ["emp_id", "name", "dept", "salary", "hire_year"]
)

departments = spark.createDataFrame(
    [("Engineering", "Building A"), ("Sales", "Building B"),
     ("Marketing", "Building C"), ("HR", "Building D")],
    ["dept", "location"]
)

employees.show()
departments.show()
```

---

## 1. `createOrReplaceTempView` / Temporary Views

Registers a DataFrame under a name so you can query it with `spark.sql(...)`. The view
is **session-scoped**: visible only within the `SparkSession` that created it, and gone
once that session ends.

### Example 1.1 — basic registration and query

```python
employees.createOrReplaceTempView("employees_view")

spark.sql("SELECT * FROM employees_view WHERE salary > 70000").show()
```

### Example 1.2 — "OrReplace" means re-running it safely overwrites, no error

```python
employees.filter("salary > 60000").createOrReplaceTempView("employees_view")
# same name, no exception, just replaces the old view definition
spark.sql("SELECT count(*) FROM employees_view").show()
```

### Example 1.3 — plain `createTempView` (no replace) errors if the name exists

```python
employees.createTempView("strict_view")
try:
    employees.createTempView("strict_view")   # second call -> error
except Exception as e:
    print("Raised as expected:", type(e).__name__)
    # AnalysisException: Temporary view 'strict_view' already exists
```

### Example 1.4 — views are session-scoped (not visible from a different session)

```python
new_session = spark.newSession()
try:
    new_session.sql("SELECT * FROM employees_view").show()
except Exception as e:
    print("Raised as expected — view not visible in a new session:", type(e).__name__)
```

### Edge case: a temp view is just a saved query plan, not materialized data

```python
# Registering a view does NOT copy or cache the data. It re-runs the underlying
# DataFrame's plan every time you query it. If the source data changes and you
# re-read it, querying the view reflects the new data (unless cached explicitly).
```

---

## 2. Global Temporary Views

Like temp views, but visible **across all sessions** within the same Spark application
(useful when you create multiple `SparkSession`s, e.g. via `newSession()`). Stored under
a special reserved database called `global_temp`.

### Example 2.1 — basic registration and cross-session access

```python
employees.createOrReplaceGlobalTempView("employees_global")

# must be queried through the "global_temp" database prefix
spark.sql("SELECT * FROM global_temp.employees_global").show()

# now visible from a DIFFERENT session too:
another_session = spark.newSession()
another_session.sql("SELECT count(*) FROM global_temp.employees_global").show()
```

### Example 2.2 — `createGlobalTempView` (no replace) also errors on duplicate names

```python
try:
    employees.createGlobalTempView("employees_global")
except Exception as e:
    print("Raised as expected:", type(e).__name__)
```

### Edge case: global temp views still die when the whole Spark application stops

They outlive individual sessions but NOT the underlying `SparkContext`/application —
restart your `pyspark` process and it's gone, same as regular temp views. Neither type
is a persistent database object; for that you'd need a proper managed/external table
(`saveAsTable`), which is outside the scope of temp views.

---

## 3. `spark.sql` — Running SQL Directly

The main entry point for issuing SQL strings. Returns a normal DataFrame, so you can mix
SQL and DataFrame API freely.

### Example 3.1 — basic usage, result is a regular DataFrame

```python
result = spark.sql("SELECT name, salary FROM employees_view ORDER BY salary DESC")
type(result)        # pyspark.sql.dataframe.DataFrame
result.show()
result.filter(result.salary > 60000).show()   # chain DataFrame ops right after SQL
```

### Example 3.2 — multi-line SQL strings (Python triple-quotes are your friend)

```python
spark.sql("""
    SELECT dept, COUNT(*) AS headcount, AVG(salary) AS avg_salary
    FROM employees_view
    GROUP BY dept
    ORDER BY avg_salary DESC
""").show()
```

### Example 3.3 — parameterized SQL (Spark 3.4+ supports named/positional params safely)

```python
spark.sql(
    "SELECT * FROM employees_view WHERE salary > :min_salary",
    min_salary=70000
).show()
# safer than raw Python f-strings for building SQL, avoids injection-style bugs
```

### Edge case: f-string SQL injection risk

```python
# AVOID this pattern with untrusted input:
dept_input = "Engineering"
unsafe = f"SELECT * FROM employees_view WHERE dept = '{dept_input}'"   # risky if
                                                                          # dept_input
                                                                          # comes from a user
# Prefer parameterized SQL (Example 3.3) or DataFrame API filters when values are
# externally supplied.
```

---

## 4. `SELECT`

### Example 4.1 — selecting specific columns

```python
spark.sql("SELECT name, dept, salary FROM employees_view").show()
```

### Example 4.2 — `SELECT *`

```python
spark.sql("SELECT * FROM employees_view").show()
```

### Example 4.3 — computed columns / expressions / aliases

```python
spark.sql("""
    SELECT name, salary, salary * 1.1 AS salary_with_raise
    FROM employees_view
""").show()
```

### Example 4.4 — `DISTINCT`

```python
spark.sql("SELECT DISTINCT dept FROM employees_view").show()
```

### Edge case: column name collisions after joins need aliasing (same as DataFrame API)

```python
spark.sql("""
    SELECT e.name, e.dept, d.location
    FROM employees_view e
    JOIN departments_view d ON e.dept = d.dept
""").show()
# departments_view registered below in Section 8; both tables have a "dept" column,
# so SELECT * would be ambiguous without qualifying with e./d.
```

---

## 5. `WHERE`

### Example 5.1 — basic filtering

```python
spark.sql("SELECT * FROM employees_view WHERE dept = 'Engineering'").show()
```

### Example 5.2 — multiple conditions with `AND` / `OR`

```python
spark.sql("""
    SELECT * FROM employees_view
    WHERE dept = 'Engineering' AND salary > 90000
""").show()

spark.sql("""
    SELECT * FROM employees_view
    WHERE dept = 'Sales' OR dept = 'Marketing'
""").show()
```

### Example 5.3 — `IN`, `BETWEEN`, `LIKE`

```python
spark.sql("SELECT * FROM employees_view WHERE dept IN ('Sales', 'Marketing')").show()
spark.sql("SELECT * FROM employees_view WHERE salary BETWEEN 60000 AND 90000").show()
spark.sql("SELECT * FROM employees_view WHERE name LIKE 'A%'").show()
```

### Example 5.4 — `IS NULL` / `IS NOT NULL` (never use `= NULL`)

```python
spark.sql("SELECT * FROM employees_view WHERE dept IS NULL").show()   # Grace
spark.sql("SELECT * FROM employees_view WHERE dept IS NOT NULL").show()
```

### Edge case: `WHERE` runs before `GROUP BY` — can't reference aggregate results here

```python
try:
    spark.sql("""
        SELECT dept, COUNT(*) AS c FROM employees_view
        WHERE c > 2
        GROUP BY dept
    """).show()
except Exception as e:
    print("Raised as expected — 'c' doesn't exist yet at WHERE time:", type(e).__name__)
# Use HAVING for post-aggregation filtering (Section 7)
```

---

## 6. `GROUP BY`

### Example 6.1 — basic aggregation

```python
spark.sql("""
    SELECT dept, COUNT(*) AS headcount
    FROM employees_view
    GROUP BY dept
""").show()
```

### Example 6.2 — multiple aggregate functions at once

```python
spark.sql("""
    SELECT dept,
           COUNT(*) AS headcount,
           SUM(salary) AS total_salary,
           AVG(salary) AS avg_salary,
           MIN(salary) AS min_salary,
           MAX(salary) AS max_salary
    FROM employees_view
    GROUP BY dept
""").show()
```

### Example 6.3 — grouping by multiple columns

```python
spark.sql("""
    SELECT dept, hire_year, COUNT(*) AS c
    FROM employees_view
    GROUP BY dept, hire_year
    ORDER BY dept, hire_year
""").show()
```

### Edge case: every non-aggregated selected column MUST appear in `GROUP BY`

```python
try:
    spark.sql("""
        SELECT dept, name, COUNT(*) FROM employees_view GROUP BY dept
    """).show()
except Exception as e:
    print("Raised as expected — 'name' is neither grouped nor aggregated:", type(e).__name__)
```

### Edge case: `NULL` forms its own group

```python
spark.sql("SELECT dept, COUNT(*) FROM employees_view GROUP BY dept").show()
# Grace's null dept appears as its OWN group row, labeled "null", not dropped
```

---

## 7. `HAVING`

Filters groups **after** aggregation — the SQL counterpart to filtering an aggregated
DataFrame. `WHERE` can't reference aggregate results; `HAVING` can.

### Example 7.1 — basic having

```python
spark.sql("""
    SELECT dept, COUNT(*) AS headcount
    FROM employees_view
    GROUP BY dept
    HAVING COUNT(*) > 1
""").show()
```

### Example 7.2 — having with an alias (works in Spark SQL, unlike some strict SQL dialects)

```python
spark.sql("""
    SELECT dept, AVG(salary) AS avg_salary
    FROM employees_view
    GROUP BY dept
    HAVING avg_salary > 70000
""").show()
```

### Example 7.3 — combining `WHERE` (pre-aggregation) and `HAVING` (post-aggregation)

```python
spark.sql("""
    SELECT dept, COUNT(*) AS headcount
    FROM employees_view
    WHERE hire_year >= 2020
    GROUP BY dept
    HAVING COUNT(*) >= 1
""").show()
```

### Edge case: `HAVING` without `GROUP BY` treats the whole table as one group

```python
spark.sql("SELECT COUNT(*) AS c FROM employees_view HAVING COUNT(*) > 5").show()
# valid — implicit single group over the entire result set
```

---

## 8. `ORDER BY`

### Example 8.1 — ascending (default) and descending

```python
spark.sql("SELECT name, salary FROM employees_view ORDER BY salary").show()       # ASC default
spark.sql("SELECT name, salary FROM employees_view ORDER BY salary DESC").show()
```

### Example 8.2 — multiple sort keys

```python
spark.sql("""
    SELECT dept, name, salary FROM employees_view
    ORDER BY dept ASC, salary DESC
""").show()
```

### Example 8.3 — controlling null ordering explicitly

```python
spark.sql("SELECT dept, salary FROM employees_view ORDER BY dept NULLS FIRST").show()
spark.sql("SELECT dept, salary FROM employees_view ORDER BY dept NULLS LAST").show()
```

### Edge case: `ORDER BY` an alias vs a column expression

```python
spark.sql("""
    SELECT name, salary * 1.1 AS boosted FROM employees_view ORDER BY boosted DESC
""").show()   # ordering by the alias works fine in Spark SQL
```

---

## 9. `JOIN`

Same semantics as the DataFrame join API — see the dedicated joins guide for full
depth; here's the SQL syntax specifically.

### Example 9.1 — register the second table and do an inner join

```python
departments.createOrReplaceTempView("departments_view")

spark.sql("""
    SELECT e.name, e.dept, d.location
    FROM employees_view e
    JOIN departments_view d ON e.dept = d.dept
""").show()
# Grace (null dept) dropped, HR (no employees) dropped — standard inner join behavior
```

### Example 9.2 — `LEFT JOIN`

```python
spark.sql("""
    SELECT e.name, e.dept, d.location
    FROM employees_view e
    LEFT JOIN departments_view d ON e.dept = d.dept
""").show()
# Grace kept, with location = null
```

### Example 9.3 — `RIGHT JOIN` and `FULL OUTER JOIN`

```python
spark.sql("""
    SELECT e.name, d.dept, d.location
    FROM employees_view e
    RIGHT JOIN departments_view d ON e.dept = d.dept
""").show()   # HR kept, with name = null

spark.sql("""
    SELECT e.name, e.dept AS emp_dept, d.dept AS dept_dept, d.location
    FROM employees_view e
    FULL OUTER JOIN departments_view d ON e.dept = d.dept
""").show()
```

### Example 9.4 — `LEFT SEMI JOIN` / `LEFT ANTI JOIN` (SQL keywords, same idea as DataFrame API)

```python
spark.sql("""
    SELECT e.* FROM employees_view e
    LEFT SEMI JOIN departments_view d ON e.dept = d.dept
""").show()   # employees whose dept HAS a match, employee columns only

spark.sql("""
    SELECT e.* FROM employees_view e
    LEFT ANTI JOIN departments_view d ON e.dept = d.dept
""").show()   # employees whose dept has NO match (Grace, null dept)
```

### Example 9.5 — implicit join + `WHERE` (old-style comma join — avoid, but recognize it)

```python
spark.sql("""
    SELECT e.name, d.location
    FROM employees_view e, departments_view d
    WHERE e.dept = d.dept
""").show()
# functionally an inner join, but if you FORGET the WHERE clause this silently
# becomes a cross join (Cartesian product) — always prefer explicit JOIN...ON syntax
```

---

## 10. `CASE WHEN`

SQL's conditional expression — equivalent to `F.when().otherwise()` in the DataFrame API.

### Example 10.1 — basic case when

```python
spark.sql("""
    SELECT name, salary,
        CASE
            WHEN salary >= 90000 THEN 'High'
            WHEN salary >= 65000 THEN 'Medium'
            ELSE 'Low'
        END AS salary_band
    FROM employees_view
""").show()
```

### Example 10.2 — `CASE WHEN` without `ELSE` produces NULL for unmatched rows

```python
spark.sql("""
    SELECT name, dept,
        CASE WHEN dept = 'Engineering' THEN 'Tech' END AS dept_category
    FROM employees_view
""").show()
# every non-Engineering row (and the null-dept row) gets dept_category = null
```

### Example 10.3 — `CASE WHEN` inside aggregates (conditional counting, a very common pattern)

```python
spark.sql("""
    SELECT
        SUM(CASE WHEN dept = 'Engineering' THEN 1 ELSE 0 END) AS eng_count,
        SUM(CASE WHEN salary > 70000 THEN 1 ELSE 0 END) AS high_earners
    FROM employees_view
""").show()
```

### Example 10.4 — simple `CASE` (matching one expression against several values)

```python
spark.sql("""
    SELECT dept,
        CASE dept
            WHEN 'Engineering' THEN 'ENG'
            WHEN 'Sales' THEN 'SLS'
            ELSE 'OTHER'
        END AS dept_code
    FROM employees_view
""").show()
```

---

## 11. Functions (built-in SQL functions you'll use constantly)

### Example 11.1 — string functions

```python
spark.sql("""
    SELECT name,
           UPPER(name) AS upper_name,
           LOWER(name) AS lower_name,
           LENGTH(name) AS name_len,
           CONCAT(name, ' - ', dept) AS label,
           SUBSTRING(name, 1, 3) AS first3
    FROM employees_view
""").show()
```

### Example 11.2 — numeric functions

```python
spark.sql("""
    SELECT salary,
           ROUND(salary / 12, 2) AS monthly,
           ABS(-salary) AS abs_salary,
           salary + 1000 AS bumped
    FROM employees_view
""").show()
```

### Example 11.3 — null-handling functions

```python
spark.sql("""
    SELECT name, dept,
           COALESCE(dept, 'Unassigned') AS dept_filled,
           ISNULL(dept) AS dept_is_null
    FROM employees_view
""").show()
```

### Example 11.4 — date functions

```python
spark.sql("""
    SELECT name, hire_year,
           CURRENT_DATE() AS today,
           2024 - hire_year AS tenure_years
    FROM employees_view
""").show()
```

### Example 11.5 — aggregate functions beyond the basics

```python
spark.sql("""
    SELECT dept,
           COUNT(DISTINCT hire_year) AS distinct_hire_years,
           COLLECT_LIST(name) AS names,
           STDDEV(salary) AS salary_stddev
    FROM employees_view
    GROUP BY dept
""").show(truncate=False)
```

### Example 11.6 — discovering what functions exist

```python
spark.sql("SHOW FUNCTIONS LIKE '*date*'").show(50, truncate=False)
spark.sql("DESCRIBE FUNCTION EXTENDED upper").show(truncate=False)
```

---

## 12. Subqueries

### Example 12.1 — subquery in `WHERE` (scalar subquery)

```python
spark.sql("""
    SELECT name, salary
    FROM employees_view
    WHERE salary > (SELECT AVG(salary) FROM employees_view)
""").show()
```

### Example 12.2 — subquery in `FROM` (derived table)

```python
spark.sql("""
    SELECT dept, avg_salary
    FROM (
        SELECT dept, AVG(salary) AS avg_salary
        FROM employees_view
        GROUP BY dept
    ) dept_avgs
    WHERE avg_salary > 65000
""").show()
```

### Example 12.3 — `IN` subquery

```python
spark.sql("""
    SELECT name FROM employees_view
    WHERE dept IN (SELECT dept FROM departments_view WHERE location = 'Building A')
""").show()
```

### Example 12.4 — `EXISTS` / `NOT EXISTS` (correlated subquery)

```python
spark.sql("""
    SELECT e.name FROM employees_view e
    WHERE EXISTS (
        SELECT 1 FROM departments_view d WHERE d.dept = e.dept
    )
""").show()
# functionally similar to a LEFT SEMI JOIN

spark.sql("""
    SELECT e.name FROM employees_view e
    WHERE NOT EXISTS (
        SELECT 1 FROM departments_view d WHERE d.dept = e.dept
    )
""").show()
# functionally similar to LEFT ANTI JOIN -- catches Grace (null dept)
```

### Example 12.5 — Common Table Expressions (`WITH` clause) — readable alternative to nested subqueries

```python
spark.sql("""
    WITH dept_stats AS (
        SELECT dept, AVG(salary) AS avg_salary, COUNT(*) AS headcount
        FROM employees_view
        GROUP BY dept
    )
    SELECT dept, avg_salary, headcount
    FROM dept_stats
    WHERE headcount >= 2
""").show()
```

### Edge case: correlated subqueries can be expensive — prefer joins when possible

```python
# EXISTS/NOT EXISTS are often optimized internally into semi/anti joins by Spark's
# Catalyst optimizer, but for complex correlated subqueries, an explicit JOIN is
# usually easier to reason about and tune.
```

---

## 13. Window SQL Introduction

Window functions compute a value **per row** based on a set of related rows (the
"window"), without collapsing rows the way `GROUP BY` does — the row count in equals
the row count out.

### Example 13.1 — `ROW_NUMBER()` — unique sequential rank per partition

```python
spark.sql("""
    SELECT name, dept, salary,
        ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn
    FROM employees_view
""").show()
```

### Example 13.2 — `RANK()` vs `DENSE_RANK()` (both handle ties differently than `ROW_NUMBER`)

```python
spark.sql("""
    SELECT name, dept, salary,
        RANK()       OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk,
        DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS dense_rnk
    FROM employees_view
""").show()
# RANK leaves GAPS after ties (1,2,2,4); DENSE_RANK does not (1,2,2,3)
```

### Example 13.3 — using `ROW_NUMBER` to get "top N per group" (extremely common pattern)

```python
spark.sql("""
    SELECT * FROM (
        SELECT name, dept, salary,
            ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn
        FROM employees_view
    ) ranked
    WHERE rn = 1
""").show()
# top earner per department -- window functions can't be filtered directly in the
# same SELECT as WHERE/HAVING, so wrap in a subquery like this
```

### Example 13.4 — aggregate functions used as window functions (running totals)

```python
spark.sql("""
    SELECT name, dept, salary,
        SUM(salary) OVER (PARTITION BY dept ORDER BY salary
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
        AVG(salary) OVER (PARTITION BY dept) AS dept_avg
    FROM employees_view
""").show()
```

### Example 13.5 — `LAG` / `LEAD` (compare to previous/next row)

```python
spark.sql("""
    SELECT name, dept, salary,
        LAG(salary, 1) OVER (PARTITION BY dept ORDER BY salary) AS prev_salary,
        LEAD(salary, 1) OVER (PARTITION BY dept ORDER BY salary) AS next_salary
    FROM employees_view
""").show()
# first row per partition has prev_salary = null, last row has next_salary = null
```

### Edge case: window functions cannot be used directly inside `WHERE`/`HAVING`

```python
try:
    spark.sql("""
        SELECT name, ROW_NUMBER() OVER (ORDER BY salary) AS rn
        FROM employees_view
        WHERE rn = 1
    """).show()
except Exception as e:
    print("Raised as expected:", type(e).__name__)
# must wrap in a subquery/CTE and filter the OUTER query instead (see Example 13.3)
```

---

## 14. SQL-to-DataFrame Workflow

You can start in SQL and immediately continue with the DataFrame API — `spark.sql()`
always returns a plain DataFrame.

### Example 14.1 — SQL query, then DataFrame-API post-processing

```python
sql_result = spark.sql("""
    SELECT dept, AVG(salary) AS avg_salary FROM employees_view GROUP BY dept
""")

# continue with DataFrame API methods
sql_result.filter(F.col("avg_salary") > 65000) \
          .orderBy(F.col("avg_salary").desc()) \
          .show()
```

### Example 14.2 — using SQL for the "hard part" (complex window/CTE logic), then DataFrame API for the rest

```python
top_earners_sql = spark.sql("""
    WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn
        FROM employees_view
    )
    SELECT * FROM ranked WHERE rn = 1
""")

top_earners_sql.drop("rn").withColumnRenamed("salary", "top_salary").show()
```

### Example 14.3 — registering the SQL result as a new view for further SQL use

```python
sql_result.createOrReplaceTempView("dept_avg_salary_view")
spark.sql("SELECT * FROM dept_avg_salary_view WHERE avg_salary > 60000").show()
```

---

## 15. DataFrame-to-SQL Workflow

The reverse direction: build/transform with the DataFrame API, register as a view, then
finish with SQL (handy when SQL expresses the final logic more clearly, e.g. complex
joins or window queries, or when handing off to SQL-only teammates/BI tools).

### Example 15.1 — DataFrame transformations, then register + query with SQL

```python
filtered_df = employees.filter(F.col("salary") > 60000) \
                        .withColumn("salary_k", F.col("salary") / 1000)

filtered_df.createOrReplaceTempView("filtered_employees")

spark.sql("""
    SELECT dept, COUNT(*) AS c, ROUND(AVG(salary_k), 1) AS avg_salary_k
    FROM filtered_employees
    GROUP BY dept
    ORDER BY avg_salary_k DESC
""").show()
```

### Example 15.2 — mixing freely in a single pipeline (common real-world pattern)

```python
step1 = employees.withColumn("tenure_years", F.lit(2024) - F.col("hire_year"))
step1.createOrReplaceTempView("step1_view")

step2 = spark.sql("""
    SELECT *, CASE WHEN tenure_years >= 5 THEN 'Senior' ELSE 'Junior' END AS seniority
    FROM step1_view
""")

step2.groupBy("seniority").agg(F.avg("salary").alias("avg_salary")).show()
```

### Example 15.3 — verifying the DataFrame API and SQL produce identical query plans

```python
df_api_result = employees.groupBy("dept").agg(F.count("*").alias("headcount"))
sql_result2 = spark.sql("SELECT dept, COUNT(*) AS headcount FROM employees_view GROUP BY dept")

df_api_result.explain()
sql_result2.explain()
# Both go through the SAME Catalyst optimizer -- for equivalent logic, physical plans
# converge, so performance is the same either way. Choose based on readability, not speed.
```

### Edge case: temp views must be re-registered if the underlying DataFrame changes

```python
# Registering step1 as step1_view captures step1's PLAN at that point. If you later
# reassign the Python variable `step1` to something else, the view is UNAFFECTED --
# it still refers to the original DataFrame's lineage, not the Python variable.
```

---

## Quick Reference Cheat Sheet

| Task | SQL / API |
|---|---|
| Register a DataFrame for SQL (session-scoped) | `df.createOrReplaceTempView("name")` |
| Register across sessions (app-scoped) | `df.createOrReplaceGlobalTempView("name")` then query `global_temp.name` |
| Run SQL, get a DataFrame back | `spark.sql("SELECT ...")` |
| Filter rows | `WHERE` (pre-aggregation only) |
| Filter groups | `HAVING` (post-aggregation) |
| Sort results | `ORDER BY col [ASC\|DESC] [NULLS FIRST\|LAST]` |
| Combine tables | `JOIN ... ON`, `LEFT JOIN`, `RIGHT JOIN`, `FULL OUTER JOIN`, `LEFT SEMI/ANTI JOIN` |
| Conditional value | `CASE WHEN ... THEN ... ELSE ... END` |
| Fill/check nulls | `COALESCE(col, default)`, `col IS NULL` |
| Nested query | `(SELECT ... )` in `WHERE`/`FROM`, or `WITH name AS (...)` CTE |
| Per-row ranking without collapsing rows | `ROW_NUMBER() / RANK() / DENSE_RANK() OVER (PARTITION BY ... ORDER BY ...)` |
| Compare to prior/next row | `LAG(col, n) OVER (...)`, `LEAD(col, n) OVER (...)` |
| Filter on a window function result | wrap in a subquery/CTE, filter the outer query |
| Go SQL → DataFrame | `df2 = spark.sql("...")`, then chain `.filter()`, `.select()`, etc. |
| Go DataFrame → SQL | `df.createOrReplaceTempView("v")`, then `spark.sql("SELECT ... FROM v")` |

---

Run the blocks in order — later sections reuse `employees_view` and `departments_view`
registered earlier in the file.
