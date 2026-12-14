# PySpark Window Functions — Complete Beginner-to-Interview Guide

This guide assumes you're running **PySpark locally** (latest PySpark, Java 17/11, `pip install pyspark`). Every example is runnable as-is in a local `SparkSession`.

---

## 0. Setup (run this once at the top of your notebook/script)

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("WindowFunctionsGuide") \
    .master("local[*]") \
    .getOrCreate()

data = [
    ("Alice", "HR",      50000, "2023-01-10"),
    ("Bob",   "HR",      55000, "2023-02-15"),
    ("Carl",  "HR",      55000, "2023-03-20"),
    ("Dave",  "IT",      60000, "2023-01-05"),
    ("Eve",   "IT",      65000, "2023-04-01"),
    ("Frank", "IT",      65000, "2023-05-11"),
    ("Grace", "Sales",   45000, "2023-01-01"),
    ("Heidi", "Sales",   47000, "2023-06-01"),
]
cols = ["name", "dept", "salary", "join_date"]
df = spark.createDataFrame(data, cols).withColumn("join_date", F.to_date("join_date"))
df.show()
```

```
+-----+-----+------+----------+
| name| dept|salary| join_date|
+-----+-----+------+----------+
|Alice|   HR| 50000|2023-01-10|
|  Bob|   HR| 55000|2023-02-15|
| Carl|   HR| 55000|2023-03-20|
| Dave|   IT| 60000|2023-01-05|
|  Eve|   IT| 65000|2023-04-01|
|Frank|   IT| 65000|2023-05-11|
|Grace|Sales| 45000|2023-01-01|
|Heidi|Sales| 47000|2023-06-01|
+-----+-----+------+----------+
```

We'll reuse `df` throughout.

---

## 1. What is a Window Function? (Concept First)

A normal aggregate (`groupBy().sum()`) **collapses** rows into one row per group. A **window function** does the opposite: it computes an aggregate/rank **for every row**, while looking at a "window" (a slice) of related rows, and **keeps all rows intact**.

Mental model:
- `GROUP BY` → many rows in, one row out per group.
- `WINDOW` → many rows in, **same number of rows out**, each row gets extra context from its group.

Think of it as: *"For this row, look at other rows that belong with it (same partition), in some order, and compute something."*

Three ingredients of every window:
1. **PARTITION BY** — which rows belong together (like GROUP BY, but doesn't collapse rows).
2. **ORDER BY** — the order to walk through rows inside a partition (needed for ranking, lag/lead, running totals).
3. **FRAME** (`rowsBetween` / `rangeBetween`) — how many rows around the current row to include (needed for running sums, moving averages). Optional — defaults exist.

---

## 2. Building a Window Spec

```python
from pyspark.sql.window import Window

# Basic: partition only (no order)
w_partition_only = Window.partitionBy("dept")

# Partition + order (most common)
w_ordered = Window.partitionBy("dept").orderBy("salary")

# Partition + order, descending
w_ordered_desc = Window.partitionBy("dept").orderBy(F.col("salary").desc())

# Multiple partition/order columns
w_multi = Window.partitionBy("dept", "join_date").orderBy(F.col("salary").desc(), F.col("name").asc())
```

`Window` itself creates only a **specification** (a plan) — it does nothing until you call `.over(w)` on a column function.

```python
df.withColumn("rn", F.row_number().over(w_ordered)).show()
```

**Edge case #1 — No `partitionBy()` at all:**
```python
w_global = Window.orderBy("salary")   # treats ENTIRE dataframe as one partition
```
This works but forces **all data into a single partition/task** on one executor — a classic performance trap on large datasets (memory pressure, straggler task). Always ask "do I actually need a global window, or is there a natural partition key?"

---

## 3. Ranking Functions

### 3.1 `row_number()`
Assigns a strictly increasing, **unique** integer per row within a partition, based on order. Ties are broken arbitrarily (whatever order Spark happens to process them in) unless your `orderBy` fully disambiguates.

```python
w = Window.partitionBy("dept").orderBy(F.col("salary").desc())
df.withColumn("rn", F.row_number().over(w)).show()
```
```
+-----+-----+------+----------+---+
| name| dept|salary| join_date| rn|
+-----+-----+------+----------+---+
|  Bob|   HR| 55000|2023-02-15|  1|
| Carl|   HR| 55000|2023-03-20|  2|
|Alice|   HR| 50000|2023-01-10|  3|
|  Eve|   IT| 65000|2023-04-01|  1|
|Frank|   IT| 65000|2023-05-11|  2|
| Dave|   IT| 60000|2023-01-05|  3|
|Heidi|Sales| 47000|2023-06-01|  1|
|Grace|Sales| 45000|2023-01-01|  2|
+-----+-----+------+----------+---+
```
**Edge case:** Bob and Carl both earn 55000 — `row_number` still gives them 1 and 2 (never a tie). This is why row_number is used for **deduplication** (see §8) — it guarantees a single "winner" per group even amid ties. But the *choice* of who gets 1 vs 2 is **non-deterministic** unless you add a tiebreaker column (e.g., `.orderBy(F.col("salary").desc(), F.col("name").asc())`). **Always add a deterministic tiebreaker in production code.**

### 3.2 `rank()`
Same as SQL `RANK()` — ties get the **same rank**, but the next rank **skips** numbers (like Olympic medals: 1,1,3).

```python
df.withColumn("rnk", F.rank().over(w)).show()
```
```
HR:    Bob 55000 -> 1, Carl 55000 -> 1, Alice 50000 -> 3   (rank 2 is skipped)
IT:    Eve 65000 -> 1, Frank 65000 -> 1, Dave 60000 -> 3
```

### 3.3 `dense_rank()`
Like `rank()`, but **no gaps** after ties.

```python
df.withColumn("dr", F.dense_rank().over(w)).show()
```
```
HR:    Bob 55000 -> 1, Carl 55000 -> 1, Alice 50000 -> 2
IT:    Eve 65000 -> 1, Frank 65000 -> 1, Dave 60000 -> 2
```

**Quick comparison table (same partition, salary desc):**

| name | salary | row_number | rank | dense_rank |
|---|---|---|---|---|
| Bob | 55000 | 1 | 1 | 1 |
| Carl | 55000 | 2 | 1 | 1 |
| Alice | 50000 | 3 | 3 | 2 |

### 3.4 `ntile(n)` — bucket rows into n roughly-equal groups
```python
df.withColumn("quartile", F.ntile(2).over(w)).show()  # split each dept into 2 halves
```
**Edge case:** if row count isn't evenly divisible by `n`, earlier buckets get the extra rows (e.g., 3 rows into `ntile(2)` → bucket 1 gets 2 rows, bucket 2 gets 1).

### 3.5 `percent_rank()` and `cume_dist()`
```python
df.withColumn("pct_rank", F.percent_rank().over(w)) \
  .withColumn("cume_dist", F.cume_dist().over(w)).show()
```
- `percent_rank` = `(rank - 1) / (count_in_partition - 1)` → 0 to 1, useful for percentile-style comparisons.
- `cume_dist` = fraction of rows with value ≤ (or ≥, depending on order) current row's value — cumulative distribution.

**Edge case:** if a partition has only 1 row, `percent_rank` divides by zero conceptually — Spark returns `0.0` (handled internally), not an error, but don't assume it means "50th percentile."

---

## 4. `lag()` and `lead()` — Look at Neighboring Rows

`lag(col, offset, default)` → value from `offset` rows **before** current row (within partition, per order).
`lead(col, offset, default)` → value from `offset` rows **after** current row.

```python
w = Window.partitionBy("dept").orderBy("join_date")

df.withColumn("prev_salary", F.lag("salary", 1).over(w)) \
  .withColumn("next_salary", F.lead("salary", 1).over(w)) \
  .withColumn("prev_salary_default", F.lag("salary", 1, 0).over(w)) \
  .show()
```
```
IT dept ordered by join_date: Dave(01-05) -> Eve(04-01) -> Frank(05-11)
Dave:  prev_salary = NULL   next_salary = 65000
Eve:   prev_salary = 60000  next_salary = 65000
Frank: prev_salary = 65000  next_salary = NULL
```

**Edge cases:**
- First row in a partition → `lag` returns `NULL` (or your specified default value, e.g. `F.lag("salary", 1, 0)` returns `0` instead of `NULL`).
- Last row in a partition → `lead` returns `NULL` similarly.
- `offset` can be any positive int, e.g., `F.lag("salary", 2)` looks two rows back — if there aren't 2 rows before, you get `NULL`/default.
- **Very common use case — month-over-month change:**
```python
df2 = df.withColumn("prev_salary", F.lag("salary").over(w))
df2 = df2.withColumn("salary_change", F.col("salary") - F.col("prev_salary"))
```
- `lag`/`lead` ignore the frame clause (`rowsBetween`) — they always operate strictly on **physical row offset**, regardless of any frame you set. Setting a frame before `lag`/`lead` has no effect.

---

## 5. Aggregate Window Functions — Running Sum, Running Average, Cumulative Metrics

Any regular aggregate (`sum`, `avg`, `min`, `max`, `count`) can be used as a window function by calling `.over(w)`.

```python
w = Window.partitionBy("dept").orderBy("join_date")

df.withColumn("running_total", F.sum("salary").over(w)) \
  .withColumn("running_avg", F.round(F.avg("salary").over(w), 2)) \
  .withColumn("running_count", F.count("salary").over(w)) \
  .withColumn("running_max", F.max("salary").over(w)) \
  .show()
```

**IMPORTANT — this is the #1 beginner trap:** when you use `orderBy` WITHOUT explicitly specifying a frame, Spark's **default frame** for aggregate functions is:

```
RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
```

This means `sum()` becomes a **cumulative/running sum** automatically (not the total sum of the whole partition!). This surprises almost everyone the first time.

```
IT dept, ordered by join_date:
Dave  (60000) -> running_total = 60000
Eve   (65000) -> running_total = 125000
Frank (65000) -> running_total = 190000
```

If you want the **grand total per partition on every row instead** (not cumulative), remove the `orderBy`, or explicitly widen the frame:
```python
w_total = Window.partitionBy("dept")   # no orderBy -> default frame = whole partition
df.withColumn("dept_total", F.sum("salary").over(w_total)).show()
```

---

## 6. Window Frames — `rowsBetween` vs `rangeBetween`

This is the part most tutorials rush through. Take your time here — it's an interview favorite.

### 6.1 The frame boundary keywords
- `Window.unboundedPreceding` → start of partition
- `Window.unboundedFollowing` → end of partition
- `Window.currentRow` → the current row
- Any integer → relative row offset (rowsBetween) or relative value offset (rangeBetween)

### 6.2 `rowsBetween` — physical row count
Frame is defined by **counting physical rows**, regardless of their values.

```python
w = Window.partitionBy("dept").orderBy("join_date") \
          .rowsBetween(-1, 0)   # current row + 1 row before it (2-row moving window)

df.withColumn("moving_sum_2rows", F.sum("salary").over(w)).show()
```
Common patterns:
```python
# Full partition (grand total on every row)
Window.partitionBy("dept").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

# Running total (cumulative) - explicit, clearer than relying on default
Window.partitionBy("dept").orderBy("join_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)

# 3-row moving average (previous 2 rows + current)
Window.partitionBy("dept").orderBy("join_date").rowsBetween(-2, 0)

# Centered moving average (1 before, current, 1 after)
Window.partitionBy("dept").orderBy("join_date").rowsBetween(-1, 1)
```

### 6.3 `rangeBetween` — logical value range
Frame is defined by **value distance** in the `orderBy` column, not row count. All rows whose order-by value falls within the numeric/date range are included — even if that's a different number of rows for each current row.

```python
w = Window.partitionBy("dept").orderBy("salary").rangeBetween(-5000, 0)
# includes all rows in the partition whose salary is between (current_salary - 5000) and current_salary
df.withColumn("range_sum", F.sum("salary").over(w)).show()
```

**Key difference — worked example:**
Suppose HR salaries (sorted): 50000, 55000, 55000.
- `rowsBetween(-1, 0)` at the row with salary 55000 (2nd row) → includes row 1 and row 2 → (50000+55000).
- `rangeBetween(-5000, 0)` at that same row → includes every row whose salary is between 50000 and 55000 → since two rows both equal 55000, **both** are included for either of them, because rangeBetween groups by *value*, not position. This is a common source of confusing results when there are duplicate order-by values.

**Edge cases:**
- `rangeBetween` requires the `orderBy` column to be **numeric or date/timestamp type**, and (in most Spark versions) exactly **one** order-by column — you cannot rangeBetween on a multi-column sort or a string column meaningfully.
- `rangeBetween(Window.unboundedPreceding, Window.currentRow)` is the **default frame** when you specify `orderBy` without an explicit frame (see §5) — this is why "running sum" happens automatically.
- Mixing `rowsBetween`/`rangeBetween` with **no `orderBy`** → Spark either errors or treats the whole partition as the frame (behavior can vary by version) — always pair frame clauses with an explicit `orderBy`.

### 6.4 Frame cheat-sheet

| Goal | Frame |
|---|---|
| Grand total per partition (every row sees full group total) | `partitionBy(...)` — no orderBy, no frame needed |
| Running/cumulative total | `orderBy(...).rowsBetween(unboundedPreceding, currentRow)` |
| Reverse cumulative (total remaining from here to end) | `orderBy(...).rowsBetween(currentRow, unboundedFollowing)` |
| N-row moving average | `orderBy(...).rowsBetween(-(N-1), 0)` |
| Centered moving average | `orderBy(...).rowsBetween(-k, k)` |
| Value-based range (e.g., "salary within ±5000") | `orderBy(numeric_col).rangeBetween(-5000, 5000)` |

---

## 7. `first()` and `last()` — First/Last Value in Window

```python
w = Window.partitionBy("dept").orderBy("join_date") \
          .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

df.withColumn("first_joiner_salary", F.first("salary").over(w)) \
  .withColumn("last_joiner_salary", F.last("salary").over(w)) \
  .show()
```

**Critical edge case:** `first()`/`last()` operate over whatever the **current frame** is — NOT necessarily the whole partition. If you forget to set `rowsBetween(unboundedPreceding, unboundedFollowing)` and rely on the default frame (`unboundedPreceding` to `currentRow`), then:
- `first()` still works correctly (it's always the first row of the partition, since the frame always starts at `unboundedPreceding`).
- `last()` will return the **current row's own value** every time (useless!) — because with the default frame, "last row in frame" = "current row."

```python
w_default = Window.partitionBy("dept").orderBy("join_date")  # default frame
df.withColumn("last_wrong", F.last("salary").over(w_default)).show()
# last_wrong == salary of the SAME row, every time — classic bug
```
**Fix:** always explicitly widen the frame with `rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)` when you want a true "last value in the group."

**Null handling:** by default `first()`/`last()` will happily return `NULL` if the first/last row's value is null. Use `ignorenulls=True` to skip nulls:
```python
F.first("salary", ignorenulls=True).over(w)
F.last("salary", ignorenulls=True).over(w)
```

---

## 8. Top-N Per Group

The single most common real-world window pattern.

```python
w = Window.partitionBy("dept").orderBy(F.col("salary").desc())

top2_per_dept = df.withColumn("rn", F.row_number().over(w)) \
                   .filter(F.col("rn") <= 2) \
                   .drop("rn")
top2_per_dept.show()
```

**Why `row_number()` and not `rank()`?**
- If you want *exactly* N rows per group even when there are ties → use `row_number()`.
- If you want "everyone tied for a top position" (could be more than N rows) → use `rank()`. E.g., `rank() <= 2` with HR's Bob/Carl tied at 55000 would return **both** of them plus nobody else at rank 3, potentially giving you more than 2 rows.

```python
w = Window.partitionBy("dept").orderBy(F.col("salary").desc())
df.withColumn("rnk", F.rank().over(w)).filter(F.col("rnk") <= 2).show()
# HR: Bob(1), Carl(1) -> only 2 rows since both tie for rank 1, rank 2 doesn't exist
```

**Edge case — Bottom-N:** just flip the order.
```python
w_bottom = Window.partitionBy("dept").orderBy(F.col("salary").asc())
```

---

## 9. Latest Record Per Key (a Top-N=1 special case)

Extremely common in CDC / SCD (slowly changing dimension) pipelines: "give me the most recent row per id."

```python
events = spark.createDataFrame([
    (1, "2023-01-01", "created"),
    (1, "2023-03-05", "updated"),
    (1, "2023-05-10", "updated"),
    (2, "2023-02-01", "created"),
    (2, "2023-02-20", "deleted"),
], ["id", "event_date", "status"]).withColumn("event_date", F.to_date("event_date"))

w = Window.partitionBy("id").orderBy(F.col("event_date").desc())
latest = events.withColumn("rn", F.row_number().over(w)) \
                .filter(F.col("rn") == 1) \
                .drop("rn")
latest.show()
```
```
+---+----------+-------+
| id|event_date| status|
+---+----------+-------+
|  1|2023-05-10|updated|
|  2|2023-02-20|deleted|
+---+----------+-------+
```

**Edge case — tie on the order-by column (two events same exact timestamp):** `row_number()` will still pick exactly one, but *which* one is arbitrary unless you add a deterministic tiebreaker, e.g., a monotonically increasing ingestion id:
```python
w = Window.partitionBy("id").orderBy(F.col("event_date").desc(), F.col("ingestion_id").desc())
```

---

## 10. Deduplication with Window Functions

Standard pattern to remove duplicate rows while keeping "the best" one per key (not just an arbitrary `dropDuplicates()`).

```python
raw = spark.createDataFrame([
    (1, "Alice", "2023-01-01"),
    (1, "Alice", "2023-01-05"),   # duplicate id, keep latest
    (2, "Bob",   "2023-02-01"),
], ["id", "name", "updated_at"]).withColumn("updated_at", F.to_date("updated_at"))

w = Window.partitionBy("id").orderBy(F.col("updated_at").desc())
deduped = raw.withColumn("rn", F.row_number().over(w)) \
             .filter(F.col("rn") == 1) \
             .drop("rn")
deduped.show()
```

**Why not just `df.dropDuplicates(["id"])`?**
`dropDuplicates` keeps an **arbitrary** row per key (whichever Spark encounters first in its internal processing order — not guaranteed, and not based on "latest" or "best"). The window approach gives you **explicit, deterministic control** over which duplicate survives.

**Edge case — exact full-row duplicates (every column identical):**
```python
df.dropDuplicates()   # simplest option when rows are 100% identical copies
```
is fine and cheaper here since there's no "which one is better" decision to make.

**Edge case — dedup while keeping all original columns intact:** Don't forget to `.drop("rn")` (or whatever helper column you added) before writing output — a very common review-comment in code review.

---

## 11. Nulls in Window Functions — General Edge Cases

- `orderBy` puts `NULL`s **first** by default in ascending order, and **last** by default in descending order (same as normal Spark SQL sort). Override explicitly:
```python
F.col("salary").asc_nulls_last()
F.col("salary").desc_nulls_first()
```
- Aggregate window functions (`sum`, `avg`, `count`) **ignore nulls** in their calculation, same as normal aggregates — a `NULL` salary won't break `sum().over(w)`, it's just skipped.
- `count(col).over(w)` counts non-null values of `col`; use `F.count("*").over(w)` (or `F.count(F.lit(1)).over(w)`) to count all rows regardless of nulls.

---

## 12. Performance / Practical Edge Cases (Interview Gold)

1. **Skewed partitions.** If one `dept` has 10 million rows and another has 10, the window computation for the huge partition runs on a single task — this is the same skew problem as `groupBy`. Solution: salt the key, or repartition by the partition column beforehand (`df.repartition("dept")`), or check if a broadcast-friendly approach avoids the window entirely.
2. **No `partitionBy` = single partition** (§2, edge case #1) — avoid on large data; add a partition key if one exists even loosely (e.g., date bucket).
3. **`rangeBetween` needs a single, sortable numeric/date `orderBy` column** — mismatched types throw `AnalysisException`.
4. **Non-deterministic tie-breaking** — always add a tiebreaker column to `orderBy` in ranking/dedup logic used in production, or reruns can produce different "winners."
5. **Window functions require a shuffle** (data must be co-located by partition key) — expect a `Exchange hashpartitioning` step in `.explain()`. If you're already grouped/repartitioned by that key upstream, Spark can sometimes avoid a second shuffle — check the physical plan.
6. **Combining multiple different window specs in one query** is fine and common — Spark will shuffle once per distinct partition/order combination, so try to reuse identical `Window` objects when possible to minimize shuffles.
7. **`.over(w)` without `orderBy` and without frame is a full-partition aggregate**, not row-by-row growth — don't confuse with the `orderBy`-triggers-cumulative-default trap in §5.

Check the physical plan to see the shuffle/window cost:
```python
df.withColumn("rn", F.row_number().over(w)).explain(True)
```

---

## 13. SQL Equivalent (for interviews / Spark SQL users)

Everything above works identically in Spark SQL:
```python
df.createOrReplaceTempView("employees")

spark.sql("""
    SELECT name, dept, salary,
           ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn,
           RANK()       OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk,
           DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS dr,
           SUM(salary)  OVER (PARTITION BY dept ORDER BY salary
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
           LAG(salary, 1)  OVER (PARTITION BY dept ORDER BY salary) AS prev_salary,
           LEAD(salary, 1) OVER (PARTITION BY dept ORDER BY salary) AS next_salary
    FROM employees
""").show()
```

---

## 14. Databricks-Specific Notes

If you move this code from local PySpark to a **Databricks** workspace/notebook, the window-function syntax itself is **identical** — `Window`, `.over()`, `rowsBetween`, etc. all behave the same because it's the same Spark engine. What differs are Databricks **platform features** that interact with windows:

### 14.1 Photon engine (vectorized execution)
Databricks' Photon engine (native, vectorized C++ execution layer) accelerates window function execution — sorts, shuffles, and aggregations inside window operators run faster than plain OSS Spark's JVM execution.
- **Condition:** Photon must be enabled on the cluster (Databricks Runtime with Photon acceleration turned on, typically default on newer DBR versions on supported instance types).
- **Example:** no code change needed — the same `F.row_number().over(w)` job simply runs faster; check the query profile (Spark UI "Photon" tag on the SQL/DataFrame execution) to confirm it's being used.
- **Edge case:** not all window frame types are fully Photon-accelerated in every DBR version — `rangeBetween` with non-trivial bounds can sometimes fall back to regular (non-Photon) execution. Always check the query plan/profile rather than assuming.

### 14.2 Delta Lake `MERGE INTO` as an alternative to window-based dedup/SCD
For the "latest record per key" (§9) and dedup (§10) patterns, Databricks users very often use **Delta Lake's `MERGE INTO`** for **incremental** (not full-table) upserts, since re-running a window function over the entire table on every micro-batch is wasteful.
```sql
MERGE INTO target_table t
USING updates_batch u
ON t.id = u.id
WHEN MATCHED AND u.event_date > t.event_date THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```
- **Condition:** target must be a Delta table (not plain Parquet/CSV) for `MERGE INTO` to be available.
- **When to still use windows instead:** one-time full-table dedup/backfill, or when you need ranking (top-N, not just "latest") — MERGE only handles match/no-match logic, not ranking.
- **Edge case:** `MERGE INTO` can still produce ambiguous results if `updates_batch` itself has duplicate ids in a single micro-batch — you typically still run a `row_number()` window **within the incoming micro-batch** to dedup it first, then MERGE that deduplicated batch into the target.

### 14.3 Structured Streaming + windows — don't confuse "time windows" with "Window functions"
Databricks (and Spark Structured Streaming generally) has a **different, unrelated** concept called time-based windowing for streaming aggregation:
```python
df.groupBy(F.window("event_time", "10 minutes")).agg(F.sum("amount"))
```
This `F.window()` (a `groupBy` time-bucketing helper) is **not** the same as `Window.partitionBy().orderBy()` covered in this guide. Also, true row-level `Window.partitionBy().orderBy().over()` ranking functions (row_number, rank, lag, lead) are **not supported in Structured Streaming** in Update/Append mode without a global aggregation limitation — Spark will throw `AnalysisException: Non-time-based windows are not supported on streaming DataFrames`. This trips people up constantly — if you're deduplicating a streaming Delta table, use `dropDuplicatesWithinWatermark` or Delta `MERGE INTO` instead of a ranking window function.

### 14.4 `IDENTITY` columns / `monotonically_increasing_id()` as tiebreakers
On Databricks, when you need a deterministic tiebreaker column for ordering (§4, §9), a common pattern is a Delta table `GENERATED ALWAYS AS IDENTITY` column, or (in plain DataFrame code, works anywhere) `F.monotonically_increasing_id()`.
- **Edge case:** `monotonically_increasing_id()` generates IDs that are unique and increasing **but not consecutive**, and the actual values depend on partition layout — never assume gapless sequence, only assume relative ordering is preserved within/after a stable sort.

### 14.5 Unity Catalog / cluster sizing note
Window functions with `partitionBy` on high-cardinality keys over very large Unity Catalog tables benefit from **liquid clustering** or Z-ORDER on the partition/order columns (Delta table optimization features) — this reduces the shuffle/read cost before the window's internal sort-and-partition step. This is a table-layout optimization, not a syntax change.

---

## 15. Quick Reference — All Functions Covered

| Function | Purpose | Needs `orderBy`? | Needs Frame? |
|---|---|---|---|
| `row_number()` | Unique sequential rank | Yes | No |
| `rank()` | Rank with gaps on ties | Yes | No |
| `dense_rank()` | Rank without gaps | Yes | No |
| `ntile(n)` | Bucket into n groups | Yes | No |
| `percent_rank()` | Relative rank 0–1 | Yes | No |
| `cume_dist()` | Cumulative distribution | Yes | No |
| `lag(col, n, default)` | Previous row's value | Yes | No (ignores frame) |
| `lead(col, n, default)` | Next row's value | Yes | No (ignores frame) |
| `sum/avg/min/max/count().over(w)` | Running or grouped aggregate | Optional (changes default frame!) | Optional, but set explicitly for clarity |
| `first(col, ignorenulls)` | First value in frame | Yes (to define order) | Yes — widen frame or you'll get wrong results |
| `last(col, ignorenulls)` | Last value in frame | Yes | Yes — same trap as `first` |

---

### Practice Exercise (try it yourself)
Using the `df` from §0, write one query that returns, per department: the employee name, salary, their salary rank (`dense_rank`), the department's average salary (constant per dept, not cumulative), and each employee's salary difference from the very first-joined employee in their department. This combines §3, §5 (full-partition frame), §7, and the null/frame traps from §5–7 — a great self-check before an interview.
