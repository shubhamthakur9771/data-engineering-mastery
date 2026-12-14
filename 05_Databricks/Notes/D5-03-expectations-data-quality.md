# D5 · Part 2 — Expectations & Data Quality

## 1. What are Expectations?

**WHAT**
Expectations are **declarative data-quality constraints** attached to a
Lakeflow table definition. Each expectation is a name + a boolean SQL
condition ("constraint") that every row is checked against, plus a policy
for what happens to rows that **fail** the check.

**WHY**
Instead of writing imperative `df.filter(...)` / `assert` statements and
manually tracking pass/fail counts, expectations give you:
- **Declarative intent** — the constraint documents the business rule
  inline with the table definition.
- **Automatic metrics** — pass/fail counts per expectation are captured in
  the pipeline **event log** automatically (no custom logging code).
- **Consistent enforcement policy** across the whole pipeline (warn vs
  drop vs fail) via one of three functions.

**WHERE ELSE**: Conceptually the same idea as **Great Expectations**
(Python data-quality library) or **dbt tests** (`not_null`, `unique`,
`accepted_values` in a `schema.yml`) — Lakeflow just makes it native and
inline rather than a separate test suite/tool.

---

## 2. The Three Expectation Functions

| Function | Failing rows... | Pipeline behavior on failure |
|---|---|---|
| `expect(name, condition)` | **Kept** in the table | Just logged/counted as failing — no row is dropped, pipeline doesn't fail |
| `expect_or_drop(name, condition)` | **Dropped** (excluded from output) | Row silently excluded; pipeline continues |
| `expect_or_fail(name, condition)` | **Dropped**, AND | **Pipeline update fails/stops** entirely |

**WHY three tiers**: Different rules have different severities. A missing
"optional notes" field is a soft warning (`expect`); a null primary key is
bad enough to exclude the row but not halt the whole pipeline
(`expect_or_drop`); a corrupted schema/critical invariant violation should
stop everything before bad data reaches Gold and downstream dashboards
(`expect_or_fail`).

**HOW — Python syntax**
```python
import dlt
from pyspark.sql import functions as F

@dlt.table
@dlt.expect("valid_amount", "order_amount > 0")
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_fail("valid_schema", "order_date IS NOT NULL")
def silver_orders():
    return dlt.read_stream("bronze_orders")
```

**HOW — SQL syntax**
```sql
CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_amount EXPECT (order_amount > 0),
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_schema EXPECT (order_date IS NOT NULL) ON VIOLATION FAIL UPDATE
)
AS SELECT * FROM STREAM(bronze_orders);
```
Note the SQL mapping: no `ON VIOLATION` clause = `expect` (warn/keep);
`ON VIOLATION DROP ROW` = `expect_or_drop`; `ON VIOLATION FAIL UPDATE` =
`expect_or_fail`.

**HOW — Multiple expectations grouped (Python)**
```python
@dlt.table
@dlt.expect_all({
    "valid_amount": "order_amount > 0",
    "valid_order_id": "order_id IS NOT NULL"
})
@dlt.expect_all_or_drop({
    "valid_customer": "customer_id IS NOT NULL"
})
@dlt.expect_all_or_fail({
    "no_nulls_in_pk": "order_id IS NOT NULL"
})
def silver_orders():
    ...
```
`expect_all` / `expect_all_or_drop` / `expect_all_or_fail` take a **dict**
of `{name: condition}` and apply the same policy to every rule in the dict
— a convenience to avoid repeating decorators, not a different semantic.

---

## 3. Where Expectations Fit — WHY layer matters

**WHY (placement)**: Expectations are almost always applied on **Bronze →
Silver** transitions (validating raw data as it's conformed) and sometimes
on Silver → Gold for business-rule checks (e.g. "revenue must be
non-negative after aggregation"). Applying heavy expectations on Bronze
itself is unusual — Bronze's job is to capture *everything*, including bad
data, for audit purposes.

**WHERE ELSE**: This mirrors a classic **staging validation gate** pattern
in ETL — the same place you'd historically add a Data Flow "Assert"
transformation in ADF Mapping Data Flows, if you've used that.

---

## 4. Monitoring Expectation Results

**WHAT**: Every pipeline **update** (run) writes structured events into the
pipeline's **event log** (a Delta table itself, queryable), including a
`flow_progress` event type with a `data_quality` field containing
pass/fail counts per expectation, per table, per batch.

**HOW**
```sql
SELECT
  row_expectations.dataset          AS table_name,
  row_expectations.name             AS expectation_name,
  SUM(row_expectations.passed_records)  AS passing_rows,
  SUM(row_expectations.failed_records)  AS failing_rows
FROM (
  SELECT explode(
           from_json(details:flow_progress:data_quality:expectations,
             "array<struct<name:string, dataset:string, passed_records:long, failed_records:long>>")
         ) AS row_expectations
  FROM event_log(TABLE(main.bronze.pipeline_events))   -- or via the pipeline's event log table function
)
GROUP BY row_expectations.dataset, row_expectations.name;
```
(Exact JSON path can vary by pipeline; the exam expects you to know
**conceptually** that expectation metrics live inside the event log's
`details` column as structured/nested data, queryable via `event_log()`
table-valued function or the Pipeline UI's **Data Quality** tab, which
renders this automatically as a dashboard — no manual SQL needed for basic
monitoring.)

**HOW — Free Edition**: The pipeline UI's Data Quality tab works out of the
box in Free Edition — click a pipeline update → "Data quality" tab shows
per-table, per-expectation pass/fail bars, no extra setup.

**HOW — Local PySpark equivalent**: No native expectation framework exists
locally. Simulate with manual counts:
```python
total = df.count()
valid = df.filter("order_amount > 0").count()
print(f"valid_amount: {valid}/{total} passed ({valid/total:.1%})")
df_clean = df.filter("order_id IS NOT NULL")   # manual "expect_or_drop"
```
This is purely for conceptual practice — the actual exam artifact (event
log dashboard) can only be seen on Databricks.

---

## 5. Edge Cases (exam-critical)

1. **`expect` never removes rows** — a very common misconception is that
   any failed expectation removes the row. Only `_or_drop` and `_or_fail`
   remove rows; plain `expect` is purely observational.
2. **`expect_or_fail` failure stops the *entire pipeline update*, not just
   that one table** — downstream tables in the same update also don't run
   because the DAG execution halts. On the exam this is phrased as "which
   expectation type can cause a pipeline update to fail" → `expect_or_fail`.
3. **Expectations only apply to newly processed rows** in a streaming
   table (they run per micro-batch as data flows through) — they do **not**
   retroactively re-validate historical rows already in the table unless
   you do a full refresh.
4. **NULL condition results count as failing.** If your condition itself
   evaluates to `NULL` (e.g. comparing against a NULL column without an
   `IS NOT NULL` guard), Spark's three-valued logic means the row is
   treated as **not passing** the expectation (NULL is not TRUE) — this is
   a subtle bug source: `"order_amount > 0"` will silently fail (not
   error) for a NULL `order_amount`, dropping/flagging rows for what looks
   like a different reason than intended. Always consider whether you need
   `order_amount IS NOT NULL AND order_amount > 0` explicitly, or accept
   that NULL correctly fails "> 0".
5. **Expectations don't validate schema types**, only row-level boolean
   conditions on already-typed columns — schema enforcement (column
   types/mandatory columns existing at all) is a **separate** Delta/Lakeflow
   mechanism (schema enforcement on write, or explicit `table_specification`
   with `NOT NULL` column constraints in `CREATE STREAMING TABLE`), not an
   expectation.
6. **Expectations can reference multiple columns** and even use
   subqueries/window functions in some cases, but **cannot reference other
   tables** the way a cross-table FK check would — they operate row-locally
   within the dataset being defined.
7. **You cannot retroactively see which specific rows failed** without
   extra engineering — expectations give you **counts**, not a
   quarantine/reject table, out of the box. If you need the actual failed
   rows preserved (common real-world requirement), the standard pattern is
   to **duplicate the write**: one table with `expect_or_drop` for clean
   consumers, and a second, permissive table (or a `WHERE NOT (<condition>)`
   filter) that explicitly captures the rejected rows into a
   "quarantine"/"rejects" table for investigation. Know this pattern by
   name for the Professional exam ("how would you preserve rejected
   records for debugging" → build a parallel quarantine table).

---

### Progress tracker
- [x] Part 0 — Medallion Architecture
- [x] Part 1 — Concepts, Streaming Tables vs Materialized Views, syntax
- [x] Part 2 — Expectations & data quality (this file)
- [ ] Part 3 — Pipeline modes, dev vs prod settings
- [ ] Part 4 — APPLY CHANGES INTO (CDC / SCD1 / SCD2)
- [ ] Part 5 — DAG, lineage, testing, monitoring, event log

**Continue with Part 3 next.**
