# D5 · Part 5 — Pipeline DAG & Lineage, Testing Pipelines, Monitoring, Pipeline Event Log

## 1. Pipeline DAG & Lineage

**WHAT**
The **DAG (Directed Acyclic Graph)** is the dependency graph Lakeflow
automatically infers from your table definitions: whenever a table
definition reads another pipeline table (`dlt.read("bronze_orders")` /
`STREAM(bronze_orders)` / a plain table reference), an edge is created from
that source table to the reading table. The Pipeline UI renders this as an
interactive graph (Bronze on the left, Gold on the right typically).

**WHY**
- You never manually declare "run Silver after Bronze" — the graph is
  derived purely from *what each table's query reads*, eliminating a whole
  class of orchestration bugs (forgetting a dependency, wrong order).
- The DAG view is your primary **debugging and understanding tool** — click
  any node to see its row counts, expectation results, and update status.

**WHERE ELSE**: Same concept as a dbt DAG (built from `ref()` calls) or an
Airflow DAG (built from explicit `>>` operators) — Lakeflow's version is
unique in being **inferred**, not manually declared.

**Lineage** (a related but distinct concept): Unity Catalog additionally
tracks **column-level and table-level lineage** *automatically* for any
table read/written via Spark on Databricks — this is a **Unity Catalog**
feature (visible in Catalog Explorer's "Lineage" tab), not something the
pipeline itself computes separately; it works for Lakeflow pipeline tables
the same as for any other Spark job's reads/writes, and extends beyond a
single pipeline (e.g. shows a downstream Power BI dashboard or a
non-pipeline notebook that later reads your Gold table).

**HOW — Free Edition**: Fully available — open a pipeline → the **Graph**
tab shows the live DAG; Catalog Explorer → any table → **Lineage** tab
shows upstream/downstream lineage across the whole workspace (not just
this pipeline).

**HOW — Local**: No DAG UI exists locally. You can visualize your manual
dependency chain conceptually (Bronze path → Silver path → Gold path
variables in your script *are* your DAG, just not auto-rendered) — this is
purely theory-only for local practice.

**EDGE CASES**
1. **The DAG is per-pipeline** — a table in Pipeline A reading a table
   written by Pipeline B does **not** show up as one connected DAG in
   either pipeline's Graph tab (each pipeline only visualizes its own
   internal tables); but **Unity Catalog lineage** *does* connect across
   pipelines/jobs/notebooks, because lineage tracking is workspace-wide,
   independent of pipeline boundaries. Exam trap: "which feature shows
   cross-pipeline lineage" → Unity Catalog lineage, not the pipeline Graph
   view.
2. **Circular dependencies are impossible by construction** — since edges
   are derived from read calls and Delta tables can't read themselves
   mid-definition, you cannot accidentally create a cycle; if you need
   genuinely cyclic-looking logic (e.g., iterative graph algorithms),
   that's fundamentally outside what a DAG-based pipeline model can express
   and needs a different architecture (a plain notebook loop, not
   Lakeflow).
3. **A table skipped due to `expect_or_fail`'s failure still shows in the
   DAG** but its downstream nodes will show as **not updated** for that run
   (upstream failure halts propagation) — the DAG graph is static
   (structure), while run status (color-coded per node) is what changes
   per update.

---

## 2. Testing Pipelines

**WHAT**: "Testing" a Lakeflow pipeline spans a few distinct practices:
1. **Development-mode interactive runs** — running the pipeline in
   Development mode against a small sample of data to validate logic
   before scheduling.
2. **Expectations as inline tests** — the data-quality checks *are* a form
   of continuous testing embedded in production runs (Part 2).
3. **Unit-testing transformation logic outside the pipeline** — since
   `@dlt.table`-decorated functions can't run outside a pipeline context,
   the industry-standard pattern is to **factor the actual transformation
   logic into plain, testable functions**, and have the thin `@dlt.table`
   function just call them:
```python
# transformations.py  (plain, unit-testable)
def clean_orders(df):
    return (df
            .filter("order_amount > 0")
            .dropDuplicates(["order_id"]))

# pipeline.py  (thin pipeline wrapper)
import dlt
from transformations import clean_orders

@dlt.table
def silver_orders():
    return clean_orders(dlt.read_stream("bronze_orders"))
```
   Now `clean_orders` can be unit-tested with plain `pytest` + a local
   SparkSession + a small hand-built DataFrame, completely independent of
   the pipeline runtime — this pattern is the **single most important
   testability concept** for the Professional exam's "how do you test DLT
   pipeline code" questions.
4. **Data validation between dev and prod schemas** — running the same
   pipeline against a `dev` target catalog/schema pointed at sample/synthetic
   data before promoting to `prod`.

**WHY**: Because pipeline-decorated functions have side effects tied to the
pipeline runtime (they can't just be called and returned a DataFrame in a
normal Python session the way a plain function can), you must **separate
"what the transformation does" (testable) from "how it's wired into the
pipeline" (not directly testable outside Databricks)**.

**WHERE ELSE**: Exactly the same testability principle as separating
"business logic" from "framework glue code" in any framework (e.g. Flask/
Django route handlers calling into plain service functions that are unit
tested independently of the web framework).

**HOW — Free Edition**: You can iterate quickly using **Development
mode** + a **limited/sample source dataset** (point Bronze at a small
folder subset) to validate logic cheaply within free-tier compute limits,
before running against full data.

**HOW — Local PySpark/Jupyter**: This is exactly where your local PySpark
setup is *most* valuable for this module — write and unit-test
`transformations.py` functions entirely locally with `pytest` +
`pyspark.sql.SparkSession`, then only deploy the thin pipeline-wrapper file
to Databricks. This mirrors real industry CI: unit tests run in CI (fast,
no cluster needed) on the pure-function layer; integration tests run
against an actual Databricks dev pipeline.

**EDGE CASES**
- **Mocking `dlt.read`/`dlt.read_stream` is not straightforward** since
  they only function inside a running pipeline — don't try to unit test
  the decorated function itself; test the function it delegates to.
- **Expectations are not a substitute for unit tests** — they validate
  *data*, not *code logic*; a bug in your transformation could still
  produce data that happens to satisfy all expectations (e.g., wrong
  aggregation math that still yields "amount > 0").

---

## 3. Data-Quality Monitoring in Pipelines (beyond expectations)

**WHAT**: Databricks provides a broader monitoring surface than just
per-run expectation counts:
- **Pipeline Graph UI**: real-time node status (running/succeeded/failed),
  row counts processed per update.
- **Data Quality tab**: trend of expectation pass/fail rates *across
  multiple historical updates* (not just the latest run) — lets you spot a
  quality metric degrading over time, not just a single-run snapshot.
- **Lakehouse Monitoring** (a separate, related Databricks feature — table
  Monitors) can be attached to any Delta table (including pipeline output
  tables) to track statistical drift, null-rate trends, and custom metrics
  over time, independent of the pipeline's own expectations — this is a
  paid/workspace-tier feature in some plans; theoretical awareness is
  enough for the exam ("what's the difference between expectations and
  Lakehouse Monitoring" → expectations are inline, per-row, pipeline-native
  checks; Lakehouse Monitoring is a standalone, statistical, table-level
  monitoring service usable on *any* table, pipeline-produced or not).

**HOW — Free Edition**: Data Quality tab is available; full Lakehouse
Monitoring availability can vary by workspace tier — treat as
theory-only if not available in your Free Edition instance, and note this
explicitly if you hit a feature gate.

---

## 4. The Pipeline Event Log

**WHAT**
Every pipeline update emits structured **events** into an **event log** —
itself a Delta table (queryable with plain SQL), containing one row per
event with columns including (not exhaustive):
```
id, sequence, origin, timestamp, message, level, error, details, event_type
```
Key `event_type` values you should recognize:
- `create_update` — a pipeline update started
- `flow_progress` — per-table/per-flow progress, including the nested
  `data_quality` expectations payload (Part 2)
- `update_progress` — overall update status transitions (QUEUED → RUNNING →
  COMPLETED/FAILED)
- `user_action` — manual actions (e.g. someone clicked "Start")

**WHY**
The event log is the **single source of truth for pipeline observability**
— it's what powers the Graph UI, the Data Quality tab, and is also what you
query directly for custom alerting/dashboards (e.g. "alert me if
`update_progress` shows `FAILED`", or "build a custom Grafana-style
dashboard of expectation trends over 90 days" — something the built-in UI
doesn't offer beyond a fixed lookback).

**WHERE ELSE**: Conceptually equivalent to ADF's **Pipeline Run history +
Activity Run details** you already query via the ADF monitoring
REST API/PowerShell — same idea (structured, queryable run telemetry),
just exposed as a first-class Delta table here instead of a portal-only
UI/REST API.

**HOW — accessing it**
```sql
-- Modern syntax: event_log table-valued function against the pipeline
SELECT event_type, count(*) 
FROM event_log(TABLE(main.bronze.my_pipeline_events))  -- or event_log('<pipeline_id>')
GROUP BY event_type;

-- Filter to failures
SELECT timestamp, message, error
FROM event_log('<pipeline_id>')
WHERE level = 'ERROR'
ORDER BY timestamp DESC;
```
Alternatively, in pipeline **Settings**, you can configure the event log to
publish to a specific catalog.schema table name for easy querying, or use
the `event_log()` SQL table-valued function passing the pipeline ID
directly (no separate publish step required for ad-hoc queries).

**HOW — Free Edition**: Fully queryable via a SQL editor / notebook cell —
no extra setup required beyond having run at least one pipeline update.

**HOW — Local**: No equivalent — theory-only. Locally, the closest parallel
you can build yourself is manually logging structured JSON events from
your batch script to a Delta table (`spark.createDataFrame([...]).write
.format("delta").mode("append").save(log_path)`), which illustrates *why*
having this built-in is valuable, but isn't a real substitute.

**EDGE CASES**
1. **The event log retains history across multiple updates** — this is how
   the Data Quality tab shows trends, not just the latest run; don't assume
   it's wiped between runs.
2. **`details` is a semi-structured/nested JSON-like column** — you must
   `explode`/`from_json`/dot-notation into it to get expectation-level
   detail (as shown in Part 2); a flat `SELECT *` will show it as an
   opaque struct.
3. **Event log is itself a Delta table subject to retention/cost** — for
   very long-running, high-frequency continuous pipelines, the event log
   can grow large; understand it's not "free forever" storage, same
   `VACUUM`/lifecycle considerations apply as any Delta table.
4. **Pipeline failures surface in the event log even when the failure
   originates from an `expect_or_fail` violation** — the `error` field for
   such an event will reference the failed expectation/constraint name,
   letting you build alerting specifically for data-quality-caused failures
   distinct from infrastructure failures (e.g. cluster launch errors).

---

## 5. Hands-On Build Target (practice exercise for this module)

Build, end to end, on Databricks Free Edition:

1. **Bronze**: `bronze_customers_cdc` — a streaming table (Auto Loader)
   reading JSON change-event files (fields: `customer_id`, `name`,
   `region`, `operation` [INSERT/UPDATE/DELETE], `change_timestamp`).
2. **Silver**: `silver_customers` — target of `APPLY CHANGES INTO`, keyed
   on `customer_id`, sequenced by `change_timestamp`, `STORED AS SCD TYPE
   2`. Add an upstream expectation on Bronze: `expect_or_drop
   ("valid_customer_id", "customer_id IS NOT NULL")`.
3. **Gold**: `gold_customers_current` — a materialized view selecting only
   `WHERE __END_AT IS NULL` from `silver_customers` (i.e., the "current"
   view derived from the SCD2 history table) plus `gold_region_counts` — an
   aggregate MV counting current customers per region.
4. Run the pipeline in **Triggered + Development** mode first; inspect the
   **Graph** tab (3-node DAG: Bronze → Silver → 2x Gold), the **Data
   Quality** tab, and query the **event log** for `flow_progress` events.
5. Insert a synthetic UPDATE and DELETE event for an existing
   `customer_id`, re-run, and verify: Silver gains a new historical row
   with the old row's `__END_AT` populated; `gold_customers_current`
   reflects only the latest state.
6. Flip pipeline mode to **Production**, schedule it via a Job on a
   trigger, and confirm the cluster **does not** stay warm between
   scheduled runs (compare to the warm-cluster behavior you saw in
   Development).

---

## 6. Recap of All D5 Subtopics Covered

- Medallion architecture: Bronze/Silver/Gold — definitions, why, naming
  convention, per-layer deep dive, edge cases
- Lakeflow Declarative Pipelines core concepts, source code structure,
  metaprogramming pattern
- Materialized views vs streaming tables — full comparison table, syntax
  (SQL + Python, both `dlt` and newer `pipelines as dp`), `CREATE FLOW`
- `@dlt.table` / `CREATE STREAMING TABLE` / `CREATE MATERIALIZED VIEW`
  syntax in both languages
- Expectations: `expect`, `expect_or_drop`, `expect_or_fail`, SQL
  `CONSTRAINT ... ON VIOLATION`, grouped `expect_all*` variants, NULL
  three-valued-logic edge case, quarantine-table pattern
- Pipeline modes: Triggered vs Continuous
- Development vs Production pipeline settings (separate from
  Triggered/Continuous), environment/catalog promotion pattern
- `APPLY CHANGES INTO` / `apply_changes()` / `create_auto_cdc_flow()` —
  full clause breakdown, `APPLY CHANGES FROM SNAPSHOT`
- SCD Type 1 vs Type 2 — semantics, auto-generated `__START_AT`/`__END_AT`
  columns, delete handling differences
- Pipeline DAG (inferred dependency graph) vs Unity Catalog lineage
  (cross-pipeline, workspace-wide)
- Testing pipelines — the "thin wrapper + pure testable function" pattern,
  pytest + local SparkSession
- Data-quality monitoring beyond expectations — Data Quality tab,
  Lakehouse Monitoring
- Pipeline event log — schema, event types, querying, retention

---

## 7. Practice Questions (no answers — self-check before moving to D6)

1. You define `@dlt.table` with a function that calls `spark.read` (not
   `readStream`). What dataset type results, and why?
2. A `CREATE STREAMING TABLE` reads from a source table that has had rows
   updated (not just appended). What happens by default, and what option
   changes this behavior — and what correctness guarantee do you give up?
3. Write the SQL for a Silver table with three expectations: warn-only on
   `email IS NOT NULL`, drop rows where `order_id IS NULL`, and fail the
   whole update if `order_date IS NULL`.
4. A row has `order_amount = NULL` and an expectation
   `"order_amount > 0"`. Does the row pass or fail? Why?
5. Explain, in your own words, why `expect` alone is insufficient if you
   need to *keep* rejected rows for investigation, and describe the
   pattern you'd use instead.
6. What's the difference between Triggered and Continuous pipeline mode,
   and which would you choose for a pipeline that must refresh a
   dashboard every 30 minutes? Justify with cost reasoning.
7. What's the difference between the Development/Production pipeline
   toggle and the Triggered/Continuous toggle? Are they independent?
8. Write `APPLY CHANGES INTO` syntax for a Type 1 SCD on a `products`
   table keyed by `product_id`, sequenced by `version`, with deletes
   flagged by `op_type = 'D'`.
9. In SCD Type 2, what happens to the target row when a DELETE change
   event arrives — is the row physically removed? Contrast with SCD Type 1.
10. Why can't `APPLY CHANGES INTO`'s target table have a `SELECT` query in
    its `CREATE STREAMING TABLE` declaration?
11. What is `APPLY CHANGES FROM SNAPSHOT` used for, and how does it differ
    from `APPLY CHANGES INTO`?
12. Does the pipeline Graph (DAG) view show dependencies **across**
    separate pipelines? What Databricks feature does show that?
13. Describe the "thin wrapper + pure function" pattern for testing
    pipeline transformation logic, and explain why `@dlt.table` functions
    themselves are hard to unit test directly.
14. Name three `event_type` values you'd expect to find in a pipeline's
    event log, and what each represents.
15. You need to know, over the last 30 days, whether a specific
    expectation's failure rate is trending up. Which Databricks pipeline
    feature answers this directly?

---

### "Ready for D6 if..." checklist
- [ ] You can explain, from memory, WHAT differentiates a streaming table
      from a materialized view, and give one example use case for each.
- [ ] You can write, without looking it up, the SQL and Python syntax for
      a streaming table with all three expectation types.
- [ ] You can explain SCD Type 1 vs Type 2 and write `APPLY CHANGES INTO`
      syntax for both from memory.
- [ ] You understand why `@dlt.table`-decorated functions can't be
      unit-tested directly, and can describe the testable-wrapper pattern.
- [ ] You've run the hands-on build target (Section 5) on Free Edition at
      least once and inspected the Graph, Data Quality tab, and event log.
- [ ] You can articulate, in cost/latency terms, when to choose Triggered
      vs Continuous, and Development vs Production settings.

---

### Progress tracker — MODULE D5 COMPLETE
- [x] Part 0 — Medallion Architecture
- [x] Part 1 — Concepts, Streaming Tables vs Materialized Views, syntax
- [x] Part 2 — Expectations & data quality
- [x] Part 3 — Pipeline modes, dev vs prod settings
- [x] Part 4 — APPLY CHANGES INTO / CDC / SCD1 / SCD2
- [x] Part 5 — DAG, lineage, testing, monitoring, event log (this file)
