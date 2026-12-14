# D5 · Part 1 — Lakeflow Declarative Pipelines: Concepts, Materialized Views vs Streaming Tables, Syntax

> Naming note: **Lakeflow Declarative Pipelines (LDP)** is the current
> product name (rebranded 2025 from **Delta Live Tables / DLT**). The
> Python module is still imported as `import dlt` in most current docs and
> exam material, though Databricks is migrating to `from pyspark import
> pipelines as dp`. Both are shown below — **use `dlt` as your primary
> answer for the certification exam** unless told otherwise, since most
> exam questions and the current public docs still use DLT-era syntax.

---

## 1. What is a Declarative Pipeline?

**WHAT**
A Lakeflow Declarative Pipeline is a framework where you **declare** *what*
a table should contain (a SQL query or a DataFrame-returning Python
function), and the pipeline runtime figures out *how* to compute it
incrementally, in the right dependency order, with retries, monitoring,
and data-quality enforcement built in — instead of you writing imperative
`spark.read...write` jobs and manually chaining them with orchestration
(e.g. ADF pipeline dependencies, Airflow DAGs).

**WHY**
- **You stop hand-writing orchestration.** The pipeline engine infers the
  DAG from table references (`dlt.read("bronze_orders")` inside a Silver
  table definition automatically creates a Silver→Bronze dependency edge).
- **Incremental processing is handled for you.** Streaming tables track
  what's already been processed (checkpointing under the hood) so you
  don't write manual watermark/offset logic.
- **Built-in data quality** via expectations (next file) — no separate
  Great Expectations/dbt-test tooling required.
- **Unified batch + streaming** — the same syntax expresses both; you pick
  streaming table vs materialized view depending on the semantics you need,
  not a different framework.

**WHERE ELSE**
- Conceptually similar to **dbt** (declarative SQL models + a DAG resolved
  from `ref()` calls) — but Lakeflow adds native streaming, CDC, and
  expectations that dbt doesn't have natively (dbt relies on plugins/tests).
- Similar to Snowflake **Dynamic Tables** (declarative, auto-refreshing).
- If you're coming from ADF: a Lakeflow pipeline **replaces** what you'd
  build as an ADF pipeline with multiple Data Flow activities chained by
  "success" dependencies — the DAG inference replaces your manual "connect
  activity A's output to activity B's input" wiring.

**HOW — Free Edition**
Free Edition includes **Lakeflow Declarative Pipelines** (serverless, with
usage caps/throttling vs paid workspaces — no dedicated job clusters, so
expect slower/smaller-scale runs, which is fine for learning). Create via:
`Workflows > Pipelines > Create Pipeline`, choose **ETL pipeline**, pick
source code folder/notebook, set catalog+schema, serverless is the default
and typically the only compute option on Free Edition.

**HOW — Local PySpark**
There is **no local Lakeflow/DLT runtime** — DLT/Lakeflow is a managed
Databricks Runtime feature and cannot run in vanilla open-source PySpark.
For local practice, you **simulate the same logic imperatively**:
```python
# Local equivalent of a streaming table + a materialized view
bronze_df = (spark.readStream.format("cloudFiles")...)   # or format("json") batch-simulated
bronze_df.writeStream.format("delta").option("checkpointLocation", cp).start(bronze_path)

silver_df = spark.read.format("delta").load(bronze_path).dropDuplicates(["order_id"])
silver_df.write.format("delta").mode("overwrite").save(silver_path)
```
This won't give you the DAG UI, expectations dashboard, or auto-orchestration
— but it lets you reason about *what* each layer's transformation logic
does, which is the transferable exam knowledge. Theory-only concepts (the
actual pipeline execution engine, its scheduler, its UI) must be understood
conceptually since Free Edition is the only place you can truly run them.

**EDGE CASES**
- A pipeline is defined by **source code files** (notebooks or `.py`/`.sql`
  files) referenced by a **pipeline configuration** — the pipeline itself
  is a distinct object from the notebook; running the notebook cell-by-cell
  manually does **not** run the pipeline the same way (DLT/Lakeflow syntax
  like `@dlt.table` **cannot execute outside a pipeline context** — running
  such a notebook interactively will error or no-op).
- You cannot mix a Lakeflow pipeline's managed tables with manual
  `INSERT/UPDATE/DELETE` from outside the pipeline in most configurations —
  the pipeline owns writes to its target tables (exceptions: `PRIVATE`/
  temporary tables aside, and read-only external access is fine).

---

## 2. Streaming Tables vs Materialized Views — The Core Decision

| Aspect | Streaming Table | Materialized View |
|---|---|---|
| Processing model | Incremental — reads each **new** source row exactly once | Recomputed (fully or incrementally) from current source state |
| Best for | Bronze ingestion, append-only sources, CDC targets | Silver/Gold aggregations, joins, complex business logic |
| Source type | Must read a **streaming source** (`STREAM(...)`, `dlt.read_stream`, Auto Loader, Kafka, another streaming table) | Reads **batch** sources (`dlt.read`, plain table reference) |
| Can it see UPDATE/DELETE on source? | No — streaming sources are append-only by contract (Delta streaming reads only support append unless `skipChangeCommits`/CDF is used) | Yes — recomputation naturally reflects updates/deletes |
| Supports aggregation directly? | Limited (only with watermarks for stateful streaming aggregation) | Yes, natively — this is its main strength |
| Refresh | Continuously processes new micro-batches as they arrive | Refreshed on trigger (full or incremental refresh, computed by the planner) |

**WHY this split exists**: Structured Streaming's execution model
fundamentally assumes append-only, ordered processing for correctness at
scale; materialized views instead lean on Spark's query optimizer to
recompute efficiently. Mixing the two in one physical table type would
force compromises — so Lakeflow exposes two distinct dataset types and lets
you pick per-table.

**WHERE ELSE**: Same trade-off as Kafka Streams (KTable vs KStream) or
Flink (dynamic tables: append-only stream vs changelog/materialized).

**HOW — syntax (SQL)**
```sql
-- Streaming table (Bronze)
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT * FROM STREAM read_files(
  '/Volumes/main/landing/orders/',
  format => 'json'
);

-- Materialized view (Gold)
CREATE OR REFRESH MATERIALIZED VIEW gold_orders_daily
AS SELECT order_date, SUM(amount) AS total_amount
FROM silver_orders
GROUP BY order_date;
```

**HOW — syntax (Python, `dlt` module — exam-primary)**
```python
import dlt
from pyspark.sql import functions as F

@dlt.table(
    name="bronze_orders",
    comment="Raw orders landing table",
    table_properties={"quality": "bronze"}
)
def bronze_orders():
    return (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/main/landing/orders/"))

@dlt.table(
    name="gold_orders_daily",
    comment="Daily order totals",
    table_properties={"quality": "gold"}
)
def gold_orders_daily():
    return (dlt.read("silver_orders")            # batch read -> materialized view semantics
            .groupBy("order_date")
            .agg(F.sum("amount").alias("total_amount")))
```
Note: In the **Python API**, whether a `@dlt.table` becomes a *streaming
table* or *materialized view* is determined by **what the function
returns** — a streaming DataFrame (built via `spark.readStream` /
`dlt.read_stream`) → streaming table; a batch DataFrame (`spark.read` /
`dlt.read`) → materialized view. This is a key exam trap: **the decorator
is the same (`@dlt.table`); the dataset type is inferred from the
DataFrame, not the decorator name.**

**HOW — newer SDP Python syntax (aware-of, not primary)**
```python
from pyspark import pipelines as dp

@dp.table                 # generic
@dp.materialized_view     # explicit MV
@dp.temporary_view        # non-materialized intermediate
```

**EDGE CASES**
1. **`dlt.read` vs `dlt.read_stream`**: using `dlt.read()` on a table that
   is itself a streaming table just reads its *current materialized
   state* as a batch — it does NOT propagate streaming semantics
   downstream. Confusing these two is the single most common exam trap.
2. **You cannot turn a materialized view into a streaming table by just
   swapping the read function** if the underlying source has updates/
   deletes — Structured Streaming will throw `UnsupportedOperationException:
   Detected a data update` unless you allow `ignoreChanges`/`skipChangeCommits`
   (which silently drops correctness guarantees — know this trade-off for
   the exam).
3. **Materialized views cannot be directly written to with DML** (no manual
   `INSERT INTO materialized_view`) — they are fully owned/managed by their
   query definition, same restriction as streaming tables inside a
   pipeline.
4. **Full vs incremental refresh of MVs**: Lakeflow's planner decides
   whether an MV refresh can be incremental (e.g., simple filters/
   aggregations) or must be a full recompute (e.g., non-deterministic
   functions, certain joins). You can force a full refresh manually
   (`REFRESH MATERIALIZED VIEW ... FULL`, or via UI "Full Refresh").
5. **Naming collisions across pipelines**: table names inside a pipeline
   are resolved to the pipeline's configured target schema; the same base
   name can exist in different pipelines' schemas without conflict, but
   `dlt.read("name")` without a full path inside one pipeline always
   resolves to a table *within that same pipeline's dependency graph*, not
   an arbitrary catalog table — for reading a table from *outside* the
   pipeline (foreign table), use the fully qualified 3-level name instead
   of `dlt.read`.
6. **`CREATE FLOW`**: an additional SQL construct that lets you append data
   into an *existing* streaming table from multiple sources (fan-in) — e.g.
   union-like ingestion from two different landing paths into one bronze
   table, without redefining the whole table. Useful for multi-source
   ingestion patterns; know that a streaming table can have more than one
   flow writing to it (`APPEND FLOW` in Python: `@dlt.append_flow`).

---

## 3. Pipeline Source Code Structure

**WHAT**: A pipeline is composed of one or more source files (SQL and/or
Python), each defining one or more datasets. Files are logically merged
into a single dependency graph regardless of language mixing.

**WHY**: Lets teams use SQL for simple declarative transforms and Python
for complex logic (loops generating many similar tables, custom
UDFs/metaprogramming) in the *same* pipeline.

**HOW**: In pipeline settings, you specify a **source code root
folder/path** (or explicit list of notebooks). Common industry convention:
```
/pipelines/<domain>/bronze/*.py
/pipelines/<domain>/silver/*.py
/pipelines/<domain>/gold/*.sql
```

**EDGE CASES**
- Python metaprogramming pattern (common Professional-exam topic): generate
  many similar tables via a loop calling a function that returns a
  `@dlt.table`-decorated function, e.g. looping over a list of source
  tables to create N bronze tables with one code block (avoids
  copy-pasted boilerplate — same spirit as your ADF **metadata-driven
  framework** pattern you already know, just expressed in Python instead of
  a config table + ForEach activity).
```python
tables = ["orders", "customers", "products"]
for t in tables:
    def make_bronze(table_name=t):
        @dlt.table(name=f"bronze_{table_name}")
        def _bronze():
            return spark.readStream.format("cloudFiles")\
                .option("cloudFiles.format", "json")\
                .load(f"/Volumes/main/landing/{table_name}/")
        return _bronze
    make_bronze()
```
  (Closure-capture bug alert: must default-bind `table_name=t` in the inner
  function signature, or every generated table silently reads the *last*
  value of `t` — classic Python late-binding trap, and a realistic exam
  distractor.)

---

### Progress tracker
- [x] Part 0 — Medallion Architecture
- [x] Part 1 — Concepts, Streaming Tables vs Materialized Views, syntax (this file)
- [ ] Part 2 — Expectations & data quality
- [ ] Part 3 — Pipeline modes, dev vs prod settings
- [ ] Part 4 — APPLY CHANGES INTO (CDC / SCD1 / SCD2)
- [ ] Part 5 — DAG, lineage, testing, monitoring, event log

**Continue with Part 2 next.**
