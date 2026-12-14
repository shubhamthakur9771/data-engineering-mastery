# D5 · Part 0 — Medallion Architecture (Bronze / Silver / Gold)

> Depth target: beginner-accessible, but written at the level a 1–2 year Data
> Engineer should reason at, and deep enough for the Databricks Certified
> Data Engineer Associate + Professional exams.
> Sequence per subtopic: **WHAT → WHY → WHERE ELSE (industry context) → HOW
> (Databricks Free Edition / local PySpark) → EDGE CASES**.

---

## 1. What is Medallion Architecture?

**WHAT**
Medallion architecture is a **data design pattern** (not a Databricks-only
feature — it's a general lakehouse pattern Databricks popularized) that
organizes data into three progressively-refined layers inside a lakehouse:

| Layer | Nickname | Purpose | Typical format |
|---|---|---|---|
| **Bronze** | Raw / Landing | Raw, unmodified copy of source data, append-only | Delta Lake, schema-on-read friendly |
| **Silver** | Cleansed / Conformed | Validated, deduplicated, conformed, joined, business-key enforced | Delta Lake, enforced schema |
| **Gold** | Curated / Business-level | Aggregated, denormalized, business-metric-ready, feeds BI/ML | Delta Lake, often star-schema or wide tables |

Each layer is a **physical Delta table** (or set of tables), not a
conceptual-only boundary — this is what distinguishes it from a classic
staging→ODS→mart pattern (though it's philosophically the same lineage).

**WHY**
- **Incremental quality improvement**: you never lose the raw truth (Bronze
  is your audit trail / "replay" source), while still giving consumers
  clean, fast, trustworthy data (Gold).
- **Separation of concerns**: ingestion engineers own Bronze, data quality/
  modeling engineers own Silver, analytics engineers/analysts own Gold.
- **Reprocessing without re-extracting**: if Silver logic has a bug, you
  reprocess from Bronze — you don't need to hit the source system (API,
  database) again. This is critical because source systems often have rate
  limits, retention windows, or are simply gone (files deleted, CDC log
  expired).
- **Cost/performance tiering**: Bronze is cheap to write (append-only, no
  transforms), Gold is expensive to compute but cheap to query repeatedly
  (small, aggregated).
- **Governance**: you can apply different access policies per layer — e.g.
  only engineers see Bronze (may contain PII, malformed data), analysts see
  Gold only.

**WHERE ELSE (industry parallels)**
- Classic data warehousing: **Staging → ODS (Operational Data Store) →
  Data Mart** is functionally the same 3-tier idea, just older vocabulary.
- Kimball's dimensional modeling maps loosely to Gold (facts/dimensions).
- In Azure Data Factory (ADF) terms you already know: think of Bronze as
  your **raw zone in ADLS Gen2** (the landing container a Copy Activity
  writes to), Silver as the zone a **Data Flow / Mapping Data Flow**
  cleanses into, and Gold as what a **Synapse / Power BI dataset** reads
  from. The medallion pattern is what DLT/Lakeflow automates *instead of*
  you hand-writing that ADF Data Flow + trigger logic.
- Snowflake calls similar zones RAW / STAGE / ANALYTICS; Fabric calls them
  Bronze/Silver/Gold too (same vocabulary, Databricks-influenced).

**HOW — Databricks Free Edition**
Free Edition gives you serverless SQL warehouses + serverless compute for
notebooks, Unity Catalog, and (with quota limits) Lakeflow Declarative
Pipelines. You can build a full 3-layer pipeline entirely inside Free
Edition using:
```
catalog: workspace (default) or a catalog you create
schema : bronze, silver, gold   (one schema per layer is the most common
                                  industry convention on Databricks)
```
So physical naming convention becomes:
```
main.bronze.orders_raw
main.silver.orders_cleansed
main.gold.orders_daily_summary
```
This **schema-per-layer** pattern (rather than a prefix like
`bronze_orders`) is the Databricks/Unity-Catalog-idiomatic convention and
is what the exam expects you to recognize.

**HOW — Local PySpark/Jupyter**
Locally you don't have Unity Catalog, but you still replicate the pattern
with **paths or a local Hive metastore**:
```python
from pyspark.sql import SparkSession
spark = (SparkSession.builder
         .appName("medallion-local")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())

bronze_path = "/tmp/lakehouse/bronze/orders"
silver_path = "/tmp/lakehouse/silver/orders"
gold_path   = "/tmp/lakehouse/gold/orders_daily"
```
Requires `delta-spark` installed (`pip install delta-spark`) matching your
PySpark version. This is the theory-with-local-example substitute whenever
a later subtopic needs Unity Catalog specifically (Free Edition has UC, so
mostly you're fine — call-outs will say when something is Free-Edition-only
vs needs a paid tier).

**EDGE CASES**
1. **Not every pipeline needs all 3 layers.** Small/simple use cases may
   collapse Silver+Gold. The exam may test "when would you skip a layer" —
   answer: when the transformation from raw→business-ready is trivial and
   there's no reuse benefit to separating cleansing from aggregation.
2. **Bronze is not "no schema."** Bronze should still capture data
   *as-is*, but you typically still enforce a **capture schema** (e.g. all
   columns as strings, or the source schema) plus **metadata columns**
   (`_ingested_at`, `_source_file`, `_ingest_id`) — schema-on-read doesn't
   mean schema-less in Delta.
3. **Silver ≠ one-size-fits-all "clean."** Different consumers may need
   different cleansing rules; sometimes teams create **Silver variants**
   (`silver.orders_dedup`, `silver.orders_validated`) rather than fighting
   over one canonical cleaning logic.
4. **Gold can still be "raw-ish" for ML.** ML feature tables often live at
   a Gold-adjacent layer but are *not* aggregated the way BI Gold tables
   are — some shops add a 4th informal layer ("Platinum" / feature store)
   for this. The Databricks exam sticks to Bronze/Silver/Gold vocabulary
   though — don't invent a 4th layer name on the exam.
5. **Reprocessing Bronze doesn't mean deleting it.** Because Bronze is your
   replay source, you almost never `DELETE`/`UPDATE` Bronze rows — it's
   append-only. Corrections happen downstream in Silver.
6. **Cross-layer joins are an anti-pattern.** Gold tables should not query
   Bronze directly (skipping Silver) except in genuinely simple pass-through
   cases — doing so silently reintroduces data-quality bugs Silver was
   built to catch. On the exam, "Gold reads from Silver, Silver reads from
   Bronze" is the expected lineage direction.
7. **Streaming vs batch per layer.** Bronze is almost always
   streaming/incremental (Auto Loader). Silver is often streaming too.
   Gold is frequently *batch materialized view* because aggregations are
   cheaper to fully/incrementally recompute than to stream. This maps
   directly into the next file's Streaming Table vs Materialized View
   decision.

---

## 2. Bronze Layer — Deep Dive

**WHAT**: Landing zone that stores an unaltered (or lightly-typed) copy of
every record ingested, with full history retained (append-only), tagged
with ingestion metadata.

**WHY**: Guarantees **replayability** (fix a bug in Silver without
re-extracting from source), **auditability** (regulatory/compliance need to
prove what was received and when), and **decoupling** (ingestion team's
schedule/logic is independent from transformation team's).

**WHERE ELSE**: Equivalent to a "raw zone" / "landing zone" in every major
cloud data platform (AWS raw S3 bucket, Azure ADLS raw container, GCP raw
GCS bucket). In ADF, this is the output of your Copy Activity before any
Data Flow touches it.

**HOW (Free Edition / local)**: Typically built with **Auto Loader**
(`cloudFiles` format) reading from cloud storage (or, on Free Edition,
DBFS/Unity Catalog volumes) — covered fully in a different module (D3/D4
ingestion), referenced here because Bronze tables are its usual sink.

```python
# Databricks notebook / DLT source cell
df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .load("/Volumes/main/landing/raw_files/orders/"))

df_bronze = (df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name()))
```
Locally (no cloud storage), simulate with a local directory + `format
("json")`/`format("csv")` batch or `readStream` on a local folder.

**EDGE CASES**
- Bronze should capture **bad/malformed records too** (quarantine columns
  like `_rescued_data` via Auto Loader's `rescuedDataColumn` option) rather
  than dropping them — dropping belongs in Silver via expectations, not in
  Bronze.
- Bronze retention/vacuuming: because Bronze is your audit log, be careful
  running `VACUUM` aggressively on Bronze — it destroys time-travel/replay
  ability beyond the retention window (default 7 days).
- Duplicate ingestion (re-running a batch or replaying a stream) is
  expected/acceptable at Bronze — dedup is a Silver responsibility.

---

## 3. Silver Layer — Deep Dive

**WHAT**: Validated, deduplicated, conformed data with enforced schema and
(often) enforced business keys / constraints. This is where **expectations**
(next file) are most heavily applied.

**WHY**: Downstream consumers (Gold, ML, ad-hoc analysts) need a single
trustworthy version of each entity — Silver is the "single source of truth"
layer.

**WHERE ELSE**: Equivalent to an ODS (Operational Data Store) in classic EDW
design, or a "conformed" zone in data-vault methodology.

**HOW**: Typically implemented as either:
- A **streaming table** reading from the Bronze streaming table
  (row-by-row incremental transforms — casts, dedup via
  `dropDuplicatesWithinWatermark`, filters).
- Uses `APPLY CHANGES INTO` if the source is CDC (see file 04).

**EDGE CASES**
- **Late-arriving data**: Silver must decide a watermarking/lateness
  policy — how long to wait for out-of-order records before considering a
  window "final." Get this wrong and Gold aggregates silently undercount.
- **Schema evolution**: a new column appearing mid-stream in Bronze must be
  explicitly handled in Silver (either auto-merge schema or reject) —
  covered under Auto Loader schema evolution modes in the ingestion module,
  but Silver table definitions need to decide whether to propagate new
  columns.
- **Referential integrity is not enforced by Delta** (no real FKs) — Silver
  is where you enforce it *logically* via expectations
  (`expect("valid_customer", "customer_id IS NOT NULL")`), not via a DB
  constraint.

---

## 4. Gold Layer — Deep Dive

**WHAT**: Business-level, consumption-ready tables — aggregates, KPIs,
star-schema fact/dimension tables, or wide denormalized tables built for a
specific BI dashboard or ML feature use.

**WHY**: Analysts/BI tools should never have to write complex joins/dedup
logic themselves — Gold pre-computes it so dashboards are fast and
consistent across consumers.

**WHERE ELSE**: Equivalent to a Data Mart / Kimball star schema layer, or a
"semantic layer" in BI tools (Power BI dataset, Looker explore).

**HOW**: Usually a **materialized view** (batch-recomputed or incrementally
refreshed) built with SQL aggregations over Silver.

```sql
CREATE OR REFRESH MATERIALIZED VIEW main.gold.orders_daily_summary AS
SELECT order_date, region, SUM(order_amount) AS total_sales, COUNT(*) AS order_count
FROM main.silver.orders_cleansed
GROUP BY order_date, region;
```

**EDGE CASES**
- Gold tables should be named for the **business question they answer**
  (`orders_daily_summary`), not the raw entity — unlike Silver, which is
  named after the entity (`orders_cleansed`).
- Multiple Gold tables commonly derive from the same Silver table for
  different consumers (finance vs marketing) — this is expected, not
  duplication to be "fixed."
- Over-aggregating Gold too early removes the ability to drill down; a
  common mistake is building Gold at too coarse a grain for the actual BI
  requirement — always design Gold grain from the *report's* required grain
  backwards, not from what's easiest to compute.

---

## 5. Naming Convention Summary (industry-standard, used throughout D5)

```
<catalog>.<schema=layer>.<table>
main.bronze.orders_raw
main.silver.orders_cleansed
main.gold.orders_daily_summary

Pipeline object naming (Lakeflow):
pl_<domain>_<layer optional>          e.g. pl_sales_bronze_to_gold
Metadata columns prefixed with underscore: _ingested_at, _source_file, _rescued_data, _is_deleted, _valid_from, _valid_to (SCD2)
```

---

### Progress tracker
- [x] Part 0 — Medallion Architecture (this file)
- [ ] Part 1 — Lakeflow Declarative Pipelines core concepts + syntax
- [ ] Part 2 — Expectations & data quality
- [ ] Part 3 — Pipeline modes, dev vs prod settings
- [ ] Part 4 — APPLY CHANGES INTO (CDC / SCD1 / SCD2)
- [ ] Part 5 — DAG, lineage, testing, monitoring, event log

**Continue with Part 1 next.**
