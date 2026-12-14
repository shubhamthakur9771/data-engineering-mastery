# Production PySpark ETL — Complete Beginner-to-Interview Guide

This guide assumes you're running **PySpark locally** (latest PySpark, Java 17/11, `pip install pyspark pytest`). Unlike the previous three guides (Window Functions, Shuffle, Performance), this topic is less about Spark internals and more about **software engineering discipline applied to Spark code** — the difference between a notebook full of cells that "just works once" and a pipeline a team can run, debug, and trust every day in production.

---

## 0. The Core Problem This Guide Solves

A typical beginner ETL script looks like this — everything in one file, no structure:

```python
df = spark.read.csv("/data/raw/orders.csv", header=True)
df2 = df.filter(df.amount > 0)
df3 = df2.groupBy("region").sum("amount")
df3.write.parquet("/data/output/result")
```

This works exactly once, on your machine, with today's file path. It breaks the moment: the file path changes between dev/prod, a column is missing, someone needs to re-run only part of it, two people need to test their changes without stepping on each other, or the job needs to run daily without reprocessing everything from scratch. Everything below is aimed at fixing these failure modes **before** they become 2 AM production incidents.

---

## 1. Modular Pipeline Structure

**Concept:** break a pipeline into distinct, single-responsibility stages — typically **Extract → Transform → Load (ETL)**, or **Extract → Validate → Transform → Validate → Load** in stricter pipelines — each implemented as its own function/module, not one giant script.

```
project_root/
├── src/
│   └── orders_pipeline/
│       ├── __init__.py
│       ├── extract.py       # read from sources
│       ├── transform.py     # business logic
│       ├── load.py          # write to sinks
│       ├── validate.py      # schema + data-quality checks
│       ├── config.py        # configuration loading
│       └── pipeline.py      # orchestrates extract -> validate -> transform -> load
├── tests/
│   ├── test_transform.py
│   └── test_validate.py
├── configs/
│   ├── dev.yaml
│   └── prod.yaml
├── pyproject.toml
└── README.md
```

```python
# extract.py
from pyspark.sql import SparkSession, DataFrame

def read_orders(spark: SparkSession, input_path: str) -> DataFrame:
    return spark.read.option("header", True).schema(ORDERS_SCHEMA).csv(input_path)
```
```python
# transform.py
from pyspark.sql import DataFrame, functions as F

def filter_valid_orders(df: DataFrame) -> DataFrame:
    return df.filter(F.col("amount") > 0)

def aggregate_by_region(df: DataFrame) -> DataFrame:
    return df.groupBy("region").agg(F.sum("amount").alias("total_amount"))
```
```python
# pipeline.py
from . import extract, transform, load, validate

def run(spark, config):
    raw = extract.read_orders(spark, config.input_path)
    validate.check_schema(raw, validate.ORDERS_EXPECTED_SCHEMA)
    clean = transform.filter_valid_orders(raw)
    result = transform.aggregate_by_region(clean)
    validate.check_not_empty(result)
    load.write_result(result, config.output_path)
```

**Why this matters:** each function is independently **testable** (§17), **reusable** across pipelines, and **reviewable** in isolation — a code reviewer can verify `filter_valid_orders` is correct without needing to trace through 200 lines of a monolithic script.

**Edge case:** over-modularizing (one function per single `.filter()` call) adds indirection without benefit — aim for functions that represent a coherent **business step** (e.g., "deduplicate", "enrich with region names"), not a wrapper around every single DataFrame method call.

---

## 2. Reusable Functions

**Concept:** extract logic that's used in multiple places (or *would* naturally generalize) into shared, parameterized functions rather than copy-pasting transformation chains across pipelines.

```python
# common/dedup.py — reusable across many pipelines, not just "orders"
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

def deduplicate_latest(df: DataFrame, key_cols: list[str], order_col: str) -> DataFrame:
    """Keep only the latest row per key, based on order_col descending."""
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )
```
```python
# usable identically for orders, customers, events, etc.
deduplicate_latest(orders_df, key_cols=["order_id"], order_col="updated_at")
deduplicate_latest(customers_df, key_cols=["customer_id"], order_col="last_modified")
```

**Production guidance:**
- A function is a good candidate for extraction once you've written the same (or near-same) logic **twice** — the classic "rule of three" is reasonable, but for well-known ETL patterns (dedup, SCD merge, schema validation), extract on first use since they're well-understood, reusable patterns.
- Keep reusable functions **pure** where possible — take a DataFrame in, return a DataFrame out, no hidden reads/writes or global state — this is what makes them independently testable (§17) and composable.

**Edge case:** be careful with functions that have **side effects disguised as transformations** — e.g., a "reusable" function that both transforms *and* writes to a table. This breaks composability (you can't chain it into another pipeline step) and testability (every test now needs write access to a real sink). Separate pure transforms from I/O (§1's extract/load split).

---

## 3. Classes Where Appropriate

**Concept:** most PySpark transformation logic is best expressed as **plain functions** (stateless, DataFrame-in/DataFrame-out) — but classes earn their place when you need to **bundle configuration/state with behavior**, model a multi-step process with shared context, or provide a clean interface for something genuinely stateful (a pipeline orchestrator, a connection/session wrapper, a validator with configurable rules).

```python
# When a class IS appropriate: bundling config + multiple related operations
class OrdersPipeline:
    def __init__(self, spark: SparkSession, config: "PipelineConfig"):
        self.spark = spark
        self.config = config

    def extract(self) -> DataFrame:
        return self.spark.read.option("header", True).csv(self.config.input_path)

    def transform(self, df: DataFrame) -> DataFrame:
        return df.filter(F.col("amount") > 0).groupBy("region").sum("amount")

    def load(self, df: DataFrame) -> None:
        df.write.mode(self.config.write_mode).parquet(self.config.output_path)

    def run(self) -> None:
        raw = self.extract()
        result = self.transform(raw)
        self.load(result)
```

```python
# When a class is NOT appropriate: a single stateless transform (just use a function)
class AmountFilter:            # unnecessary — adds ceremony with no benefit
    def apply(self, df):
        return df.filter(F.col("amount") > 0)

def filter_by_amount(df):      # simpler, equally testable, no instantiation needed
    return df.filter(F.col("amount") > 0)
```

**Rule of thumb (commonly asked in interviews):** *"Use functions for transformations, classes for orchestration/configuration/stateful components."* A class wrapping a single stateless method is usually a sign the class isn't needed.

**Edge case — DataFrames should never be stored as instance state across method calls in a way that hides the transformation chain:** e.g., `self.df = self.df.filter(...)` mutating internal state across many methods makes the class hard to test (you must instantiate and call methods in exact order) and hides the actual logical plan from the reader. Prefer explicit DataFrame passing between methods (as in `OrdersPipeline` above) over implicit `self.df` mutation.

---

## 4. Configuration

**Concept:** never hardcode paths, table names, thresholds, or environment-specific values directly in transformation code — externalize them into configuration files/objects, loaded based on the environment the job runs in.

```yaml
# configs/dev.yaml
input_path: "/tmp/dev_data/orders.csv"
output_path: "/tmp/dev_output/orders_summary"
write_mode: "overwrite"
min_valid_amount: 0
shuffle_partitions: 8
```
```yaml
# configs/prod.yaml
input_path: "s3://company-data-prod/raw/orders/"
output_path: "s3://company-data-prod/curated/orders_summary/"
write_mode: "append"
min_valid_amount: 0
shuffle_partitions: 400
```
```python
# config.py
from dataclasses import dataclass
import yaml

@dataclass
class PipelineConfig:
    input_path: str
    output_path: str
    write_mode: str
    min_valid_amount: int
    shuffle_partitions: int

def load_config(env: str) -> PipelineConfig:
    with open(f"configs/{env}.yaml") as f:
        raw = yaml.safe_load(f)
    return PipelineConfig(**raw)
```
```python
config = load_config(env="prod")   # env comes from a CLI arg / env var, not hardcoded
spark.conf.set("spark.sql.shuffle.partitions", config.shuffle_partitions)
```

**Production guidance:**
- Use a typed config object (`dataclass`, `pydantic` model) rather than a raw dict — typos in config keys become import-time/load-time errors instead of silent `None`s discovered mid-run.
- Never commit **secrets** (DB passwords, API keys) into config YAML files in source control — use a secrets manager (§18.3) or environment variables injected at runtime.

**Edge case:** config **validation** matters as much as config loading — a missing or malformed `prod.yaml` key should fail **fast, at startup**, with a clear error, not three transformations deep into the pipeline when the `None` value finally causes a cryptic `AttributeError`.

---

## 5. Parameters

**Concept:** pipelines should accept **runtime parameters** (not just static config) for things that legitimately change per-run — a processing date, a specific partition to reprocess, a dry-run flag — typically via CLI arguments or a job-scheduler's parameter-passing mechanism.

```python
# main.py
import argparse
from datetime import date

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "staging", "prod"])
    parser.add_argument("--run-date", type=date.fromisoformat, default=date.today())
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    config = load_config(args.env)
    pipeline = OrdersPipeline(spark, config)
    if args.dry_run:
        pipeline.extract().printSchema()   # inspect without writing
    else:
        pipeline.run(run_date=args.run_date)
```

**Distinguish config vs. parameters:** config = "where things live / how the environment is set up" (changes rarely, per-environment). Parameters = "what to do this specific run" (changes every invocation — the date to process, whether to backfill, etc.). Conflating the two (e.g., hardcoding `run_date` into a YAML config file that then needs manual editing before every run) is a common anti-pattern.

**Edge case:** a `--run-date` parameter that defaults to `date.today()` is convenient for manual runs but **dangerous for scheduled/orchestrated runs** — if the orchestrator (Airflow, Databricks Workflows) doesn't explicitly pass the intended logical date, a retried job at 1 AM the next day could silently process the wrong date. Always have the orchestrator pass the date explicitly; treat "default to today" as a local-dev convenience only.

---

## 6. Logging

**Concept:** use Python's standard `logging` module (or a structured-logging library) instead of scattering `print()` statements — logs need levels (INFO/WARNING/ERROR), timestamps, and the ability to be routed to centralized log aggregation in production, none of which `print()` gives you.

```python
import logging

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s"
)

def run(spark, config):
    logger.info("Starting orders pipeline for env=%s", config.env if hasattr(config, "env") else "unknown")
    raw = extract.read_orders(spark, config.input_path)
    row_count = raw.count()
    logger.info("Extracted %d raw rows from %s", row_count, config.input_path)

    if row_count == 0:
        logger.warning("No rows extracted — check upstream source: %s", config.input_path)

    try:
        result = transform.aggregate_by_region(raw)
        result.write.mode(config.write_mode).parquet(config.output_path)
        logger.info("Successfully wrote result to %s", config.output_path)
    except Exception:
        logger.exception("Pipeline failed during transform/load stage")
        raise
```

**Production guidance:**
- **Log at stage boundaries**: start/end of extract, transform, load — with row counts, so you can see exactly where a pipeline "lost" data or slowed down, just from log output, without re-running.
- **Avoid excessive `.count()` calls purely for logging** — `.count()` is a full action (triggers computation, can be expensive on large data); logging row counts at every single intermediate step in a hot production path can meaningfully slow the job. Log counts at meaningful checkpoints, not after every `.filter()`.
- Use `logger.exception(...)` (not `logger.error(...)`) inside an `except` block — it automatically includes the traceback, critical for debugging failures after the fact from log aggregation tools.

**Edge case:** logging statements placed **inside functions that run on executors** (e.g., inside a UDF, or inside `.foreach()`/`.mapPartitions()`) write to **executor logs**, not the driver's log stream — these are much harder to access centrally (scattered across worker nodes) and won't show up in the same place as your driver-side pipeline logs. Prefer aggregate-then-log-once-on-driver patterns over per-row/per-partition logging where possible.

---

## 7. Error Handling

**Concept:** distinguish between errors that should **stop the pipeline** (bad input schema, unreachable source, critical data-quality failure) and errors that should be **caught, logged, and handled gracefully** (a single malformed record among millions, an optional enrichment source being temporarily unavailable).

```python
class SchemaValidationError(Exception):
    """Raised when input data doesn't match the expected contract."""

class DataQualityError(Exception):
    """Raised when data-quality checks fail past acceptable thresholds."""

def run(spark, config):
    try:
        raw = extract.read_orders(spark, config.input_path)
    except AnalysisException as e:
        logger.error("Failed to read input at %s: %s", config.input_path, e)
        raise  # fail fast — no point continuing without input data

    validate.check_schema(raw, EXPECTED_SCHEMA)   # raises SchemaValidationError internally if mismatched

    null_rate = raw.filter(F.col("amount").isNull()).count() / raw.count()
    if null_rate > 0.05:
        raise DataQualityError(f"amount null rate {null_rate:.2%} exceeds 5% threshold")
    elif null_rate > 0:
        logger.warning("amount null rate %.2%% within tolerance, proceeding", null_rate * 100)

    clean = raw.filter(F.col("amount").isNotNull())
    # continue pipeline...
```

**Production guidance:**
- **Fail fast on structural problems** (missing input, wrong schema) — don't let a pipeline limp along processing garbage data that produces a plausible-looking but wrong result; a loud failure is far cheaper than silent bad data reaching downstream consumers/dashboards.
- **Define custom exception types** (`SchemaValidationError`, `DataQualityError`) rather than raising generic `Exception`/`ValueError` everywhere — this lets calling code (and orchestrators) distinguish failure *categories* and react differently (e.g., page an on-call engineer for a data-quality failure but auto-retry a transient network error).
- **Don't swallow exceptions silently** — a bare `except: pass` around a critical step hides failures until someone notices missing/stale data days later, which is far worse than a loud, immediate failure.

**Edge case — errors inside UDFs:** an exception raised inside a Python UDF running on an executor will surface as a `PythonException` wrapped inside a `SparkException` on the driver, often with a large, noisy Py4J stack trace. Catch and re-raise with a clearer message inside the UDF itself when possible, or validate/filter problematic rows **before** they reach the UDF, rather than relying on the UDF to fail gracefully mid-execution.

**Edge case — partial failure in multi-output pipelines:** if a pipeline writes to multiple sinks (e.g., a Delta table + a downstream notification), and the second write fails after the first succeeds, you can end up in an inconsistent state. Design for this explicitly — e.g., write to a staging location first, and only "commit" (rename/publish) after **all** outputs succeed, or make each output idempotent (§14) so a retry after partial failure is safe.

---

## 8. Validation & Schema Validation

**Concept:** verify that input data actually matches the **contract** your pipeline expects — column names, types, nullability — *before* running expensive transformations on it, so a schema drift upstream produces a clear, immediate error instead of a confusing downstream failure or (worse) silently wrong output.

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

ORDERS_EXPECTED_SCHEMA = StructType([
    StructField("order_id", IntegerType(), nullable=False),
    StructField("customer", StringType(), nullable=False),
    StructField("region", StringType(), nullable=True),
    StructField("amount", IntegerType(), nullable=False),
    StructField("order_date", DateType(), nullable=False),
])

def check_schema(df: DataFrame, expected: StructType) -> None:
    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected.fields}

    missing = set(expected_fields) - set(actual_fields)
    if missing:
        raise SchemaValidationError(f"Missing required columns: {missing}")

    type_mismatches = {
        name: (actual_fields[name], expected_fields[name])
        for name in expected_fields
        if name in actual_fields and actual_fields[name] != expected_fields[name]
    }
    if type_mismatches:
        raise SchemaValidationError(f"Column type mismatches: {type_mismatches}")
```

**Enforcing schema at read time (fail even earlier):**
```python
# Instead of inferring schema and validating after, enforce it during read:
df = spark.read.schema(ORDERS_EXPECTED_SCHEMA).option("mode", "FAILFAST").csv(input_path)
# mode="FAILFAST" throws immediately on any row that doesn't parse to the given schema,
# instead of silently inserting NULLs (the default "PERMISSIVE" mode's behavior)
```

**`spark.read`'s three parse modes (a very common interview question):**
| Mode | Behavior on malformed record |
|---|---|
| `PERMISSIVE` (default) | Sets unparsable fields to `null`, keeps the row; puts raw malformed content in a `_corrupt_record` column if you include it in the schema |
| `DROPMALFORMED` | Silently drops the entire malformed row |
| `FAILFAST` | Throws an exception immediately on the first malformed row |

**Edge case:** `PERMISSIVE` mode (the default!) silently converting a malformed field to `null` is a very common source of **silent data-quality bugs** — a pipeline can run "successfully" for months while quietly dropping/nulling bad records, and nobody notices until an aggregate looks wrong. Production pipelines reading from less-trusted sources should almost always use an explicit schema + `FAILFAST` (or `DROPMALFORMED` with row-count monitoring) rather than relying on default inference + permissive parsing.

**Edge case — schema evolution:** upstream sources add/rename/reorder columns over time. Decide explicitly: should the pipeline fail on an unexpected *extra* column (strict contract) or ignore it (lenient contract)? `check_schema` above only checks for *missing* expected columns and type mismatches — extra unexpected columns pass through silently. Make this a deliberate design choice, not an accident.

---

## 9. Data-Quality Checks

**Concept:** beyond schema (structure), verify the **content** of the data meets business expectations — non-null rates, value ranges, referential integrity, row-count sanity, uniqueness constraints — typically run as an explicit validation stage between extract and load.

```python
from dataclasses import dataclass

@dataclass
class DQCheckResult:
    check_name: str
    passed: bool
    details: str

def run_data_quality_checks(df: DataFrame) -> list[DQCheckResult]:
    results = []

    total = df.count()
    results.append(DQCheckResult("row_count_positive", total > 0, f"total={total}"))

    null_amounts = df.filter(F.col("amount").isNull()).count()
    null_rate = null_amounts / total if total else 1.0
    results.append(DQCheckResult("amount_null_rate_under_5pct", null_rate < 0.05, f"null_rate={null_rate:.2%}"))

    negative_amounts = df.filter(F.col("amount") < 0).count()
    results.append(DQCheckResult("no_negative_amounts", negative_amounts == 0, f"negative_count={negative_amounts}"))

    dup_ids = df.groupBy("order_id").count().filter(F.col("count") > 1).count()
    results.append(DQCheckResult("order_id_unique", dup_ids == 0, f"duplicate_ids={dup_ids}"))

    return results

def enforce_checks(results: list[DQCheckResult]) -> None:
    failures = [r for r in results if not r.passed]
    for r in results:
        (logger.info if r.passed else logger.error)("[DQ] %s: %s (%s)", r.check_name, r.passed, r.details)
    if failures:
        raise DataQualityError(f"{len(failures)} data quality check(s) failed: {[f.check_name for f in failures]}")
```

**Production guidance:**
- Separate **hard failures** (stop the pipeline: schema mismatch, zero rows, primary key not unique) from **soft warnings** (log but proceed: null rate slightly elevated but under a hard threshold) — encode this distinction explicitly (as above), don't make every single check a pipeline-killer or every check a silent log line.
- Run DQ checks on a **sample or via efficient aggregate queries**, not row-by-row Python loops — the checks above use Spark's own `.count()`/`.filter()`/`.groupBy()`, staying fully distributed.

**Edge case:** DQ checks that call `.count()` multiple times each re-trigger computation of the full upstream lineage unless the DataFrame is cached first (§11 in the Performance guide) — for a DQ suite with 5–10 checks, cache the DataFrame being checked to avoid recomputing the same upstream transforms 5–10 times.
```python
checked_df = df.cache()
results = run_data_quality_checks(checked_df)
checked_df.unpersist()
```

---

## 10. Input/Output Contracts

**Concept:** treat the **schema and semantics of data crossing a pipeline boundary** (what comes in, what goes out) as a formal, documented, enforced contract between teams/systems — not an implicit assumption that happens to work today.

```python
# contracts.py — the single source of truth for what this pipeline expects and produces
"""
INPUT CONTRACT: orders_raw
  - Source: s3://company-data/raw/orders/
  - Format: CSV, comma-delimited, header row present
  - Schema: order_id (int, required, unique), customer (string, required),
            region (string, nullable), amount (int, required, >= 0),
            order_date (date, required)
  - Update cadence: daily, new file per date partition
  - Upstream owner: Sales Systems Team

OUTPUT CONTRACT: orders_summary
  - Sink: Delta table company_catalog.curated.orders_summary
  - Schema: region (string), total_amount (long), order_count (long), report_date (date)
  - Update cadence: daily, one row per (region, report_date), idempotent overwrite-by-partition
  - Downstream consumers: BI dashboard team, Finance reporting
"""
```
Formalized as code (not just a docstring) using the schema validation from §8, ideally versioned in source control so contract changes go through code review just like any other code change.

**Production guidance:**
- A **breaking contract change** (removing/renaming a column, changing a type, changing update cadence) should be communicated to downstream consumers **before** deployment, ideally with a deprecation window — treat pipeline output schemas with the same discipline as a public API.
- Where possible, **enforce the output contract programmatically** too (not just the input): validate your own pipeline's output schema before writing, catching an accidental unintended schema change in your own transformation code before it reaches consumers.

**Edge case:** contracts that exist only as a wiki page or a Slack message from two years ago are **not contracts** — they're folklore. If the schema check code (§8) isn't the actual enforcement mechanism, the "contract" isn't real; documentation and code must stay in sync, and ideally the code *is* the documentation (self-documenting schema objects).

---

## 11. Incremental Processing

**Concept:** most production pipelines shouldn't reprocess the **entire** history of a dataset on every run — instead, process only new/changed data since the last successful run, dramatically reducing runtime and cost as data volume grows over time.

```python
def get_last_processed_date(spark, checkpoint_table: str) -> date:
    result = spark.sql(f"SELECT MAX(processed_date) as last_date FROM {checkpoint_table}").collect()
    return result[0]["last_date"] if result and result[0]["last_date"] else date(1970, 1, 1)

def run_incremental(spark, config):
    last_date = get_last_processed_date(spark, config.checkpoint_table)
    logger.info("Processing orders since %s", last_date)

    new_orders = spark.read.parquet(config.input_path) \
        .filter(F.col("order_date") > last_date)

    if new_orders.rdd.isEmpty():
        logger.info("No new data since %s, skipping run", last_date)
        return

    result = transform.aggregate_by_region(new_orders)
    result.write.mode("append").saveAsTable(config.output_table)

    max_date_processed = new_orders.agg(F.max("order_date")).collect()[0][0]
    spark.sql(f"INSERT INTO {config.checkpoint_table} VALUES ('{max_date_processed}')")
```

**Common incremental strategies:**
- **Date/watermark-based**: filter source data by a "last processed" timestamp/date, as above — simplest, works when source has a reliable event/modified timestamp.
- **CDC (Change Data Capture)**: consume an explicit change log (insert/update/delete records) from the source system, apply via `MERGE INTO` (§14) rather than re-filtering a full table scan.
- **File-arrival based**: process only newly-arrived files in a directory since the last run (tracked via a manifest/checkpoint of already-processed file names).

**Edge case — late-arriving data:** if a row with `order_date = yesterday` arrives *today* (common with distributed source systems, retries, clock skew), a naive `order_date > last_processed_date` filter will **permanently miss it** — the watermark already moved past yesterday. Production pipelines typically process a **trailing window with overlap** (e.g., reprocess the last 3 days every run, using idempotent writes to safely overwrite) rather than a strict greater-than filter on a single moving watermark.

**Edge case — checkpoint update must be atomic with the actual write**, or a failure between writing data and updating the checkpoint causes either reprocessing (checkpoint not updated, safe if writes are idempotent) or **data loss** (checkpoint updated but write failed — the next run thinks that data was already processed). Always update the checkpoint **after** confirming the write succeeded, never before or in a separate uncoordinated transaction.

---

## 12. Idempotency

**Concept:** running the same pipeline run **twice** (whether due to a manual retry, an orchestrator auto-retry after a transient failure, or a scheduling double-trigger) should produce the **same final state**, not duplicated or corrupted data.

```python
# NOT idempotent — running twice for the same date doubles the data
result.write.mode("append").saveAsTable("orders_summary")

# Idempotent — overwrite only the specific partition being processed, safe to re-run
result.write.mode("overwrite") \
    .option("partitionOverwriteMode", "dynamic") \
    .partitionBy("report_date") \
    .saveAsTable("orders_summary")
```
```python
# Idempotent via explicit delete-then-insert (works on non-Delta sinks too)
spark.sql(f"DELETE FROM orders_summary WHERE report_date = '{run_date}'")
result.write.mode("append").saveAsTable("orders_summary")
```
```python
# Idempotent via Delta MERGE (the most robust pattern for keyed upserts)
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "orders_summary")
target.alias("t").merge(
    result.alias("s"),
    "t.region = s.region AND t.report_date = s.report_date"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
```

**Why plain `mode("append")` is dangerous by default:** it's the most common idempotency bug in production PySpark — a retried job silently doubles (or triples) the affected rows, and since the job "succeeded" both times, nothing looks wrong until someone notices totals are inflated.

**Production guidance:**
- Prefer **overwrite-by-partition** (`dynamic` partition overwrite mode) or **MERGE-based upserts** over plain `append` for any pipeline that might legitimately be re-run for the same logical period.
- Design the **unit of idempotency** deliberately — usually "one logical run = one date partition" — so a retry's `DELETE`/`overwrite` scope exactly matches what that run is responsible for, without touching other partitions/dates.

**Edge case:** `partitionOverwriteMode="dynamic"` (as opposed to the default `"static"`) is required to overwrite **only the partitions present in the new DataFrame**, not the entire table — using the default static mode with `mode("overwrite")` on a partitioned table **deletes the whole table** and replaces it with only the current run's (partial) data, a common and severe production data-loss bug.

---

## 13. Checkpoint/Restart Concepts

**Concept:** for long-running or multi-stage pipelines, persist enough state that a failed run can **resume from where it left off** rather than restarting the entire pipeline from scratch — critical for expensive, multi-hour jobs where a failure near the end shouldn't mean redoing everything.

**Two distinct meanings of "checkpoint" in Spark (commonly confused in interviews):**

1. **Spark's `DataFrame.checkpoint()`** — truncates the **logical lineage** by writing the DataFrame to reliable storage (HDFS/S3/DBFS) and reading it back, so subsequent operations build a fresh, short lineage instead of an ever-growing chain. Used to prevent extremely long lineages (common in iterative algorithms, e.g., many chained window/join operations) from causing stack-overflow-like planning issues or excessive recomputation on failure.
```python
spark.sparkContext.setCheckpointDir("/tmp/spark_checkpoints")
long_lineage_df = long_lineage_df.checkpoint()   # eager by default; use .checkpoint(eager=False) to defer
```
   **Edge case:** `checkpoint()` (unlike `cache()`) **breaks lineage entirely** — if the checkpointed data is lost (e.g., checkpoint directory cleaned up) and you try to recompute from it, Spark **cannot** fall back to the original source lineage the way it can with a lost cache; treat the checkpoint directory as a required durable dependency, not a convenience cache.

2. **Structured Streaming checkpointing** — persists processed-offset state so a restarted streaming query resumes exactly where it left off, without reprocessing or dropping records.
```python
query = streaming_df.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/tmp/checkpoints/orders_stream") \
    .outputMode("append") \
    .start("/tmp/output/orders_stream")
```
   **Edge case:** changing the streaming query's logic (e.g., adding/removing a `filter`, changing a `groupBy` key) after a checkpoint already exists can be **incompatible** with the existing checkpoint state, causing the restarted query to fail outright rather than silently doing the wrong thing (Spark validates certain state-schema compatibility) — plan for checkpoint migration/reset as part of any streaming query logic change.

**Batch pipeline "checkpoint/restart" (the more general production pattern, distinct from Spark's specific API):** track **pipeline stage completion** explicitly (e.g., a status table: `extract: done`, `transform: done`, `load: failed`), so a restart can skip already-completed stages rather than blindly rerunning from stage one.
```python
def run_with_restart(spark, config, run_id):
    status = get_run_status(spark, run_id)   # reads a tracking table

    if status.get("extract") != "done":
        raw = extract.read_orders(spark, config.input_path)
        raw.write.mode("overwrite").parquet(f"/tmp/staging/{run_id}/raw")
        mark_stage_done(run_id, "extract")
    else:
        raw = spark.read.parquet(f"/tmp/staging/{run_id}/raw")   # reuse prior stage's output

    if status.get("load") != "done":
        result = transform.aggregate_by_region(raw)
        load.write_result(result, config.output_path)
        mark_stage_done(run_id, "load")
```

**Edge case:** staged intermediate outputs (like `/tmp/staging/{run_id}/raw` above) need their own cleanup/retention policy — accumulating staging data for every run_id indefinitely silently fills up storage; typically cleaned up after the run fully succeeds or after a retention window for failed runs under investigation.

---

## 14. Environment-Specific Config

Builds on §4 — the specific discipline of ensuring **the same pipeline code** runs correctly and safely across dev, staging, and prod without code changes, only config changes.

```python
# NEVER do this:
if os.environ.get("ENV") == "prod":
    df.write.saveAsTable("prod_catalog.orders_summary")
else:
    df.write.saveAsTable("dev_catalog.orders_summary")
# scattering environment branches through business logic is fragile and hard to test
```
```python
# DO this instead — environment only ever affects config loading, never business logic:
config = load_config(env=args.env)   # env branching happens ONCE, at config load time
df.write.saveAsTable(config.output_table)   # transform/load code has zero awareness of "prod" vs "dev"
```

**Production guidance:**
- **Business logic (transform functions) should be 100% environment-agnostic** — the only thing that differs between dev and prod is *which data* (paths/tables) and *how much resource* (shuffle partitions, cluster size) is configured, never the actual transformation rules.
- Use **separate physical storage/catalogs per environment** (not just different paths within the same bucket/catalog) where possible, so a dev pipeline bug literally cannot write to/delete prod data due to a config typo — the strongest possible safety net.

**Edge case:** a common near-miss: dev and prod configs differing only in the last path segment (`s3://bucket/dev/orders` vs `s3://bucket/prod/orders`) — a single misplaced config value or an accidental default can point dev traffic at the prod path. Prefer separate buckets/catalogs/accounts for prod when feasible, and add automated checks that flag a "prod" write target being used with a "dev"-flagged run, or vice versa.

---

## 15. Testing Strategy

**Concept:** a testing pyramid adapted for Spark pipelines — most tests should be **fast, small unit tests** of pure transformation functions using small in-memory DataFrames; fewer, slower **integration tests** verify actual read/write against real (or realistic local) data sources; very few **end-to-end tests** run the full pipeline against a representative dataset.

```
                    ▲
                   / \      End-to-end (few): full pipeline, real-ish data, slow
                  /   \
                 /-----\    Integration (some): actual I/O, real file formats/tables
                /       \
               /---------\  Unit tests (many): pure transform functions, tiny in-memory DFs, fast
              /___________\
```

**Production guidance:**
- Unit tests should run in **seconds**, using tiny (2–10 row) hand-crafted DataFrames — if your "unit test" reads a 500MB fixture file, it's actually an integration test.
- Mock/stub external I/O (file paths, table names) in unit tests — test transformation **logic**, not Spark's/the filesystem's ability to read a file (that's what integration tests verify).
- Test **edge cases explicitly**: empty DataFrame input, all-null column, single row, duplicate keys, exactly-at-threshold values (e.g., `amount == 0` for a `filter(amount > 0)` transform) — these are exactly the cases that slip through manual "looks right" eyeballing.

---

## 16. Unit Testing DataFrames

```python
# tests/test_transform.py
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from orders_pipeline.transform import filter_valid_orders, aggregate_by_region

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("tests") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

def test_filter_valid_orders_removes_non_positive_amounts(spark):
    input_df = spark.createDataFrame(
        [(1, 100), (2, -50), (3, 0), (4, 200)],
        ["order_id", "amount"]
    )
    result = filter_valid_orders(input_df)
    result_ids = sorted(row["order_id"] for row in result.collect())
    assert result_ids == [1, 4]

def test_filter_valid_orders_handles_empty_dataframe(spark):
    input_df = spark.createDataFrame([], "order_id INT, amount INT")
    result = filter_valid_orders(input_df)
    assert result.count() == 0

def test_aggregate_by_region_sums_correctly(spark):
    input_df = spark.createDataFrame(
        [("East", 100), ("East", 50), ("West", 200)],
        ["region", "amount"]
    )
    result = aggregate_by_region(input_df).collect()
    result_dict = {row["region"]: row["total_amount"] for row in result}
    assert result_dict == {"East": 150, "West": 200}

def test_aggregate_by_region_handles_null_region(spark):
    input_df = spark.createDataFrame(
        [(None, 100), ("East", 50)],
        ["region", "amount"]
    )
    result = aggregate_by_region(input_df)
    # explicit check: does a NULL region get its own group, or get dropped/coalesced?
    # this test forces the author to make and document that decision
    assert result.filter(F.col("region").isNull()).count() == 1
```

**Key testing practices:**
- **Session-scoped `SparkSession` fixture** (`scope="session"`) — creating a new `SparkSession` per test is slow (JVM startup cost); share one session across the test file/suite.
- **Compare data, not `DataFrame.equals`** — PySpark DataFrames don't have a built-in deep-equality method; either `.collect()` and compare Python lists/dicts (fine for small test data), or use a library like `chispa` (`assert_df_equality`) for clearer diff output on mismatches.
- **Test schema, not just values**, when a transform's output schema matters downstream:
```python
def test_aggregate_by_region_output_schema(spark):
    input_df = spark.createDataFrame([("East", 100)], ["region", "amount"])
    result = aggregate_by_region(input_df)
    assert result.schema["total_amount"].dataType.typeName() in ("long", "integer")
```
- **Use `chispa`** (`pip install chispa`) for cleaner assertions and readable diffs on failure:
```python
from chispa.dataframe_comparer import assert_df_equality

def test_with_chispa(spark):
    result = aggregate_by_region(spark.createDataFrame([("East", 100)], ["region", "amount"]))
    expected = spark.createDataFrame([("East", 100)], ["region", "total_amount"])
    assert_df_equality(result, expected, ignore_row_order=True)
```

**Edge case:** **row order is not guaranteed** in distributed Spark output — a naive `result.collect() == expected_list` test can flake depending on partition/task scheduling. Either sort before comparing, compare as sets/dicts keyed by a unique column, or use `assert_df_equality(..., ignore_row_order=True)`.

**Edge case:** tests that depend on `spark.sql.shuffle.partitions` defaulting to 200 will be needlessly slow (200 tiny tasks for a 4-row test DataFrame) — always set a small shuffle-partition count (e.g., 2) in the test `SparkSession` config, as shown above.

---

## 17. Basic Packaging / Project Structure

```
orders_pipeline/
├── pyproject.toml
├── README.md
├── src/
│   └── orders_pipeline/
│       ├── __init__.py
│       ├── extract.py
│       ├── transform.py
│       ├── load.py
│       ├── validate.py
│       ├── config.py
│       └── pipeline.py
├── tests/
│   ├── conftest.py          # shared pytest fixtures (e.g., the spark fixture)
│   ├── test_extract.py
│   ├── test_transform.py
│   └── test_validate.py
├── configs/
│   ├── dev.yaml
│   ├── staging.yaml
│   └── prod.yaml
└── main.py                   # thin CLI entrypoint, parses args, calls pipeline.run()
```
```toml
# pyproject.toml
[project]
name = "orders-pipeline"
version = "0.1.0"
dependencies = [
    "pyspark>=3.5.0",
    "pyyaml>=6.0",
]

[project.optional-dependencies]
dev = ["pytest>=7.0", "chispa>=0.9", "black", "ruff"]

[tool.pytest.ini_options]
testpaths = ["tests"]
```

**Production guidance:**
- **`src/` layout** (as above) rather than a flat layout avoids accidentally importing from the working directory instead of the installed package — a subtle bug source when running tests vs. running the actual deployed package.
- **`main.py`/CLI entrypoint stays thin** — argument parsing and wiring only; all real logic lives in importable, testable modules under `src/`. A common anti-pattern is putting the actual pipeline logic inside `if __name__ == "__main__":`, making it untestable without literally invoking the script as a subprocess.
- Pin PySpark's version (or at least a compatible range) in `pyproject.toml`/`requirements.txt` matching your target cluster's Spark version — a local dev environment on a newer/older PySpark than the production cluster is a classic source of "works on my machine" failures.

**Edge case:** when packaging for deployment to a cluster (e.g., as a wheel/egg for `spark-submit --py-files`), remember that **only your own code** gets packaged this way — third-party dependencies (`pyyaml`, etc.) must either already be installed on the cluster's Python environment, or be bundled separately (e.g., via a `venv`/conda pack, or cluster-level library installation) — a wheel of just your code with unmet dependencies will fail at import time on the executors, sometimes only surfacing when a UDF using that dependency actually runs on a worker (making it look like an intermittent/environment-specific failure).

---

## 18. Databricks-Specific Notes

### 18.1 Databricks Workflows / Jobs for orchestration and parameters
Instead of a bespoke CLI (`main.py --env prod --run-date ...`), Databricks Jobs pass parameters natively via **job parameters** / task values, accessible in a notebook or script via `dbutils.widgets`:
```python
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("env", "dev")
run_date = dbutils.widgets.get("run_date")
env = dbutils.widgets.get("env")
```
- **Condition:** `dbutils` is only available inside the Databricks runtime (notebooks/jobs), not in a local `pyspark` session — code using `dbutils` directly is **not unit-testable locally** unless abstracted behind an interface. Common pattern: keep all `dbutils`-dependent code in a thin notebook/entrypoint layer, and keep the actual `src/` package (§17) `dbutils`-free and fully testable locally, exactly like the CLI-parameter pattern in §5.
- **Edge case:** Databricks Workflows' built-in retry policies interact directly with idempotency (§12) — a task configured to auto-retry 3 times on failure will silently re-run non-idempotent logic 3 times if you haven't made writes idempotent; always assume Databricks Jobs *will* retry a failed task and design accordingly.

### 18.2 Delta Live Tables (DLT) — a higher-level alternative to hand-rolled pipeline structure
For new pipelines, Databricks' **Delta Live Tables** framework handles much of §1 (modular structure), §9 (data-quality via `@dlt.expect` decorators), §11 (incremental processing via native streaming/CDC support), and §13 (checkpoint/restart, automatic) declaratively:
```python
import dlt
from pyspark.sql import functions as F

@dlt.table
@dlt.expect_or_drop("valid_amount", "amount > 0")
@dlt.expect("reasonable_null_rate", "amount IS NOT NULL")
def orders_clean():
    return dlt.read_stream("orders_raw").filter(F.col("amount").isNotNull())
```
- **Condition:** DLT requires defining pipelines through its declarative decorators/SQL syntax and running via a DLT pipeline (not a plain notebook job) — it's a genuine framework choice, not a drop-in library.
- **When still to hand-roll (this guide's approach) instead of DLT:** complex custom orchestration logic, non-tabular outputs, tight integration with non-Databricks systems, or teams standardized on portable (non-Databricks-specific) PySpark for multi-cloud/OSS-Spark portability.

### 18.3 Databricks Secrets for configuration (never hardcode/commit secrets)
```python
db_password = dbutils.secrets.get(scope="prod-secrets", key="orders-db-password")
```
- **Condition:** requires a secret scope configured by a workspace admin beforehand (`databricks secrets create-scope`).
- **Edge case:** secret **values** are automatically redacted (`[REDACTED]`) in notebook output/logs if Databricks recognizes the exact string was sourced from `dbutils.secrets.get` — but this redaction is string-match-based, so transforming the secret first (e.g., base64-encoding it, concatenating it into another string) can defeat the redaction and leak it into logs; always pass secrets directly to the consuming client/connection, not through intermediate string manipulation that gets logged.

### 18.4 Unity Catalog for environment separation and contracts
Unity Catalog's three-level namespace (`catalog.schema.table`) is a natural fit for §14 (environment-specific config) and §10 (contracts) — e.g., `dev.orders.summary` vs `prod.orders.summary` as genuinely separate, access-controlled catalogs, with schema/column-level lineage and (increasingly) **Delta constraints** (`ALTER TABLE ... ADD CONSTRAINT`) enforcing parts of the schema contract (§8) directly at the table level, not just in application code.
```sql
ALTER TABLE prod.orders.summary ADD CONSTRAINT positive_amount CHECK (total_amount >= 0);
```
- **Edge case:** table constraints are enforced at **write time** by Delta itself — a write violating the constraint fails the whole write (or the whole batch, depending on constraint type), which is a stronger, closer-to-the-data guarantee than an application-level check that could theoretically be bypassed by a different job writing to the same table without running your validation code.

### 18.5 Databricks Asset Bundles (DABs) for packaging/deployment
The modern (2024+) Databricks-native way to package a project (§17) for deployment — a `databricks.yml` defines jobs, clusters, and environment targets (dev/staging/prod) declaratively, deployed via `databricks bundle deploy`, replacing older ad hoc "upload notebook + manually configure a job in the UI" workflows. Check current Databricks documentation for the latest bundle schema, since this tooling is actively evolving.

---

## 19. Practice Exercise

1. Take a single-file script (like §0's example) and refactor it into the `extract.py` / `transform.py` / `load.py` / `validate.py` / `config.py` structure from §1 and §17.
2. Write unit tests (§16) for each transform function, including at least one deliberate edge case per function (empty input, null values, boundary values).
3. Add a custom `DataQualityError` and at least 3 data-quality checks (§9) that would have caught a real bug you've encountered (or can imagine) in a past project.
4. Make the `load` step idempotent (§12) — write it once with `mode("append")`, run it twice, observe the duplication bug; then fix it with partition-overwrite or MERGE and confirm re-running is now safe.
5. Add `dev.yaml`/`prod.yaml` configs (§4) and a CLI entrypoint (§5) that loads the right one — verify the same pipeline code runs against both without any code changes.

This exercise mirrors exactly what most take-home Data Engineering assignments and system-design interview rounds ask for: not "can you write a Spark transformation" (you already can, from the earlier guides), but "can you make it something a team could actually run in production."
