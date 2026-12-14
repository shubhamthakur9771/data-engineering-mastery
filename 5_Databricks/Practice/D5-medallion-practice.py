# Databricks notebook source
# MAGIC %md
# MAGIC # D5 Practice Notebook — Lakeflow Declarative Pipelines (DLT) & Medallion Architecture
# MAGIC
# MAGIC Companion hands-on notebook for the D5 module files (00–05).
# MAGIC Contains:
# MAGIC 1. **Part A** — Mini medallion project, runnable locally (🟢) with the
# MAGIC    Lakeflow/Free-Edition-only (🟡) equivalent shown alongside for reference.
# MAGIC 2. **Part B** — 20 exam-style questions:
# MAGIC    - **Runnable questions**: hint + expected output + an **empty cell** below
# MAGIC      for you to write and run your own solution.
# MAGIC    - **Theoretical / non-runnable questions**: given as **MCQ**, with the
# MAGIC      correct answer and explanation provided directly (since there is no
# MAGIC      code to execute).
# MAGIC
# MAGIC ## Legend (used throughout this notebook)
# MAGIC
# MAGIC | Marker | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 **LOCAL** | Runs as-is in this local Jupyter + PySpark + delta-spark setup |
# MAGIC | 🟡 **FREE EDITION (Pipeline-only)** | Valid Lakeflow Declarative Pipelines syntax, but **cannot execute as a normal notebook cell** — it only runs when placed in a Databricks pipeline source file and executed by the pipeline engine. Copy it into a Lakeflow pipeline on Databricks Free Edition to actually run it. Running it here will error or no-op. |
# MAGIC | 🔴 **PAID / ENTERPRISE TIER** | Feature not guaranteed available on Free Edition (e.g. Lakehouse Monitoring, dedicated clusters) — theoretical only, explained with an example |
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 0. Environment Setup 🟢 LOCAL
# MAGIC
# MAGIC Requires: `pip install pyspark delta-spark --break-system-packages`
# MAGIC (version of `delta-spark` must match your installed PySpark's major version,
# MAGIC e.g. PySpark 3.5.x → `delta-spark==3.2.x`).
# MAGIC

# COMMAND ----------

# 🟢 LOCAL — run this first
from pyspark.sql import SparkSession
import pyspark
print("PySpark version:", pyspark.__version__)

builder = (SparkSession.builder
    .appName("D5-medallion-practice")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4"))

try:
    from delta import configure_spark_with_delta_pip
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
except ImportError:
    print("delta-spark not installed — run: pip install delta-spark --break-system-packages")
    spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("Spark session ready:", spark.version)


# COMMAND ----------

# 🟢 LOCAL — working directories for this notebook's mini lakehouse
import shutil, os

BASE = "/tmp/d5_lakehouse"
LANDING = f"{BASE}/landing"
BRONZE  = f"{BASE}/bronze"
SILVER  = f"{BASE}/silver"
GOLD    = f"{BASE}/gold"
CHECKPT = f"{BASE}/_checkpoints"

# Clean slate every run so the notebook is repeatable
shutil.rmtree(BASE, ignore_errors=True)
for p in [LANDING, BRONZE, SILVER, GOLD, CHECKPT]:
    os.makedirs(p, exist_ok=True)

print("Lakehouse folders ready under", BASE)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Dataset 🟢 LOCAL
# MAGIC
# MAGIC Two synthetic datasets, generated in-notebook (no external download needed):
# MAGIC
# MAGIC 1. **`orders`** — an append-only order events feed (for the plain
# MAGIC    Bronze→Silver→Gold path).
# MAGIC 2. **`customers_cdc`** — a change-event feed with `operation`
# MAGIC    (`INSERT`/`UPDATE`/`DELETE`) and `change_timestamp`, used for the
# MAGIC    CDC / SCD Type 2 section.
# MAGIC
# MAGIC Both are written as JSON files into the `landing/` folder, simulating what
# MAGIC Auto Loader would ingest from cloud storage in Free Edition.
# MAGIC

# COMMAND ----------

# 🟢 LOCAL — generate orders.json (append-only order events)
import json, random
from datetime import datetime, timedelta

random.seed(42)
regions = ["East", "West", "North", "South"]
orders = []
base_date = datetime(2026, 1, 1)
for i in range(1, 201):
    orders.append({
        "order_id": i,
        "customer_id": random.randint(1, 20),
        "order_date": (base_date + timedelta(days=random.randint(0, 60))).strftime("%Y-%m-%d"),
        "region": random.choice(regions),
        "order_amount": round(random.uniform(-5, 500), 2)  # a few negative amounts on purpose (bad data)
    })

# inject a few nulls and a duplicate on purpose, to exercise expectations later
orders.append({"order_id": None, "customer_id": 5, "order_date": "2026-02-01", "region": "East", "order_amount": 99.0})
orders.append({"order_id": 7,   "customer_id": 5, "order_date": "2026-02-01", "region": "East", "order_amount": 99.0})  # duplicate order_id=7 -> will exist twice in raw list too
orders.append({"order_id": 8,   "customer_id": None, "order_date": "2026-02-02", "region": "West", "order_amount": None})

os.makedirs(f"{LANDING}/orders", exist_ok=True)
with open(f"{LANDING}/orders/orders_batch1.json", "w") as f:
    for o in orders:
        f.write(json.dumps(o) + "\n")

print(f"Wrote {len(orders)} order events to {LANDING}/orders/orders_batch1.json")


# COMMAND ----------

# 🟢 LOCAL — generate customers_cdc.json (CDC change-event feed for SCD2 practice)
customers_cdc = []
names = {1: "Ann", 2: "Ravi", 3: "Chen", 4: "Maria", 5: "Sam"}

# Initial inserts (t=0)
for cid, name in names.items():
    customers_cdc.append({
        "customer_id": cid, "name": name, "region": "East",
        "operation": "INSERT", "change_timestamp": "2026-01-01T00:00:00"
    })

# customer 1 moves region (update) later
customers_cdc.append({
    "customer_id": 1, "name": "Ann", "region": "West",
    "operation": "UPDATE", "change_timestamp": "2026-03-15T00:00:00"
})

# customer 3 is deleted (churned)
customers_cdc.append({
    "customer_id": 3, "name": "Chen", "region": "East",
    "operation": "DELETE", "change_timestamp": "2026-04-01T00:00:00"
})

# an OUT-OF-ORDER event: an older update for customer 2 arriving AFTER a newer one
customers_cdc.append({
    "customer_id": 2, "name": "Ravi", "region": "North",
    "operation": "UPDATE", "change_timestamp": "2026-05-01T00:00:00"   # newer, processed first below
})
customers_cdc.append({
    "customer_id": 2, "name": "Ravi", "region": "South",
    "operation": "UPDATE", "change_timestamp": "2026-02-10T00:00:00"   # OLDER, arrives later -> must be ignored
})

os.makedirs(f"{LANDING}/customers_cdc", exist_ok=True)
with open(f"{LANDING}/customers_cdc/customers_batch1.json", "w") as f:
    for c in customers_cdc:
        f.write(json.dumps(c) + "\n")

print(f"Wrote {len(customers_cdc)} CDC events to {LANDING}/customers_cdc/customers_batch1.json")


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # PART A — Mini Medallion Project (Practice Target)
# MAGIC
# MAGIC Build: `bronze_orders` → `silver_orders` (with expectation-equivalents) →
# MAGIC `gold_orders_daily_summary`, **plus** the CDC/SCD2 path:
# MAGIC `bronze_customers_cdc` → `silver_customers` (SCD Type 2) →
# MAGIC `gold_customers_current`.
# MAGIC
# MAGIC Each step is shown **twice**:
# MAGIC - 🟢 the **local, runnable** equivalent (what you actually execute here), and
# MAGIC - 🟡 the **real Lakeflow/Free-Edition** syntax (for you to paste into a
# MAGIC   Databricks pipeline source file and run there — it will **not** execute
# MAGIC   in this notebook).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### A.1 — Bronze: `bronze_orders`

# COMMAND ----------

# 🟢 LOCAL — Bronze: land raw orders as-is + ingestion metadata columns
from pyspark.sql import functions as F

bronze_orders_df = (spark.read.format("json").load(f"{LANDING}/orders/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name()))

bronze_orders_df.write.format("delta").mode("overwrite").save(f"{BRONZE}/orders")
print("bronze_orders row count:", spark.read.format("delta").load(f"{BRONZE}/orders").count())
spark.read.format("delta").load(f"{BRONZE}/orders").show(5, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC 🟡 **FREE EDITION (Pipeline-only) equivalent** — paste into a pipeline source
# MAGIC file (`.py`), NOT this notebook:
# MAGIC
# MAGIC ```python
# MAGIC import dlt
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC @dlt.table(
# MAGIC     name="bronze_orders",
# MAGIC     comment="Raw orders landing table",
# MAGIC     table_properties={"quality": "bronze"}
# MAGIC )
# MAGIC def bronze_orders():
# MAGIC     return (spark.readStream
# MAGIC             .format("cloudFiles")
# MAGIC             .option("cloudFiles.format", "json")
# MAGIC             .load("/Volumes/main/landing/orders/")
# MAGIC             .withColumn("_ingested_at", F.current_timestamp())
# MAGIC             .withColumn("_source_file", F.input_file_name()))
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### A.2 — Silver: `silver_orders` with expectation-equivalents

# COMMAND ----------

# 🟢 LOCAL — Silver: simulate expect / expect_or_drop / expect_or_fail manually
bronze = spark.read.format("delta").load(f"{BRONZE}/orders")
total = bronze.count()

# --- expect("valid_amount", "order_amount > 0")  -> WARN ONLY, keep all rows ---
# NOTE the NULL edge case: order_amount IS NULL will NOT satisfy "> 0" (3-valued logic)
valid_amount_pass = bronze.filter("order_amount > 0").count()
print(f"[expect] valid_amount: {valid_amount_pass}/{total} passed "
      f"({valid_amount_pass/total:.1%}) -- rows KEPT regardless")

# --- expect_or_drop("valid_order_id", "order_id IS NOT NULL") -> DROP failing rows ---
before = bronze.count()
after_drop = bronze.filter("order_id IS NOT NULL")
dropped = before - after_drop.count()
print(f"[expect_or_drop] valid_order_id: dropped {dropped} row(s) with NULL order_id")

# --- expect_or_fail("valid_schema", "order_date IS NOT NULL") -> FAIL whole update if any violate ---
failing = bronze.filter("order_date IS NULL").count()
if failing > 0:
    print(f"[expect_or_fail] valid_schema: {failing} row(s) violate -> in a real pipeline "
          f"this would ABORT the whole update. Continuing here for demo purposes only.")
else:
    print("[expect_or_fail] valid_schema: 0 violations, update would proceed")

# Apply the drop-level rule + a dedup on business key (order_id) to build Silver
silver_orders_df = (after_drop
    .dropDuplicates(["order_id"])
    .select("order_id", "customer_id", "order_date", "region", "order_amount"))

silver_orders_df.write.format("delta").mode("overwrite").save(f"{SILVER}/orders")
print("silver_orders row count:", spark.read.format("delta").load(f"{SILVER}/orders").count())


# COMMAND ----------

# MAGIC %md
# MAGIC 🟡 **FREE EDITION (Pipeline-only) equivalent**:
# MAGIC
# MAGIC ```python
# MAGIC import dlt
# MAGIC
# MAGIC @dlt.table(name="silver_orders")
# MAGIC @dlt.expect("valid_amount", "order_amount > 0")
# MAGIC @dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
# MAGIC @dlt.expect_or_fail("valid_schema", "order_date IS NOT NULL")
# MAGIC def silver_orders():
# MAGIC     return (dlt.read_stream("bronze_orders")
# MAGIC             .dropDuplicates(["order_id"]))
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### A.3 — Gold: `gold_orders_daily_summary`

# COMMAND ----------

# 🟢 LOCAL — Gold: materialized-view-equivalent aggregation
silver = spark.read.format("delta").load(f"{SILVER}/orders")

gold_orders_daily_df = (silver
    .groupBy("order_date", "region")
    .agg(F.sum("order_amount").alias("total_sales"),
         F.count("*").alias("order_count")))

gold_orders_daily_df.write.format("delta").mode("overwrite").save(f"{GOLD}/orders_daily_summary")
spark.read.format("delta").load(f"{GOLD}/orders_daily_summary").orderBy("order_date").show(10)


# COMMAND ----------

# MAGIC %md
# MAGIC 🟡 **FREE EDITION (Pipeline-only) equivalent**:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold_orders_daily_summary AS
# MAGIC SELECT order_date, region, SUM(order_amount) AS total_sales, COUNT(*) AS order_count
# MAGIC FROM LIVE.silver_orders
# MAGIC GROUP BY order_date, region;
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### A.4 — CDC path: `bronze_customers_cdc` → `silver_customers` (SCD Type 2) → `gold_customers_current`
# MAGIC
# MAGIC This is the runnable, hand-rolled equivalent of what `APPLY CHANGES INTO`
# MAGIC does automatically (dedup by key+sequence, out-of-order handling,
# MAGIC `__START_AT`/`__END_AT` history) — building it by hand here is exactly the
# MAGIC exercise that shows *why* `APPLY CHANGES INTO` exists.
# MAGIC

# COMMAND ----------

# 🟢 LOCAL — Bronze: land the CDC feed as-is
bronze_cdc_df = spark.read.format("json").load(f"{LANDING}/customers_cdc/")
bronze_cdc_df.write.format("delta").mode("overwrite").save(f"{BRONZE}/customers_cdc")
spark.read.format("delta").load(f"{BRONZE}/customers_cdc").orderBy("customer_id", "change_timestamp").show()


# COMMAND ----------

# 🟢 LOCAL — Silver: hand-rolled SCD Type 2 (what APPLY CHANGES INTO automates)
from pyspark.sql import Window

bronze_cdc = spark.read.format("delta").load(f"{BRONZE}/customers_cdc")

# Step 1: within each key, sort by sequence_by (change_timestamp) to process in correct
# order regardless of arrival/file order -- this is the "out-of-order handling" APPLY
# CHANGES INTO gives you for free.
w = Window.partitionBy("customer_id").orderBy("change_timestamp")
ordered = bronze_cdc.withColumn("rn", F.row_number().over(w))

# Step 2: build SCD2 rows: __START_AT = this event's timestamp,
# __END_AT = next event's timestamp for the same key (NULL if this is the latest = current row)
w_next = Window.partitionBy("customer_id").orderBy("change_timestamp")
scd2 = (ordered
    .withColumn("__START_AT", F.col("change_timestamp"))
    .withColumn("__END_AT", F.lead("change_timestamp").over(w_next))
    # a DELETE event closes out history but is not itself a "current" row of live data
    .withColumn("is_delete", F.col("operation") == F.lit("DELETE")))

silver_customers_df = scd2.select(
    "customer_id", "name", "region", "operation", "__START_AT", "__END_AT", "is_delete"
)

silver_customers_df.write.format("delta").mode("overwrite").save(f"{SILVER}/customers")
print("silver_customers (SCD2 history):")
spark.read.format("delta").load(f"{SILVER}/customers").orderBy("customer_id", "__START_AT").show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC 🟡 **FREE EDITION (Pipeline-only) equivalent** — the ~40 lines above become
# MAGIC one declarative statement:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_customers;
# MAGIC
# MAGIC APPLY CHANGES INTO silver_customers
# MAGIC FROM STREAM(bronze_customers_cdc)
# MAGIC KEYS (customer_id)
# MAGIC APPLY AS DELETE WHEN operation = 'DELETE'
# MAGIC SEQUENCE BY change_timestamp
# MAGIC COLUMNS * EXCEPT (operation)
# MAGIC STORED AS SCD TYPE 2;
# MAGIC ```
# MAGIC

# COMMAND ----------

# 🟢 LOCAL — Gold: current-state view derived from SCD2 history
# (equivalent of: CREATE MATERIALIZED VIEW gold_customers_current AS
#                 SELECT * FROM silver_customers WHERE __END_AT IS NULL)
silver_customers = spark.read.format("delta").load(f"{SILVER}/customers")

gold_customers_current_df = (silver_customers
    .filter((F.col("__END_AT").isNull()) & (F.col("is_delete") == False))
    .select("customer_id", "name", "region"))

gold_customers_current_df.write.format("delta").mode("overwrite").save(f"{GOLD}/customers_current")
print("gold_customers_current (should NOT include customer_id=3, who was deleted):")
spark.read.format("delta").load(f"{GOLD}/customers_current").orderBy("customer_id").show()

print("Sanity check -- customer_id=2's OUT-OF-ORDER older update (region='South') "
      "should NOT be the final state; region should reflect the chronologically LATEST event:")
spark.read.format("delta").load(f"{SILVER}/customers").filter("customer_id = 2").orderBy("__START_AT").show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC **Expected outcome to verify for yourself:**
# MAGIC - `customer_id=3` is **absent** from `gold_customers_current` (deleted).
# MAGIC - `customer_id=1` shows region **`West`** as current (the update superseded
# MAGIC   the initial `East` insert).
# MAGIC - `customer_id=2`'s SCD2 history in `silver_customers`, when sorted by
# MAGIC   `__START_AT`, must show the events in **chronological** order
# MAGIC   (`South` @ 2026-02-10 *before* `North` @ 2026-05-01) even though the
# MAGIC   `North` event was written to the JSON file **first** — this proves the
# MAGIC   out-of-order handling worked.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # PART B — 20 Exam-Style Practice Questions
# MAGIC
# MAGIC Mix of runnable local exercises (🟢, with hint + expected output + empty
# MAGIC cell) and theoretical MCQs (🟡/🔴 concepts, answer + explanation included
# MAGIC since they are not executable).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q1 🟢 LOCAL — Build a Bronze table with rescued/quarantine-style capture
# MAGIC
# MAGIC **Task:** Using `bronze_orders_df` (already loaded above), create a new
# MAGIC DataFrame `bad_orders_df` containing only the rows that would **fail** the
# MAGIC rule `order_amount > 0 AND order_id IS NOT NULL` — i.e. simulate a
# MAGIC **quarantine table** pattern (the workaround for the fact that `expect`
# MAGIC only gives you counts, not the actual failing rows — see D5 Part 2, edge
# MAGIC case 7).
# MAGIC
# MAGIC **Hint:** Use `.filter(~( <condition> ))`, remembering `NULL` comparisons
# MAGIC need explicit `IS NULL` handling if you want NULLs to *also* land in the
# MAGIC quarantine set.
# MAGIC
# MAGIC **Expected output:** A small DataFrame (a handful of rows) including the
# MAGIC row with `order_id=None`, the row with `customer_id=None` /
# MAGIC `order_amount=None`, and any row with `order_amount <= 0`.
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q2 🟡 MCQ — Streaming Table vs Materialized View inference
# MAGIC
# MAGIC You write this Python pipeline code:
# MAGIC
# MAGIC ```python
# MAGIC @dlt.table
# MAGIC def my_table():
# MAGIC     return dlt.read("bronze_orders").groupBy("region").count()
# MAGIC ```
# MAGIC
# MAGIC What dataset type does `my_table` become, and why?
# MAGIC
# MAGIC - **A.** Streaming table, because it's decorated with `@dlt.table`
# MAGIC - **B.** Materialized view, because `dlt.read()` returns a batch DataFrame, and the aggregation is recomputed on refresh
# MAGIC - **C.** Streaming table, because it reads from another streaming table upstream
# MAGIC - **D.** It errors, because `@dlt.table` cannot contain aggregations
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** The decorator `@dlt.table` is identical for both dataset
# MAGIC types — the *type* (streaming table vs materialized view) is inferred from
# MAGIC **what the function returns**. `dlt.read()` (not `dlt.read_stream()`)
# MAGIC returns a **batch** DataFrame, so the result is a materialized view,
# MAGIC recomputed (fully or incrementally) on each refresh. Option C is a common
# MAGIC distractor — reading from an upstream streaming table does not force the
# MAGIC *current* table to also be streaming; that depends only on the read
# MAGIC function used here, not the upstream table's type.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q3 🟢 LOCAL — Simulate `expect_or_fail` behavior with a hard stop
# MAGIC
# MAGIC **Task:** Write a function `run_silver_update(df)` that:
# MAGIC 1. Computes rows violating `order_date IS NOT NULL`.
# MAGIC 2. If any violations exist, **raises a `ValueError`** (simulating
# MAGIC    `expect_or_fail` aborting the whole pipeline update) with a message
# MAGIC    stating how many rows violated the rule.
# MAGIC 3. Otherwise, returns the deduplicated, cleaned DataFrame.
# MAGIC
# MAGIC **Hint:** `if violations_count > 0: raise ValueError(...)`
# MAGIC
# MAGIC **Expected output:** Calling `run_silver_update(bronze_orders_df)` should
# MAGIC raise a `ValueError` (since your generated dataset has no NULL
# MAGIC `order_date` rows in this seed, first test it on a DataFrame you
# MAGIC deliberately break by unioning in a row with `order_date=None`, and
# MAGIC confirm the exception fires).
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q4 🟡 MCQ — Expectation severity tiers
# MAGIC
# MAGIC Which expectation function **drops the violating row** but does **not**
# MAGIC stop the pipeline update?
# MAGIC
# MAGIC - **A.** `expect`
# MAGIC - **B.** `expect_or_drop`
# MAGIC - **C.** `expect_or_fail`
# MAGIC - **D.** `expect_or_warn`
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** `expect` keeps all rows (warn-only, no drop). `expect_or_drop`
# MAGIC excludes the violating row from the output but lets the update continue.
# MAGIC `expect_or_fail` both drops the row **and** fails/stops the whole update.
# MAGIC `expect_or_warn` does not exist — a distractor testing whether you
# MAGIC memorized the exact three function names.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q5 🟢 LOCAL — NULL three-valued-logic edge case
# MAGIC
# MAGIC **Task:** Take `bronze_orders_df` and evaluate the condition
# MAGIC `"order_amount > 0"` against the row where `order_amount IS NULL`.
# MAGIC Print whether that row is counted as **passing** or **failing** under
# MAGIC `.filter("order_amount > 0")`, and then explicitly show the same row
# MAGIC passes a *different* filter: `"order_amount IS NULL OR order_amount > 0"`.
# MAGIC
# MAGIC **Hint:** Filter both ways and `.count()` the NULL-amount row's presence
# MAGIC in each result.
# MAGIC
# MAGIC **Expected output:** The NULL-amount row is **excluded** by
# MAGIC `"order_amount > 0"` alone (fails, not because it's negative, but because
# MAGIC NULL comparisons evaluate to NULL, not TRUE) and **included** once you
# MAGIC add the explicit `OR order_amount IS NULL` guard.
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q6 🟡 MCQ — Triggered vs Continuous cost/latency trade-off
# MAGIC
# MAGIC A dashboard needs to refresh every 30 minutes. Which pipeline **mode**
# MAGIC should you choose, and why?
# MAGIC
# MAGIC - **A.** Continuous — it's always the most "up to date" option, so it's the safest default
# MAGIC - **B.** Triggered, scheduled every 30 minutes — Continuous mode keeps compute running 24/7, which is unnecessary cost for a 30-minute SLA
# MAGIC - **C.** Development mode, because it's cheaper than Production mode
# MAGIC - **D.** Continuous, because Triggered pipelines cannot use streaming tables
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Continuous mode keeps the cluster running indefinitely —
# MAGIC appropriate only for sub-minute/near-real-time SLAs. A 30-minute refresh
# MAGIC SLA is comfortably met by **Triggered** mode on a schedule, at a fraction
# MAGIC of the compute cost. Option C confuses the unrelated Development/
# MAGIC Production toggle with Triggered/Continuous. Option D is false — Triggered
# MAGIC pipelines absolutely still use streaming tables internally; "Triggered"
# MAGIC only affects when the pipeline *stops*, not whether tables use streaming
# MAGIC semantics.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q7 🟡 MCQ — Development vs Production settings
# MAGIC
# MAGIC Which statement correctly differentiates Development mode from Production
# MAGIC mode for a Lakeflow pipeline?
# MAGIC
# MAGIC - **A.** Development mode enables automatic retries on failure; Production mode does not
# MAGIC - **B.** Development mode keeps the cluster warm between updates and does not auto-retry failures; Production mode terminates the cluster after each update and retries transient failures
# MAGIC - **C.** Development and Production modes only differ in which Unity Catalog catalog is targeted
# MAGIC - **D.** Production mode is required to use expectations; Development mode ignores them
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Development mode favors fast iteration (warm cluster
# MAGIC reused across runs) and immediate, unmasked failures (no retry) so you can
# MAGIC debug quickly. Production mode favors resilience (auto-retry transient
# MAGIC failures) and cost control (cluster terminates after each update). Catalog
# MAGIC targeting (Option C) is a separate, independent mechanism (pipeline
# MAGIC config parameters), and expectations (Option D) run identically regardless
# MAGIC of this toggle.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q8 🟢 LOCAL — Dedup within a "batch" using a sequence column (mimics APPLY CHANGES INTO's dedup)
# MAGIC
# MAGIC **Task:** `bronze_cdc_df` (already built above) contains customer_id=2 with
# MAGIC **two** UPDATE events with different `change_timestamp`s, deliberately
# MAGIC written out of chronological order. Write code that, for each
# MAGIC `customer_id`, keeps **only the row with the maximum `change_timestamp`**
# MAGIC (i.e., reduce the CDC feed down to "current state per key", ignoring
# MAGIC arrival order) — this is the core dedup logic `APPLY CHANGES INTO`
# MAGIC performs automatically.
# MAGIC
# MAGIC **Hint:** `Window.partitionBy("customer_id").orderBy(F.col("change_timestamp").desc())`
# MAGIC + `row_number()` + filter `rn == 1`.
# MAGIC
# MAGIC **Expected output:** A DataFrame with exactly one row per `customer_id`;
# MAGIC for `customer_id=2`, `region` must be **`North`** (the chronologically
# MAGIC later event), not `South`, regardless of which row appeared first/last in
# MAGIC the source file.
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q9 🟡 MCQ — `APPLY AS DELETE WHEN`
# MAGIC
# MAGIC What happens if you write an `APPLY CHANGES INTO` statement **without**
# MAGIC an `APPLY AS DELETE WHEN` clause, and your source contains rows
# MAGIC representing logical deletes (e.g. `operation = 'DELETE'`)?
# MAGIC
# MAGIC - **A.** The pipeline automatically infers deletes from a column named `operation`
# MAGIC - **B.** Those rows are upserted into the target like any other change, instead of removing/closing out the target row
# MAGIC - **C.** The pipeline update fails immediately
# MAGIC - **D.** `APPLY CHANGES INTO` requires this clause and will not compile without it
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Without `APPLY AS DELETE WHEN`, `APPLY CHANGES INTO` has
# MAGIC no way to know a given source row represents a deletion — it just
# MAGIC processes it as a normal insert/update via the key+sequence logic, so a
# MAGIC "delete" event would incorrectly upsert delete-flag data as if it were
# MAGIC live data. There's no column-name-based auto-inference (A is false), it's
# MAGIC not a hard compile error (C, D are false) — it's a silent logic bug, which
# MAGIC is exactly why it's a popular real-world gotcha and exam trap.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q10 🟡 MCQ — SCD Type 1 vs Type 2 delete behavior
# MAGIC
# MAGIC In `APPLY CHANGES INTO`, when a DELETE event arrives for a key, what is
# MAGIC the difference in target-table behavior between `STORED AS SCD TYPE 1`
# MAGIC and `STORED AS SCD TYPE 2`?
# MAGIC
# MAGIC - **A.** Both physically remove the row from the target table
# MAGIC - **B.** Type 1 physically removes the row; Type 2 closes out the current row's `__END_AT` but preserves the historical row(s)
# MAGIC - **C.** Type 2 physically removes the row; Type 1 keeps a soft-delete flag
# MAGIC - **D.** Neither type actually removes or marks the row — deletes are ignored by `APPLY CHANGES INTO`
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** SCD Type 1 has no history to preserve, so a delete event
# MAGIC removes the row entirely from the target. SCD Type 2 preserves full
# MAGIC history, so a delete event instead **closes out** the currently-open row
# MAGIC (sets its `__END_AT`) without deleting historical rows — the entity simply
# MAGIC has no "current" (open, `__END_AT IS NULL`) row anymore.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q11 🟢 LOCAL — Build the "current row only" Gold view and verify against a delete
# MAGIC
# MAGIC **Task:** From `silver_customers` (built above), write a query/DataFrame
# MAGIC operation that returns only customers who are **currently active**
# MAGIC (i.e., `__END_AT IS NULL` and the row is not itself a DELETE event row).
# MAGIC Confirm `customer_id=3` (deleted) does **not** appear.
# MAGIC
# MAGIC **Hint:** This should match what `gold_customers_current` already
# MAGIC computed above — try rewriting it using Spark SQL (`spark.sql(...)`)
# MAGIC instead of the DataFrame API, as practice for both syntaxes.
# MAGIC
# MAGIC **Expected output:** 4 rows (`customer_id` 1, 2, 4, 5) — `customer_id=3`
# MAGIC absent.
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q12 🟡 MCQ — `APPLY CHANGES FROM SNAPSHOT`
# MAGIC
# MAGIC Your source system cannot provide a proper change-event/CDC feed — it only
# MAGIC provides a full extract of the entire table once per day. Which Lakeflow
# MAGIC construct is designed for this scenario?
# MAGIC
# MAGIC - **A.** `APPLY CHANGES INTO` with `SEQUENCE BY` set to the extract date
# MAGIC - **B.** `APPLY CHANGES FROM SNAPSHOT` (Python: `create_auto_cdc_from_snapshot_flow`), which diffs consecutive full snapshots to infer inserts/updates/deletes
# MAGIC - **C.** A plain `CREATE MATERIALIZED VIEW` over the daily extract
# MAGIC - **D.** This scenario is not supported by Lakeflow and requires custom `MERGE` logic
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** `APPLY CHANGES INTO` expects an actual **change-event**
# MAGIC feed (rows tagged as insert/update/delete). When you only have periodic
# MAGIC **full snapshots**, `APPLY CHANGES FROM SNAPSHOT` is the purpose-built
# MAGIC construct — it automatically diffs consecutive snapshots to infer the
# MAGIC insert/update/delete set, then applies the same SCD1/SCD2 semantics.
# MAGIC Option A would misapply row-level CDC logic to a full-table dump. Option C
# MAGIC loses SCD2 history entirely. Option D is wrong — this exact scenario is
# MAGIC natively supported, so hand-written `MERGE` would be reinventing an
# MAGIC existing feature.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q13 🟡 MCQ — Target table declaration for `APPLY CHANGES INTO`
# MAGIC
# MAGIC Which of the following is the **correct** way to declare the target table
# MAGIC before an `APPLY CHANGES INTO` statement in SQL?
# MAGIC
# MAGIC - **A.** `CREATE OR REFRESH STREAMING TABLE silver_customers AS SELECT * FROM STREAM(bronze_customers_cdc);` followed by `APPLY CHANGES INTO silver_customers ...`
# MAGIC - **B.** `CREATE OR REFRESH STREAMING TABLE silver_customers;` (empty declaration, no `SELECT`) followed by a separate `APPLY CHANGES INTO silver_customers ...` statement
# MAGIC - **C.** `CREATE MATERIALIZED VIEW silver_customers AS SELECT * FROM bronze_customers_cdc;`
# MAGIC - **D.** No declaration is needed — `APPLY CHANGES INTO` creates the table implicitly with an inferred schema
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** The target of `APPLY CHANGES INTO` must be declared as an
# MAGIC **empty** streaming table (no `SELECT`/query) — the query logic is
# MAGIC supplied entirely by the separate `APPLY CHANGES INTO` statement, not by a
# MAGIC `SELECT` in the `CREATE STREAMING TABLE` statement. Option A is a common
# MAGIC mistake (mixing the two). Option C is wrong because CDC-merge targets must
# MAGIC be streaming tables, not materialized views. Option D is false — an
# MAGIC explicit (even if empty) declaration is required.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q14 🟢 LOCAL — Pure, testable transformation function pattern
# MAGIC
# MAGIC **Task:** Refactor the Silver cleaning logic from A.2 into a standalone,
# MAGIC pure function `clean_orders(df)` (input DataFrame → output DataFrame,
# MAGIC no I/O inside it), then write **3 plain `assert` statements** against a
# MAGIC small, hand-built 4-row test DataFrame to verify:
# MAGIC 1. A row with `order_amount <= 0` is present or absent as expected
# MAGIC    (decide and assert your chosen behavior).
# MAGIC 2. A row with NULL `order_id` is dropped.
# MAGIC 3. Duplicate `order_id`s are deduplicated to one row.
# MAGIC
# MAGIC **Hint:** Build the test DataFrame with
# MAGIC `spark.createDataFrame([...], schema=...)`, call
# MAGIC `clean_orders(test_df).collect()`, and assert on the result length/content.
# MAGIC This is the exact "thin wrapper + pure function" pattern from D5 Part 5
# MAGIC Section 2 — the function you write here is what a real pipeline's
# MAGIC `@dlt.table` function would simply call and return.
# MAGIC
# MAGIC **Expected output:** All three `assert` statements pass silently (no
# MAGIC `AssertionError`).
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q15 🟡 MCQ — Why `@dlt.table` functions resist direct unit testing
# MAGIC
# MAGIC Why can't you easily unit-test a `@dlt.table`-decorated function directly
# MAGIC with plain `pytest`, outside a running pipeline?
# MAGIC
# MAGIC - **A.** `dlt.read()` / `dlt.read_stream()` only resolve table names within a live pipeline's dependency graph and execution context — they have no meaning in a standalone Python process
# MAGIC - **B.** `@dlt.table` functions are compiled to Scala and cannot be invoked from Python
# MAGIC - **C.** Databricks disables all Python function calls outside notebooks
# MAGIC - **D.** `pytest` is incompatible with PySpark DataFrames in general
# MAGIC
# MAGIC **✅ Correct answer: A**
# MAGIC
# MAGIC **Explanation:** `dlt.read`/`dlt.read_stream` depend on the pipeline
# MAGIC engine's resolution of dataset names within the DAG it's currently
# MAGIC executing — calling them outside that context has no defined table to
# MAGIC resolve. The fix (D5 Part 5) is the thin-wrapper pattern: keep the
# MAGIC `@dlt.table` function minimal (just calls `dlt.read` and a plain function),
# MAGIC and unit-test the plain function directly, which has no such dependency.
# MAGIC Options B–D are false statements about the platform.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q16 🟡 MCQ — Cross-pipeline lineage
# MAGIC
# MAGIC You want to see that a Power BI dashboard reads from `gold_orders_daily_summary`,
# MAGIC which was produced by Pipeline A, which itself was built from a Bronze
# MAGIC table also read by an unrelated Pipeline B for a different purpose. Which
# MAGIC Databricks feature shows this **full, cross-pipeline** lineage graph?
# MAGIC
# MAGIC - **A.** The Pipeline Graph (DAG) tab of Pipeline A
# MAGIC - **B.** The Pipeline Graph (DAG) tab of Pipeline B
# MAGIC - **C.** Unity Catalog's Lineage tab (Catalog Explorer), which tracks lineage workspace-wide across pipelines, jobs, and notebooks
# MAGIC - **D.** The pipeline event log
# MAGIC
# MAGIC **✅ Correct answer: C**
# MAGIC
# MAGIC **Explanation:** A pipeline's own Graph/DAG tab only shows dependencies
# MAGIC **within that one pipeline**. Cross-pipeline, cross-job, and even
# MAGIC downstream BI-tool lineage is tracked by **Unity Catalog's lineage
# MAGIC system**, which operates workspace-wide based on actual table reads/writes
# MAGIC regardless of which pipeline or notebook performed them. The event log
# MAGIC (D) gives run telemetry for one pipeline's updates, not lineage.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q17 🟢 LOCAL — Build a mini "event log" and extract nested data-quality metrics
# MAGIC
# MAGIC **Task:** Simulate a simplified pipeline event log as a list of dicts with
# MAGIC a nested `details` struct containing `data_quality.expectations` (an array
# MAGIC of `{name, dataset, passed_records, failed_records}`), load it into a
# MAGIC Spark DataFrame, then use `explode` to flatten it into one row per
# MAGIC expectation and compute the overall pass rate per expectation name.
# MAGIC
# MAGIC **Hint:** Build the nested Python structure first, use
# MAGIC `spark.createDataFrame` (Spark will infer the nested schema from the
# MAGIC dicts/lists), then `.select(F.explode("details.data_quality.expectations")
# MAGIC .alias("exp"))` followed by `.select("exp.*")`.
# MAGIC
# MAGIC **Expected output:** A small summary table with columns
# MAGIC `name, dataset, passed_records, failed_records, pass_rate`.
# MAGIC

# COMMAND ----------

# ✍️ Your answer here



# COMMAND ----------

# MAGIC %md
# MAGIC ## Q18 🟡 MCQ — Event log event types
# MAGIC
# MAGIC Which pipeline event log `event_type` contains the nested, per-table
# MAGIC expectation pass/fail counts (the `data_quality` payload)?
# MAGIC
# MAGIC - **A.** `create_update`
# MAGIC - **B.** `flow_progress`
# MAGIC - **C.** `user_action`
# MAGIC - **D.** `update_progress`
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** `flow_progress` events report per-table/per-flow
# MAGIC processing progress for a given update, and this is where the nested
# MAGIC `data_quality.expectations` array lives. `create_update` marks the start
# MAGIC of an update; `update_progress` tracks overall update state transitions
# MAGIC (QUEUED/RUNNING/COMPLETED/FAILED); `user_action` records manual UI
# MAGIC actions — none of these three carry the expectation metrics payload.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q19 🔴 MCQ — Expectations vs Lakehouse Monitoring (paid/enterprise-tier feature)
# MAGIC
# MAGIC What is the key conceptual difference between **expectations** and
# MAGIC **Lakehouse Monitoring** (a separate Databricks feature)?
# MAGIC
# MAGIC - **A.** They are the same feature with two different names
# MAGIC - **B.** Expectations are inline, per-row, pipeline-native checks defined in a table's declaration; Lakehouse Monitoring is a standalone, statistical, table-level monitoring service that can be attached to *any* Delta table (pipeline-produced or not) to track drift/trends over time
# MAGIC - **C.** Expectations only work on Gold tables; Lakehouse Monitoring only works on Bronze tables
# MAGIC - **D.** Lakehouse Monitoring replaces the need for expectations entirely
# MAGIC
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Expectations are declared alongside a table's
# MAGIC transformation logic and evaluate every row as it flows through a
# MAGIC pipeline. Lakehouse Monitoring is a separate, standalone service you
# MAGIC attach to any existing Delta table (whether or not it came from a
# MAGIC pipeline) to track statistical properties (null rates, distribution
# MAGIC drift, custom metrics) **over time across multiple runs** — it doesn't
# MAGIC replace row-level expectations, it complements them with longer-term,
# MAGIC statistical observability. Availability can vary by workspace/plan tier,
# MAGIC so treat it as theory-only if not present on your Free Edition instance.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Q20 🟡 MCQ — DLT/SDP Python import and dataset-type mapping
# MAGIC
# MAGIC Which pairing correctly matches the **legacy `dlt` module** decorator with
# MAGIC its **newer `pyspark.pipelines` (`dp`)** equivalent for a materialized
# MAGIC view?
# MAGIC
# MAGIC - **A.** `@dlt.table` (batch return) ↔ `@dp.materialized_view`
# MAGIC - **B.** `@dlt.view` ↔ `@dp.materialized_view`
# MAGIC - **C.** `@dlt.table` (streaming return) ↔ `@dp.temporary_view`
# MAGIC - **D.** `@dlt.append_flow` ↔ `@dp.materialized_view`
# MAGIC
# MAGIC **✅ Correct answer: A**
# MAGIC
# MAGIC **Explanation:** In the legacy `dlt` module, `@dlt.table` returning a
# MAGIC **batch** DataFrame produces a materialized view; the newer
# MAGIC `pyspark.pipelines` module makes this explicit with a dedicated
# MAGIC `@dp.materialized_view` decorator instead of relying on return-type
# MAGIC inference. `@dlt.view` maps to `@dp.temporary_view` (non-materialized,
# MAGIC pipeline-scoped), not to `@dp.materialized_view` (ruling out B).
# MAGIC `@dlt.table` with a **streaming** return maps to `@dp.table` (a streaming
# MAGIC table), not `@dp.temporary_view` (ruling out C). `@dlt.append_flow` maps
# MAGIC to `@dp.append_flow`, unrelated to materialized views (ruling out D).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Self-Check Before Moving to D6
# MAGIC
# MAGIC - [ ] Mini-project Part A runs end-to-end locally with no errors, and the
# MAGIC       Expected Outcome checks in A.4 all hold.
# MAGIC - [ ] You attempted every 🟢 runnable question (Q1, Q3, Q5, Q8, Q11, Q14,
# MAGIC       Q17) and your output matches the stated Expected Output.
# MAGIC - [ ] You can explain, without re-reading, why each MCQ's correct answer is
# MAGIC       correct **and** why each distractor is wrong.
# MAGIC - [ ] You've mentally mapped every 🟡-marked snippet to where it would live
# MAGIC       in a real Lakeflow pipeline source file on Databricks Free Edition.
# MAGIC