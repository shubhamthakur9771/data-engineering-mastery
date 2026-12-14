# Databricks notebook source
# MAGIC %md
# MAGIC # D8 Practice Notebook — Monitoring, Troubleshooting & Cost/Performance Optimization on Databricks
# MAGIC
# MAGIC Companion practice set to `D8_01` … `D8_05` notes. **20 scenarios**, mixing hands-on coding exercises with
# MAGIC theory MCQs for paid-tier/Databricks-only concepts that cannot be exercised on a laptop or on Free Edition.
# MAGIC
# MAGIC ## Legend (every question is tagged)
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 **RUNNABLE — LOCAL + FREE EDITION** | Pure PySpark/OSS-Spark concept. Runs identically on local Jupyter (`local[*]`) and on a Databricks Free Edition notebook. |
# MAGIC | 🟡 **RUNNABLE — LOCAL-SPECIFIC NOTE** | Runnable everywhere, but has a local-only nuance (e.g., Spark UI at `http://localhost:4040`, log-level config) called out inline; Free Edition equivalent is noted. |
# MAGIC | 🔴 **THEORY / MCQ — PAID / CLASSIC-CLUSTER SPECIFIC** | Feature depends on a paid Databricks plan, classic (non-serverless) clusters, real billing, or account-admin access — not exercisable on Free Edition or locally. Given as MCQ with answer + explanation instead of code. |
# MAGIC
# MAGIC ## How to use this notebook
# MAGIC 1. Run the **Setup** cell(s) at the top once.
# MAGIC 2. For each scenario: read the question + hint + expected output, then **write your own solution in the empty cell provided** and run it.
# MAGIC 3. For 🔴 MCQ scenarios: think through your answer in the empty cell (optional notes), then reveal/compare against the **Answer + Explanation** cell below it.
# MAGIC 4. Nothing is pre-solved for runnable questions — that's intentional, this is a practice notebook.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔧 Setup Cell — run this first (🟢 LOCAL + FREE EDITION)
# MAGIC
# MAGIC - **Local**: this creates a `SparkSession` in `local[*]` mode. Spark UI will be live at `http://localhost:4040` (or `4041`, `4042`... if that port is busy — check the console output line `Bound SparkUI to ...`).
# MAGIC - **Free Edition**: skip creating a new `SparkSession` — a `spark` session is already provided for you in every notebook. Just run the imports cell.
# MAGIC

# COMMAND ----------

# Local only: creates a new local SparkSession.
# On Databricks Free Edition, DELETE/SKIP this cell — `spark` already exists.

from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import *
import random, time

spark = (SparkSession.builder
         .appName("D8_Practice")
         .master("local[4]")
         .config("spark.sql.shuffle.partitions", "8")   # small on purpose for local practice
         .config("spark.ui.port", "4040")
         .getOrCreate())

spark.sparkContext.setLogLevel("WARN")
print("Spark version:", spark.version)
print("Spark UI running at:", spark.sparkContext.uiWebUrl)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 1 — Detect Data Skew via Key Distribution Profiling
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.1*
# MAGIC
# MAGIC ### Dataset (run the setup cell below first)
# MAGIC A synthetic 2,000,000-row DataFrame `skewed_df` with columns `country` and `amount`, where **90% of rows**
# MAGIC are artificially forced into `country = 'US'` and the remaining 10% are spread across 50 other countries.
# MAGIC
# MAGIC ### Question
# MAGIC Before touching the Spark UI, write PySpark code to **prove** this dataset is skewed on the `country` column
# MAGIC purely from the data itself — i.e., quantify how disproportionate the most common key is versus the rest.
# MAGIC
# MAGIC ### Hint
# MAGIC `groupBy("country").count()`, order descending, then compute what **percentage of total rows** the top key
# MAGIC represents. A key holding > ~20-30% of total rows in a groupBy/join is a strong skew signal.
# MAGIC
# MAGIC ### Expected Output
# MAGIC A printed/displayed result showing `country = 'US'` at roughly **1,800,000 rows (~90%)** while every other
# MAGIC country has only a few thousand rows each — confirming severe skew on this key.
# MAGIC

# COMMAND ----------

# Dataset setup for Scenario 1 — run this, then answer in the next cell
random.seed(42)
n = 2_000_000
other_countries = [f"C{i}" for i in range(50)]

def gen_row(i):
    country = "US" if random.random() < 0.90 else random.choice(other_countries)
    return (country, round(random.uniform(1, 500), 2))

rows = [gen_row(i) for i in range(n)]
skewed_df = spark.createDataFrame(rows, ["country", "amount"])
skewed_df.cache()
print(skewed_df.count(), "rows created")


# COMMAND ----------

# Your answer — Scenario 1


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 2 — Trigger a Skewed Shuffle Job and Read the Spark UI Task Distribution
# MAGIC **Tag: 🟡 RUNNABLE — LOCAL-SPECIFIC NOTE**  |  *Maps to D8_01 §1.4 and D8_03 §7.1*
# MAGIC
# MAGIC ### Question
# MAGIC Using `skewed_df` from Scenario 1, run a `groupBy("country").agg(F.sum("amount"), F.count("*"))` action that
# MAGIC forces a shuffle. Then:
# MAGIC 1. Open the Spark UI (**Local**: `http://localhost:4040` → Stages tab. **Free Edition**: click the "View" /
# MAGIC    Spark UI link attached to the cell's run status after it finishes).
# MAGIC 2. Find the stage corresponding to this shuffle.
# MAGIC 3. Note down (as a comment in your answer cell) the **min / median / max task duration** you observe, and
# MAGIC    whether the task-duration histogram shows a long tail.
# MAGIC
# MAGIC ### Hint
# MAGIC Look at the **Stages tab → task summary metrics** (a small table showing Min/25th%ile/Median/75th%ile/Max
# MAGIC task duration is either shown by default or via the "Show additional metrics" expander). Also check the
# MAGIC **Shuffle Read Size** column per task — the outlier task should also have a much larger shuffle read.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Your code triggers the job; your written observation should state that **one (or very few) tasks take
# MAGIC dramatically longer than the median** — this is the skew signature. (No single "correct number" — the point
# MAGIC is reading and interpreting the UI correctly.)
# MAGIC

# COMMAND ----------

# Your answer — Scenario 2
# (code to trigger the job + your written UI observations as comments)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 3 — Fix Skew Using the Salting Technique
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.1*
# MAGIC
# MAGIC ### Question
# MAGIC Implement **key salting** to fix the skew in `skewed_df`'s `groupBy("country").agg(F.sum("amount"))`:
# MAGIC 1. Add a `salt` column = a random integer between 0 and 9.
# MAGIC 2. Group by `(country, salt)` and compute the partial sum.
# MAGIC 3. Group again by `country` alone, summing the partial sums, to get the final correct result.
# MAGIC 4. **Validate**: the final salted result's total sum per country must exactly match the unsalted
# MAGIC    `groupBy("country").agg(F.sum("amount"))` result (within floating point tolerance) — this validation step
# MAGIC    is mandatory, not optional (a common real bug is forgetting the second aggregation and returning wrong
# MAGIC    numbers).
# MAGIC
# MAGIC ### Hint
# MAGIC `F.rand()` or `(F.rand() * 10).cast("int")` for the salt. Remember: salting only helps the **shuffle
# MAGIC parallelism**, not the final answer's correctness — that's why step 3 (de-salt aggregation) is mandatory.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Two DataFrames — `unsalted_result` and `salted_result` (grouped only by `country`) — whose `sum(amount)`
# MAGIC values match for every country (e.g., assert equality after a join/comparison, or eyeball the top 5 rows of
# MAGIC each side by side).
# MAGIC

# COMMAND ----------

# Your answer — Scenario 3


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 4 — Fix a Skewed Join with Broadcast Join, and Verify It Actually Happened
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.1 and D8_01 §1.5*
# MAGIC
# MAGIC ### Dataset
# MAGIC A small `country_lookup` DataFrame (51 rows: `country`, `region`) — run the setup cell.
# MAGIC
# MAGIC ### Question
# MAGIC 1. Join `skewed_df` to `country_lookup` on `country` **twice**: once as a normal join (let Spark decide the
# MAGIC    strategy), once forcing a broadcast join with `F.broadcast()`.
# MAGIC 2. For each, call `.explain("formatted")` (or `.explain(True)`) and **identify in the printed plan text**
# MAGIC    whether it used `BroadcastHashJoin` or `SortMergeJoin`.
# MAGIC 3. In a markdown/comment, explain *why* broadcasting `country_lookup` eliminates the skew problem for this
# MAGIC    join specifically (even though `country` is still skewed).
# MAGIC
# MAGIC ### Hint
# MAGIC Look for the literal strings `BroadcastHashJoin` / `SortMergeJoin` in the `.explain()` output.
# MAGIC `spark.conf.get("spark.sql.autoBroadcastJoinThreshold")` shows the default auto-broadcast size threshold
# MAGIC (default 10MB) — check whether `country_lookup` is small enough to auto-broadcast without forcing it.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Two explain plans printed; the forced-broadcast version's plan text contains `BroadcastHashJoin`. Your
# MAGIC written explanation should state that broadcasting the **small side** avoids a shuffle entirely, so there's
# MAGIC no shuffle partition to be skewed in the first place — the large side is simply scanned partition-by-partition
# MAGIC locally against a full in-memory copy of the small table on every executor.
# MAGIC

# COMMAND ----------

# Dataset setup for Scenario 4 — run this, then answer in the next cell
country_lookup = spark.createDataFrame(
    [("US", "North America")] + [(f"C{i}", f"Region{i % 5}") for i in range(50)],
    ["country", "region"]
)
country_lookup.show(5)


# COMMAND ----------

# Your answer — Scenario 4


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 5 — Compare Behavior With Adaptive Query Execution (AQE) Skew-Join On vs Off
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.1*
# MAGIC
# MAGIC ### Question
# MAGIC Run the **same** skewed sort-merge join (do NOT force broadcast this time — use a join condition/threshold
# MAGIC that forces a real shuffle join, e.g., join `skewed_df` against a synthetic second large DataFrame keyed on
# MAGIC `country` with more than one matching row per key) twice:
# MAGIC 1. With `spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")`
# MAGIC 2. With it set back to `"true"` (the default in modern DBR/Spark)
# MAGIC
# MAGIC Compare the SQL plan / Spark UI stage behavior between the two runs. Look specifically for any plan
# MAGIC annotation mentioning "skew" when AQE skew-join handling is enabled and fires.
# MAGIC
# MAGIC ### Hint
# MAGIC AQE re-plans **at runtime** after seeing actual shuffle stats, so you may need to call an action (not just
# MAGIC `.explain()`, which can show the *initial* plan) and then inspect the **SQL tab in the Spark UI** for the
# MAGIC *actual executed* plan, which is where AQE's adaptive re-planning shows up post-execution.
# MAGIC
# MAGIC ### Expected Output
# MAGIC A written comparison noting whether AQE's skew-join optimization visibly split the oversized partition
# MAGIC (look for a stage with more tasks than expected, or a plan annotation) when enabled, vs. the un-mitigated
# MAGIC long-tail task duration when disabled.
# MAGIC

# COMMAND ----------

# Your answer — Scenario 5


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 6 — Deliberately Cause and Detect Disk Spill
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.2*
# MAGIC
# MAGIC ### Dataset
# MAGIC Run the setup cell to build `big_df` — ~3,000,000 rows of random numeric data.
# MAGIC
# MAGIC ### Question
# MAGIC 1. Set `spark.sql.shuffle.partitions` very low (e.g., `2`) so a wide aggregation/sort over `big_df` is
# MAGIC    forced into very few, oversized partitions.
# MAGIC 2. Run a memory-heavy operation (e.g., `big_df.groupBy("bucket").agg(F.collect_list("value"))` or a full
# MAGIC    `orderBy("value")` sort) that is likely to spill under this partition count.
# MAGIC 3. Open the Spark UI **Stages** tab, add/show the **Spill (Memory)** and **Spill (Disk)** columns, and report
# MAGIC    whether they are non-zero for this stage.
# MAGIC 4. Repeat with `spark.sql.shuffle.partitions` reset to a much higher value (e.g., `64`) and compare.
# MAGIC
# MAGIC ### Hint
# MAGIC The Stages tab's column picker (small icon near the table header) lets you toggle on "Spill (Memory)" /
# MAGIC "Spill (Disk)" if not visible by default. Spill columns show `0.0 B` when no spill occurred.
# MAGIC
# MAGIC ### Expected Output
# MAGIC A written before/after comparison: low shuffle-partition-count run shows non-zero spill bytes and a longer
# MAGIC duration; the higher-partition-count run shows reduced or zero spill and a shorter duration.
# MAGIC

# COMMAND ----------

# Dataset setup for Scenario 6 — run this, then answer in the next cell
random.seed(7)
n2 = 3_000_000
rows2 = [(random.randint(0, 1), random.random() * 1000) for _ in range(n2)]
big_df = spark.createDataFrame(rows2, ["bucket", "value"])
print(big_df.count(), "rows created")


# COMMAND ----------

# Your answer — Scenario 6


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 7 — Remediate Spill Without Just "Adding More Workers"
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §7.2 and D8_04 §9.4*
# MAGIC
# MAGIC ### Question
# MAGIC Using `big_df` from Scenario 6, apply **two different** remediation techniques (other than only bumping
# MAGIC `spark.sql.shuffle.partitions`, which you already tried) and measure/compare runtime and spill:
# MAGIC 1. **Repartition explicitly** on the grouping key before aggregating (`big_df.repartition(64, "bucket")`).
# MAGIC 2. Reduce the memory footprint of the operation itself — e.g., use `F.sum`/`F.avg` instead of
# MAGIC    `F.collect_list` (collecting full lists per group is far more memory-hungry than a numeric reduction).
# MAGIC
# MAGIC Time each variant with Python's `time.time()` and print the elapsed seconds for a rough comparison.
# MAGIC
# MAGIC ### Hint
# MAGIC `collect_list` materializes every value per group in memory — it's a common real-world cause of avoidable
# MAGIC spill/OOM when a simple aggregate (`sum`, `avg`, `count`) would have sufficed for the actual business need.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Printed timings showing the `F.sum`-based aggregation is noticeably faster and spills less than the
# MAGIC `collect_list` version, reinforcing that **reducing the operator's memory footprint** is itself a valid
# MAGIC optimization lever alongside partition tuning.
# MAGIC

# COMMAND ----------

# Your answer — Scenario 7


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 8 — Diagnose and Fix Under-Partitioned Data (Task Count = 1)
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_01 §1.8 edge case #2*
# MAGIC
# MAGIC ### Question
# MAGIC 1. Take `big_df` and force it down to a **single partition**: `single_part_df = big_df.coalesce(1)`.
# MAGIC 2. Run `single_part_df.groupBy("bucket").count().collect()` and check the Spark UI — confirm the relevant
# MAGIC    stage ran with **only 1 task**, meaning zero parallelism regardless of how many cores your cluster has.
# MAGIC 3. Fix it by repartitioning to a sensible number (e.g., `spark.sparkContext.defaultParallelism` or a fixed
# MAGIC    number like 8) **before** the aggregation, and re-run.
# MAGIC 4. Print `single_part_df.rdd.getNumPartitions()` before and after your fix to prove the change.
# MAGIC
# MAGIC ### Hint
# MAGIC `df.rdd.getNumPartitions()` is the fastest way to check partition count without opening the UI at all —
# MAGIC useful as a first-pass sanity check before even looking at Spark UI.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Partition count printed as `1` before the fix, and your chosen higher number (e.g., `8`) after — plus a
# MAGIC visible reduction in stage duration for the fixed version on a multi-core machine.
# MAGIC

# COMMAND ----------

# Your answer — Scenario 8


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 9 — Identify Driver-Side vs Executor-Side OOM Risk in Code
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION**  |  *Maps to D8_03 §5.5 edge case #1*
# MAGIC
# MAGIC ### Question
# MAGIC Below are **three** code snippets (as comments in the empty cell). For each, state whether it risks a
# MAGIC **driver OOM**, an **executor OOM**, or neither, and rewrite it safely:
# MAGIC
# MAGIC ```python
# MAGIC # Snippet A
# MAGIC all_rows = big_df.collect()          # pulls everything to the driver
# MAGIC for r in all_rows:
# MAGIC     process(r)
# MAGIC
# MAGIC # Snippet B
# MAGIC result = big_df.groupBy("bucket").agg(F.collect_list("value")).collect()
# MAGIC
# MAGIC # Snippet C
# MAGIC top10 = big_df.orderBy(F.desc("value")).limit(10).collect()
# MAGIC ```
# MAGIC
# MAGIC Actually implement the "safe rewrite" for Snippet A and Snippet C in PySpark in your answer cell (don't
# MAGIC actually run Snippet A's `.collect()` on the full 3M-row `big_df` — that's the point of the exercise: avoid
# MAGIC it).
# MAGIC
# MAGIC ### Hint
# MAGIC `.collect()` always materializes results **fully on the driver's JVM heap** — the size of the result set,
# MAGIC not the size of the source data, is what matters for driver OOM risk. `.take(n)` / `.limit(n).collect()`
# MAGIC bound that size explicitly.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Written classification: **A = driver OOM risk** (full collect of a large dataset) — fix: process in a
# MAGIC distributed manner (`.foreach()` on the executors, or write to a sink instead of collecting) or at minimum
# MAGIC `.take(n)`. **B = executor OOM risk** if any single group has very many values (skewed group), independent
# MAGIC of driver risk. **C = safe** (bounded to 10 rows before `.collect()`).
# MAGIC

# COMMAND ----------

# Your answer — Scenario 9


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 10 — Configure Log Level and Capture a UDF Exception's Full Traceback
# MAGIC **Tag: 🟡 RUNNABLE — LOCAL-SPECIFIC NOTE**  |  *Maps to D8_03 §6*
# MAGIC
# MAGIC ### Question
# MAGIC 1. Write a Python UDF that intentionally raises an exception for certain input values (e.g., divide-by-zero
# MAGIC    when `value == 0`).
# MAGIC 2. Apply it to a small DataFrame that includes at least one triggering value, and run an action.
# MAGIC 3. Observe the **full stack trace** printed to your Jupyter cell output — locally this appears directly in
# MAGIC    `stderr`/`stdout` interleaved in the notebook (this is the local equivalent of having to open the
# MAGIC    **executor stderr log** on a real multi-node Databricks cluster, since locally your one process *is* both
# MAGIC    driver and executor).
# MAGIC 4. Set `spark.sparkContext.setLogLevel("ERROR")` (down from `WARN`) and re-run — note what changes.
# MAGIC
# MAGIC ### Hint
# MAGIC On a real Databricks cluster, this same Python UDF exception would appear in the **executor's stderr log**,
# MAGIC accessible from Spark UI → Executors tab, NOT in the driver's top-level job-run error summary (which just
# MAGIC shows a wrapped Py4J exception) — call this distinction out explicitly in your written answer.
# MAGIC
# MAGIC ### Expected Output
# MAGIC The notebook cell output shows a Python traceback pointing to your UDF's exact line; your written note
# MAGIC explains where the equivalent trace would be found on a real cluster (executor log, not driver summary).
# MAGIC

# COMMAND ----------

# Your answer — Scenario 10


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 11 — Design an Idempotent Write So Job Retries Don't Duplicate Data
# MAGIC **Tag: 🟢 RUNNABLE — LOCAL + FREE EDITION** *(uses local Delta Lake — see note)*  |  *Maps to D8_02 §3.7 edge case #3 and D8_04 §10.6 edge case #3*
# MAGIC
# MAGIC > **Note**: requires the `delta-spark` package. Local: `pip install delta-spark --break-system-packages` and
# MAGIC > configure the Spark session with Delta extensions (see setup cell). Free Edition: Delta is available
# MAGIC > out-of-the-box, no extra install needed — just skip the local-only session reconfiguration in the setup
# MAGIC > cell.
# MAGIC
# MAGIC ### Question
# MAGIC 1. Write a small DataFrame `batch1` to a Delta table `orders_delta` using a **naive `append`**.
# MAGIC 2. Simulate a "job retry after a failure" by writing the **same** `batch1` again with `append` — show that
# MAGIC    this duplicates rows (query the table and show a row-count/duplicate check).
# MAGIC 3. Now implement the **idempotent** version using `MERGE INTO` (upsert on an `order_id` key) so that
# MAGIC    re-running the same batch does **not** create duplicates.
# MAGIC 4. Prove idempotency by running your MERGE-based write **twice** with identical input and showing the row
# MAGIC    count is unchanged after the second run.
# MAGIC
# MAGIC ### Hint
# MAGIC `DeltaTable.forPath(spark, path).alias("t").merge(batch1.alias("s"), "t.order_id = s.order_id")
# MAGIC .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()` is the standard idempotent upsert pattern.
# MAGIC
# MAGIC ### Expected Output
# MAGIC Naive append: row count doubles after the "retry". MERGE-based: row count stays identical after being run
# MAGIC twice with the same input — directly demonstrating why idempotent writes matter before enabling job
# MAGIC retries/spot-instance fault tolerance in production.
# MAGIC

# COMMAND ----------

# Local-only Delta setup (SKIP this cell on Free Edition — Delta is already configured there)
# pip install delta-spark --break-system-packages   # run in a terminal first if not installed

# from delta import configure_spark_with_delta_pip
# builder = (SparkSession.builder.appName("D8_Delta")
#            .master("local[4]")
#            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
#            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
# spark = configure_spark_with_delta_pip(builder).getOrCreate()
print("If using local Delta, rebuild `spark` per the commented code above, then continue.")


# COMMAND ----------

# Your answer — Scenario 11


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 12 — Query History & SQL Warehouses
# MAGIC **Tag: 🔴 THEORY / MCQ — DATABRICKS SQL WAREHOUSE SPECIFIC**  |  *Maps to D8_01 §2*
# MAGIC
# MAGIC ### Question
# MAGIC A dashboard query that ran yesterday shows a duration of **2ms** in Query History today, even though the
# MAGIC underlying table it reads has grown by 500,000 new rows since yesterday. What is the most likely explanation?
# MAGIC
# MAGIC **A.** The SQL Warehouse silently auto-scaled to an enormous size overnight.
# MAGIC **B.** The query result was served from the **Databricks SQL result cache** — it didn't actually re-scan the
# MAGIC growing table.
# MAGIC **C.** Photon made the query 1000x faster than normal execution.
# MAGIC **D.** The Query History UI has a display bug and the real duration was longer.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 12


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Databricks SQL caches identical query results (same query text + same underlying data
# MAGIC version, among other conditions). A near-zero duration with growing source data is the classic signature of
# MAGIC a **cache hit**, not a genuine performance win — the Query Profile for that run will explicitly show a
# MAGIC "used cached result" indicator. This is an important distinction for cost/performance analysis: don't credit
# MAGIC Photon or warehouse sizing for a result that was actually just served from cache. (See D8_01 §2.7 edge case
# MAGIC #2.)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 13 — System Tables: Billing & Cost Attribution
# MAGIC **Tag: 🔴 THEORY / MCQ — PAID ACCOUNT / ACCOUNT-ADMIN SPECIFIC**  |  *Maps to D8_02 §4*
# MAGIC
# MAGIC ### Question
# MAGIC Your finance team asks for a per-team cost breakdown of Databricks spend for the last quarter. You query
# MAGIC `system.billing.usage`, joined on `custom_tags['team']`, but **20% of the DBU-hours have a NULL team tag**
# MAGIC and can't be attributed to any team. What is the most likely root cause, and what is the correct fix going
# MAGIC forward?
# MAGIC
# MAGIC **A.** `system.billing.usage` is broken and should be re-enabled by an account admin.
# MAGIC **B.** Those clusters/jobs/warehouses were created **before** the tagging policy existed, or without the tag
# MAGIC at all — tags are not retroactive. Fix: enforce mandatory tags via **cluster policies** at creation time
# MAGIC going forward; historical untagged usage cannot be fixed retroactively.
# MAGIC **C.** Serverless workloads never support tagging, so nothing can be done.
# MAGIC **D.** The 20% gap is just normal system-table latency and will resolve itself within a few hours.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 13


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Tags on `system.billing.usage` reflect whatever tags existed on the cluster/job/warehouse
# MAGIC **at the time the usage occurred** — they are not backfilled retroactively if added later. The durable fix is
# MAGIC governance-level: use **cluster policies** to make required tags (e.g., `team`, `cost_center`) mandatory at
# MAGIC creation time, so all *future* usage is attributable. (D is wrong — usage-table latency is typically hours,
# MAGIC not a 20%-of-all-time gap; C is wrong — serverless tag support has historically lagged but isn't a blanket
# MAGIC "never"; A is a red herring — nothing is "broken," it's a data-completeness/governance issue.) See D8_02 §4.7
# MAGIC edge cases #2–#3 and D8_04 §11.7 edge case #3.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 14 — Choosing a Job Failure Alerting Strategy
# MAGIC **Tag: 🔴 THEORY / MCQ — MIXED (native notification = usable on Free Edition; concept applies broadly)**  |  *Maps to D8_02 §3.4 and D8_05 §14.3*
# MAGIC
# MAGIC ### Question
# MAGIC You are asked to build alerting that notifies on-call **for every job in the workspace failing**, without
# MAGIC having to individually configure notifications on each of the 40 existing jobs (and any future ones). Which
# MAGIC approach best satisfies this requirement?
# MAGIC
# MAGIC **A.** Add an email notification on each of the 40 jobs individually, and remember to add it to every new job
# MAGIC going forward.
# MAGIC **B.** Write a Databricks SQL **Alert** querying `system.lakeflow.job_run_timeline` for
# MAGIC `result_state = 'FAILED'` in a recent time window, scheduled every few minutes, with a shared notification
# MAGIC destination.
# MAGIC **C.** Enable Photon on all clusters so jobs fail less often.
# MAGIC **D.** Rely on users noticing their dashboards look stale.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 14


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: A single system-table-driven SQL Alert covers **every** job workspace-wide (or filterable
# MAGIC by team/tag), decoupled from any individual job's own configuration — new jobs are automatically covered
# MAGIC without extra setup, unlike option A which doesn't scale and is error-prone (easy to forget on a new job).
# MAGIC C is irrelevant to alerting (a performance lever, not a monitoring one) and doesn't guarantee zero failures
# MAGIC anyway. D is not a monitoring strategy at all. In practice, native per-job notifications (A) are still useful
# MAGIC as an *immediate, per-job* complement to the scalable system-table alert (B) — see D8_05 §14.3's "exam-ready
# MAGIC synthesis" for combining both.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 15 — Reading Cluster Metrics
# MAGIC **Tag: 🔴 THEORY / MCQ — CLASSIC CLUSTER SPECIFIC (not available on serverless/Free Edition)**  |  *Maps to D8_03 §5*
# MAGIC
# MAGIC ### Question
# MAGIC A job runs successfully but takes far longer than expected. You open the cluster's **Metrics** tab and see:
# MAGIC CPU utilization is consistently below 10% for the entire job duration, while network I/O shows sustained high
# MAGIC throughput. What does this pattern most strongly suggest?
# MAGIC
# MAGIC **A.** The job is CPU-bound; add Photon to speed up compute.
# MAGIC **B.** The job is likely **I/O-bound** — e.g., a shuffle-heavy or small-file-heavy workload, or a slow
# MAGIC external source (JDBC/API) — since the CPUs are mostly idle while network is saturated.
# MAGIC **C.** The cluster is oversized and should be scaled down to save cost, with no performance impact expected.
# MAGIC **D.** This pattern always indicates data skew.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 15


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Low CPU + high network I/O = the CPUs are waiting on data movement, not doing compute work —
# MAGIC classic signature of an I/O-bound stage (heavy shuffle, many small files, or a slow external read). Photon (A)
# MAGIC accelerates compute-bound operators and won't help a workload that's waiting on I/O. C is a trap: yes, the
# MAGIC cluster might be underutilized on CPU, but downsizing without addressing the I/O bottleneck could make things
# MAGIC worse (less network/memory headroom); the right first step is diagnosing *why* I/O is the bottleneck (small
# MAGIC files → `OPTIMIZE`; heavy shuffle → address skew/partitioning) before touching cluster size. D is too narrow —
# MAGIC skew is one possible cause of shuffle-heavy I/O, but not the only one (e.g., reading many tiny files is
# MAGIC equally consistent with this pattern and has nothing to do with skew). See D8_03 §5.2 and §5.5.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 16 — Photon Cost/Performance Reasoning
# MAGIC **Tag: 🔴 THEORY / MCQ — PAID / PHOTON-RUNTIME SPECIFIC (not available in OSS Spark locally)**  |  *Maps to D8_03 §8*
# MAGIC
# MAGIC ### Question
# MAGIC A team enables Photon on a job cluster running a pipeline that is **90% custom Python `UDF` row-by-row
# MAGIC logic** with very little native SQL/DataFrame transformation. After enabling Photon, their DBU cost per run
# MAGIC **increases** with no meaningful runtime improvement. What is the best explanation?
# MAGIC
# MAGIC **A.** Photon is broken on their account and should be disabled workspace-wide.
# MAGIC **B.** Photon accelerates native, vectorizable relational operators (scans, filters, joins, aggregations) —
# MAGIC it does **not** accelerate arbitrary row-by-row Python UDF logic, which still runs via standard Python/JVM
# MAGIC execution. Since most of this pipeline's time is spent inside UDFs, Photon's higher per-DBU-hour rate isn't
# MAGIC offset by a runtime win.
# MAGIC **C.** Photon should always be enabled regardless of workload shape because it's "generally faster."
# MAGIC **D.** Photon only works on SQL Warehouses, never on job clusters, so it silently did nothing.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 16


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Photon's speedups apply to the relational/vectorizable parts of a plan (scan, filter, join,
# MAGIC aggregate). Custom Python UDF bodies are opaque, row-by-row user code that Photon cannot vectorize — that
# MAGIC portion of the pipeline sees no benefit, while the cluster still pays Photon's higher per-DBU-hour rate. The
# MAGIC correct lesson is to **profile before enabling** (D8_03 §8.6 edge case #1) and consider rewriting UDF-heavy
# MAGIC logic as native DataFrame/SQL operations or vectorized `pandas_udf`s where possible before paying the Photon
# MAGIC premium. D is factually wrong — Photon is available on job/all-purpose clusters too, not just SQL Warehouses.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 17 — Cluster Sizing & Autoscaling Strategy
# MAGIC **Tag: 🔴 THEORY / MCQ — CLASSIC CLUSTER / PAID SPECIFIC**  |  *Maps to D8_04 §9*
# MAGIC
# MAGIC ### Question
# MAGIC A job has a strict **10-minute SLA** and runs every 5 minutes on a small, highly predictable input volume.
# MAGIC Currently it uses an autoscaling job cluster with `min_workers=1, max_workers=20`. It frequently breaches the
# MAGIC SLA. What is the most likely issue, and the best fix?
# MAGIC
# MAGIC **A.** The max_workers is too low; raise it to 50.
# MAGIC **B.** Autoscaling **ramp-up latency** (provisioning new nodes takes time) is eating into the tight SLA on
# MAGIC every single run, especially starting from `min_workers=1`. For a short, latency-sensitive, predictable-load
# MAGIC job, a **fixed-size cluster** sized to the known typical load (no autoscale ramp-up wait) is usually faster
# MAGIC and simpler than autoscaling.
# MAGIC **C.** Switch to all-purpose compute instead of a job cluster — that will fix the SLA.
# MAGIC **D.** Enable spot instances to make it cheaper; cost is the real problem here, not speed.
# MAGIC **E.** none of these fix it — SLA breaches are unavoidable with job clusters.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 17


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Autoscaling is best suited to **long-running, variable-load** jobs where ramp-up latency is
# MAGIC a small fraction of total runtime. For a short (needs to finish in 10 minutes), *predictable*-volume job
# MAGIC running frequently, the scale-up delay from `min_workers=1` can itself consume a meaningful chunk of the SLA
# MAGIC on every run. A right-sized **fixed cluster** (or a much higher `min_workers` floor matching the known typical
# MAGIC load) avoids that repeated ramp-up tax entirely. A doesn't address the root cause (it's not about max
# MAGIC capacity, it's about time-to-reach-capacity). C is irrelevant — cluster *type* (job vs all-purpose) affects
# MAGIC cost/rate, not startup ramp speed in this way, and job cluster is already the cost-correct choice. D confuses
# MAGIC a cost lever with a latency problem. See D8_04 §9.5 edge case #1.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 18 — Spot vs On-Demand Instance Mix
# MAGIC **Tag: 🔴 THEORY / MCQ — CLOUD INFRA BILLING SPECIFIC**  |  *Maps to D8_04 §10*
# MAGIC
# MAGIC ### Question
# MAGIC A team configures a job cluster with **both the driver and all workers on spot instances** to maximize cost
# MAGIC savings for a nightly batch job. During a particularly busy night for spot capacity in their region, the
# MAGIC **driver node** gets reclaimed mid-job. What happens, and what is the correct production best practice going
# MAGIC forward?
# MAGIC
# MAGIC **A.** Spark automatically fails over to a new driver seamlessly with no data loss — this is standard
# MAGIC behavior, no config change needed.
# MAGIC **B.** The entire job fails and cannot recover meaningfully — the driver holds critical job state and Spark
# MAGIC has no mechanism to "fail over" a lost driver mid-job. Best practice: **always keep the driver on-demand**;
# MAGIC only put **workers** on spot (optionally with spot-to-on-demand fallback).
# MAGIC **C.** Only the affected worker's tasks are lost; the job continues normally since Spark treats the driver
# MAGIC like any other node.
# MAGIC **D.** This only matters for streaming jobs, not batch jobs.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 18


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: The driver coordinates the entire application and holds state that cannot be reconstructed
# MAGIC by simply retrying a task — losing it kills the job outright, unlike losing a worker (whose lost partitions
# MAGIC Spark *can* recompute from lineage). This is precisely why the standard best practice (D8_04 §10.3) is
# MAGIC **driver always on-demand, workers spot** (with optional fallback-to-on-demand for resilience). A and C
# MAGIC misstate how Spark's fault tolerance works — it protects against *worker* loss, not driver loss. D is wrong —
# MAGIC this driver-loss risk applies equally to batch and streaming jobs; if anything it's slightly more forgiving
# MAGIC for batch (just rerun the whole job) than for a long-running stateful stream.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 19 — DBU Cost Awareness Across Compute Types
# MAGIC **Tag: 🔴 THEORY / MCQ — BILLING/PRICING SPECIFIC**  |  *Maps to D8_04 §11*
# MAGIC
# MAGIC ### Question
# MAGIC A data engineer runs their production nightly ETL pipeline on an **all-purpose interactive cluster** because
# MAGIC "it was already running and convenient." A colleague suggests switching to a **job cluster** instead purely
# MAGIC for cost reasons, with no other code changes. Why is this a valid cost optimization, independent of any
# MAGIC performance change?
# MAGIC
# MAGIC **A.** Job clusters are always faster than all-purpose clusters, so runtime drops and cost drops with it.
# MAGIC **B.** All-purpose (interactive) compute carries a **higher DBU rate** than Jobs compute, and — separately —
# MAGIC an all-purpose cluster left running/shared invites **idle cost** between runs, whereas a job cluster spins up
# MAGIC for the run and terminates immediately after, eliminating idle cost entirely.
# MAGIC **C.** Job clusters get free Photon acceleration that all-purpose clusters don't.
# MAGIC **D.** There is no cost difference; the suggestion is based on a myth.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 19


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: Two independent cost factors both favor job clusters for production automation: (1) the
# MAGIC **per-DBU rate itself** is typically lower for Jobs Compute than All-Purpose Compute, and (2) job clusters are
# MAGIC created fresh per run and terminated immediately after, so there's no risk of idle billing between scheduled
# MAGIC runs the way a persistent all-purpose cluster (especially one shared/left running by habit) can accrue. A is
# MAGIC not necessarily true — performance is independent of cluster *type* naming; it's driven by node type/config.
# MAGIC C is false — Photon availability is a runtime/toggle choice, not tied to cluster type. D is simply incorrect
# MAGIC given the documented rate and idle-cost differences (D8_04 §11.2, §11.3 point 1).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Scenario 20 — Lakehouse Monitoring vs. Job-Run Status vs. DLT Expectations
# MAGIC **Tag: 🔴 THEORY / MCQ — UNITY CATALOG / PAID-TIER FEATURE**  |  *Maps to D8_05 §13*
# MAGIC
# MAGIC ### Question
# MAGIC A nightly ingestion job reports **"Succeeded"** in the Workflows UI every night for two weeks. In week three,
# MAGIC a downstream analyst notices a critical `customer_id` column has been **95% NULL** for the past 5 days, which
# MAGIC silently broke several dashboards. What does this scenario best illustrate, and which Databricks capability
# MAGIC is specifically designed to catch this class of problem automatically?
# MAGIC
# MAGIC **A.** Job-run "Succeeded" status guarantees data correctness, so this must be a dashboard bug, not a
# MAGIC pipeline problem.
# MAGIC **B.** Job-run status only reflects **process success** (no exception, exit code 0), not **data quality** —
# MAGIC it will never catch a silent data-shape regression like a NULL spike. **Lakehouse Monitoring** (automatic
# MAGIC statistical profiling + drift detection on Unity Catalog tables) is specifically designed to catch exactly
# MAGIC this kind of issue automatically, without hand-written assertions.
# MAGIC **C.** This can only be prevented by increasing the cluster size.
# MAGIC **D.** Query History would have caught this automatically with no extra configuration needed.
# MAGIC
# MAGIC ### Your Answer (write below, then compare)
# MAGIC

# COMMAND ----------

# Your answer (letter + reasoning) — Scenario 20


# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation**: This is the exact conceptual gap D8_05 §13.2 highlights: a "Succeeded" job run only tells
# MAGIC you the *code ran without throwing an exception* — it says nothing about whether the *data* it produced is
# MAGIC still trustworthy. Lakehouse Monitoring exists precisely to close this gap by automatically tracking
# MAGIC column-level statistics (null rate, distinct count, distribution) and **drift** over time/vs. baseline on
# MAGIC Unity Catalog tables, flagging exactly this kind of silent regression without anyone having to hand-write a
# MAGIC null-rate assertion. (Delta Live Tables `expect` expectations are the complementary *hand-written, rule-based*
# MAGIC alternative — also valid, but not what's being asked here as the *automatic, statistical* answer.) C and D are
# MAGIC both irrelevant to this specific failure mode — cluster size doesn't detect data quality issues, and Query
# MAGIC History logs query performance/text, not column-level statistical drift.
# MAGIC