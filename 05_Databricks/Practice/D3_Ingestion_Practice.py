# Databricks notebook source
# MAGIC %md
# MAGIC # D3 — Data Ingestion Practice Notebook
# MAGIC ### COPY INTO · Auto Loader · Lakeflow Connect
# MAGIC **Databricks Certified Data Engineer Associate — Domain: Data Ingestion & Loading (21%)**
# MAGIC
# MAGIC This notebook has **25 hands-on ingestion exercises** + **10 scenario-based exam questions**.
# MAGIC
# MAGIC ## How to read the tags
# MAGIC Every exercise is tagged so you know exactly where to run it:
# MAGIC
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 **LOCAL** | Runs fully in this local PySpark + Jupyter setup. No Databricks account needed. |
# MAGIC | 🔵 **FREE EDITION** | Requires Databricks (Free Edition is enough — uses Volumes, no BYO cloud storage needed). |
# MAGIC | 🟠 **PAID / ENTERPRISE ONLY** | Feature requires a paid workspace, cloud IAM permissions, or licensed connector — **not hands-on testable**, given as a theory/MCQ question instead, with a fully worked explanation. |
# MAGIC
# MAGIC ## Structure of every exercise
# MAGIC 1. **Dataset / Setup** (if needed) — a shared or exercise-specific code cell to create sample data.
# MAGIC 2. **Question** — what to build, in plain English.
# MAGIC 3. **Hint** — nudges you toward the right API/option without giving the full answer.
# MAGIC 4. **Expected Output** — what you should see if you got it right.
# MAGIC 5. **Your turn** — an empty cell for you to write and run your solution.
# MAGIC 6. For theory/MCQ items: the question + 4 options, then a separate **Answer & Explanation** cell.
# MAGIC
# MAGIC > Tip: Run cells top to bottom. Section 0 sets up your local SparkSession and sample data folders used throughout the notebook.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 0 — Environment Setup  🟢 LOCAL
# MAGIC
# MAGIC Run this once at the start of your session. It creates:
# MAGIC - A local SparkSession (with Delta Lake support)
# MAGIC - A local folder structure that mimics a Databricks landing-zone / Volume path, so every exercise below
# MAGIC   that says `data/...` maps conceptually to `/Volumes/main/...` on Databricks.
# MAGIC
# MAGIC **Prerequisite (local only):** `pip install pyspark delta-spark --break-system-packages`
# MAGIC

# COMMAND ----------

# 🟢 LOCAL SETUP — run this first
import os, shutil, json, time
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder
           .appName("D3-Ingestion-Practice")
           .master("local[*]")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "d3_practice_data"
if os.path.exists(BASE):
    shutil.rmtree(BASE)
os.makedirs(BASE, exist_ok=True)

print("Spark version:", spark.version)
print("Base practice folder:", os.path.abspath(BASE))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataset — synthetic `orders` source files (used across Section 1 & 2)
# MAGIC
# MAGIC Run the cell below to generate a small landing zone of JSON order files, mimicking daily drops from
# MAGIC an upstream ERP system. Each file represents one micro-batch of "new" orders.
# MAGIC

# COMMAND ----------

# 🟢 LOCAL — Dataset setup: synthetic orders landing zone
import os, json, random
from datetime import datetime, timedelta

landing = f"{BASE}/landing/source_system=erp/object=orders/ingest_date=2026-09-23"
os.makedirs(landing, exist_ok=True)

def make_orders(start_id, n):
    return [
        {
            "order_id": start_id + i,
            "customer": random.choice(["acme_corp", "globex", "initech", "umbrella"]),
            "amount": round(random.uniform(10, 500), 2),
            "order_ts": (datetime(2026,9,23) + timedelta(minutes=i)).isoformat()
        }
        for i in range(n)
    ]

# Batch 1: first drop of files
with open(f"{landing}/orders_batch01.json", "w") as f:
    for row in make_orders(1, 20):
        f.write(json.dumps(row) + "\n")

print("Created batch01 with 20 orders at:", landing)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 1 — Batch vs Incremental Ingestion & `COPY INTO`
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1 — 🟢 LOCAL: Demonstrate the duplicate-row problem in naive batch ingestion
# MAGIC
# MAGIC **Question:** Write a plain batch job that reads *all* JSON files under the `orders` landing folder and
# MAGIC appends them to a Delta table at `d3_practice_data/bronze/orders_naive`. Run your cell **twice in a row**
# MAGIC and then count the rows in the table.
# MAGIC
# MAGIC **Hint:** Use `spark.read.json(landing_path)` and `.write.format("delta").mode("append").save(path)`.
# MAGIC No dedup logic — that's the point of this exercise.
# MAGIC
# MAGIC **Expected Output:** After running the cell **once**, the table has 20 rows. After running it **again**
# MAGIC without changing the source files, it has **40 rows** — duplicates! This is exactly the problem
# MAGIC idempotent tools (`COPY INTO`, Auto Loader) solve.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 1


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2 — 🟢 LOCAL: Fix Exercise 1 with a "poor-man's COPY INTO" idempotent loader
# MAGIC
# MAGIC **Question:** Build a small Python function that tracks which files have already been loaded (in a local
# MAGIC JSON "processed log" file) and only reads/appends **new** files. Run it twice — the second run should
# MAGIC add **zero** new rows.
# MAGIC
# MAGIC **Hint:** List files with `os.listdir()`, diff against a `processed_files.json` set, only
# MAGIC `spark.read.json([new_file_paths])` on the new files, then update the log.
# MAGIC
# MAGIC **Expected Output:** First run → 20 rows added. Second run (no new files) → 0 rows added, and a printed
# MAGIC message like `"No new files — idempotent no-op, just like COPY INTO"`.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 2


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3 — 🔵 FREE EDITION: Real `COPY INTO` syntax against a Unity Catalog Volume
# MAGIC
# MAGIC **Question:** On Databricks Free Edition, create a Volume (`main.bronze.landing_zone`), upload a sample
# MAGIC JSON file of orders into it, then write a `COPY INTO` statement that loads it into
# MAGIC `main.bronze.orders`.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```sql
# MAGIC CREATE VOLUME IF NOT EXISTS main.bronze.landing_zone;
# MAGIC ```
# MAGIC then in a Python cell:
# MAGIC ```python
# MAGIC spark.sql("COPY INTO main.bronze.orders FROM '/Volumes/main/bronze/landing_zone/orders/' FILEFORMAT = JSON")
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** `main.bronze.orders` table is created (if it didn't exist) and populated with your
# MAGIC uploaded rows. Running the exact same `COPY INTO` statement again adds **0** additional rows.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 3 (run on Databricks Free Edition, not local)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4 — 🔵 MCQ (theory): How does `COPY INTO` achieve idempotency?
# MAGIC
# MAGIC **Scenario:** You run the exact same `COPY INTO` statement three times in a row against the same source
# MAGIC folder, with no new files added between runs.
# MAGIC
# MAGIC **Question:** What mechanism prevents duplicate rows from being inserted on the 2nd and 3rd runs?
# MAGIC
# MAGIC - A) `COPY INTO` computes a hash of every row's content and skips rows with duplicate hashes
# MAGIC - B) `COPY INTO` tracks which **source files** have already been successfully loaded into the target table via Delta's transaction log, and skips already-loaded files
# MAGIC - C) `COPY INTO` truncates the target table before every run, so duplicates are impossible by design
# MAGIC - D) `COPY INTO` requires you to manually pass a `WHERE file_id NOT IN (...)` clause every time
# MAGIC

# COMMAND ----------

# Your answer — Exercise 4 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 4**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC `COPY INTO` maintains ingestion metadata in the Delta transaction log (`_delta_log`) of the target table,
# MAGIC recording exactly which source files have already been committed. On each run it lists the source
# MAGIC location, diffs against that record, and only reads/loads genuinely new files — already-loaded files are
# MAGIC silently skipped. This is **file-level** tracking, not row-content hashing (A is wrong), it does **not**
# MAGIC truncate the table (C is wrong — that would lose existing data and isn't COPY INTO's default `force=false`
# MAGIC behavior), and no manual filtering clause is needed (D is wrong — this is fully automatic).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5 — 🔵 FREE EDITION: `COPY INTO` with `mergeSchema` (schema drift)
# MAGIC
# MAGIC **Question:** Upload a **second** JSON file to the same Volume path, this time with an **extra column**
# MAGIC (e.g., `discount_pct`) that wasn't in the first file. Run `COPY INTO` again with
# MAGIC `COPY_OPTIONS ('mergeSchema' = 'true')`. Check the target table's schema afterward.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```sql
# MAGIC COPY INTO main.bronze.orders
# MAGIC FROM '/Volumes/main/bronze/landing_zone/orders/'
# MAGIC FILEFORMAT = JSON
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true');
# MAGIC ```
# MAGIC Then `DESCRIBE TABLE main.bronze.orders;`
# MAGIC
# MAGIC **Expected Output:** The table now has a new `discount_pct` column (NULL for rows from the first file,
# MAGIC populated for rows from the second file). Without `mergeSchema='true'`, this run would have **failed**
# MAGIC with a schema mismatch error.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 5 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6 — 🟠 MCQ (theory): COPY INTO vs Auto Loader at scale
# MAGIC
# MAGIC **Scenario:** Your team's landing zone has grown to **8 million files** accumulated over 2 years, with
# MAGIC roughly 50,000 new files arriving per day. A junior engineer's `COPY INTO`-based daily job has slowed from
# MAGIC 5 minutes to over 2 hours.
# MAGIC
# MAGIC **Question:** What is the most likely root cause, and the recommended fix?
# MAGIC
# MAGIC - A) `COPY INTO` has a hard 1-million-file limit and is now silently failing; switch to `Lakeflow Connect`
# MAGIC - B) `COPY INTO` re-lists the entire source directory on every run; the listing cost now dominates runtime — migrate to Auto Loader, which tracks new files incrementally (or uses file notifications) instead of re-listing everything
# MAGIC - C) The Delta table has too many small files; run `OPTIMIZE` and the COPY INTO runtime will return to normal
# MAGIC - D) This is expected and unavoidable — all Databricks ingestion tools degrade linearly with total historical file count
# MAGIC

# COMMAND ----------

# Your answer — Exercise 6


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 6**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC `COPY INTO` performs a fresh listing of the source location on every invocation to determine which files
# MAGIC are new. As total file count grows into the millions, this listing operation itself becomes the
# MAGIC bottleneck — even though only ~50,000 files per day are actually new. Auto Loader is purpose-built for
# MAGIC this: in directory-listing mode it tracks progress incrementally via the checkpoint (avoiding a full
# MAGIC re-list), and in file-notification mode it's told about new files via a cloud event queue, avoiding
# MAGIC listing almost entirely. `OPTIMIZE` (C) helps *query* performance on the target table, not *ingestion*
# MAGIC listing cost — unrelated to this symptom. There's no such file-count hard limit (A), and this is very
# MAGIC much a known, solvable, well-documented issue (D is wrong).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7 — 🔵 FREE EDITION: Force-reload with `COPY_OPTIONS ('force' = 'true')`
# MAGIC
# MAGIC **Question:** Suppose you discover a bug in your transformation logic and need to reprocess a specific
# MAGIC file you already ingested. Use `PATTERN` to scope `COPY INTO` to just that file, combined with
# MAGIC `force = true`, and verify the row count increases by the reprocessed file's row count (not the whole
# MAGIC folder's).
# MAGIC
# MAGIC **Hint:**
# MAGIC ```sql
# MAGIC COPY INTO main.bronze.orders
# MAGIC FROM '/Volumes/main/bronze/landing_zone/orders/'
# MAGIC FILEFORMAT = JSON
# MAGIC PATTERN = 'orders_batch01.json'
# MAGIC COPY_OPTIONS ('force' = 'true');
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** Only rows from `orders_batch01.json` are re-appended (so if that file had 20 rows,
# MAGIC the table grows by 20 — resulting in duplicates of that file's rows, since `force` intentionally bypasses
# MAGIC idempotency). This demonstrates why `force` should always be scoped tightly with `PATTERN`.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 7 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 8 — 🟢 LOCAL: Add ingestion metadata columns during load
# MAGIC
# MAGIC **Question:** Modify your Exercise 2 loader so that every row written to the bronze table also includes
# MAGIC `_source_file` (the file name it came from) and `_ingested_at` (a load timestamp). This mirrors what the
# MAGIC `FROM (SELECT ...)` clause of `COPY INTO` lets you do on Databricks.
# MAGIC
# MAGIC **Hint:** Use `input_file_name()` (or track the filename manually in local Python since
# MAGIC `input_file_name()` behaves differently outside distributed cloud storage) and
# MAGIC `current_timestamp()` / `datetime.now()`.
# MAGIC
# MAGIC **Expected Output:** Querying the bronze Delta table shows two new metadata columns populated for every
# MAGIC row, letting you trace any row back to its exact source file and load time.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 8


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 2 — Auto Loader (`cloudFiles`)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 9 — 🟢 LOCAL: Structured Streaming file source (the OSS equivalent of Auto Loader's engine)
# MAGIC
# MAGIC **Question:** Build a `readStream` job using the plain `"json"` file source (not `cloudFiles` — that's
# MAGIC Databricks-only) against the `orders` landing folder, with an explicit schema, writing to
# MAGIC `d3_practice_data/bronze/orders_stream` using `trigger(availableNow=True)` and a checkpoint at
# MAGIC `d3_practice_data/checkpoints/orders_stream`.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```python
# MAGIC schema = "order_id INT, customer STRING, amount DOUBLE, order_ts TIMESTAMP"
# MAGIC df = spark.readStream.format("json").schema(schema).load(landing_path)
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** The stream processes the existing files once and stops (because of
# MAGIC `availableNow=True`), writing a Delta table you can query immediately after `query.awaitTermination()`
# MAGIC returns.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 9


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 10 — 🟢 LOCAL: Prove checkpoint-based incremental behavior
# MAGIC
# MAGIC **Question:** Re-run your Exercise 9 stream a second time with **no new files added**. Then add a brand
# MAGIC new JSON file to the landing folder and run it a **third** time.
# MAGIC
# MAGIC **Hint:** Query `spark.read.format("delta").load(...).count()` after each run to observe row counts.
# MAGIC
# MAGIC **Expected Output:** Run 2 → row count unchanged (0 new rows processed, thanks to the checkpoint). Run 3
# MAGIC → row count increases by exactly the new file's row count. This is the same underlying mechanism
# MAGIC (checkpoint tracks progress) that Auto Loader's `cloudFiles` source uses on Databricks.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 10


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 11 — 🔵 FREE EDITION: Real Auto Loader (`cloudFiles`) against a Volume
# MAGIC
# MAGIC **Question:** On Databricks Free Edition, point `cloudFiles` at your `main.bronze.landing_zone` Volume
# MAGIC path, with `cloudFiles.schemaLocation` set to a subfolder of that Volume, and
# MAGIC `cloudFiles.inferColumnTypes = true`. Use `trigger(availableNow=True)` and write to
# MAGIC `main.bronze.orders_autoloader`.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```python
# MAGIC df = (spark.readStream.format("cloudFiles")
# MAGIC       .option("cloudFiles.format", "json")
# MAGIC       .option("cloudFiles.inferColumnTypes", "true")
# MAGIC       .option("cloudFiles.schemaLocation", "/Volumes/main/bronze/_schemas/orders_al")
# MAGIC       .load("/Volumes/main/bronze/landing_zone/orders/"))
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** A new managed Delta table `main.bronze.orders_autoloader` populated with correctly
# MAGIC typed columns (not all STRING) — confirming `inferColumnTypes` worked. Check `DESCRIBE TABLE` to verify
# MAGIC types.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 11 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 12 — 🔵 FREE EDITION: Trigger schema evolution (`addNewColumns`, the default)
# MAGIC
# MAGIC **Question:** With your Exercise 11 stream stopped, upload a new file to the Volume that has an extra
# MAGIC column (e.g., `shipping_country`). Restart the same stream (same `checkpointLocation`/`schemaLocation`).
# MAGIC
# MAGIC **Hint:** Don't set `cloudFiles.schemaEvolutionMode` explicitly — leave the default.
# MAGIC
# MAGIC **Expected Output:** The stream run **fails** the first time it encounters the new column, with an error
# MAGIC indicating the schema changed. Restarting the stream a second time succeeds, and the target table now
# MAGIC includes `shipping_country`. This proves `addNewColumns` mode stops the stream once, rather than silently
# MAGIC evolving.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 12 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 13 — 🔵 MCQ (theory): Choosing a schema evolution mode
# MAGIC
# MAGIC **Scenario:** You operate a 24/7 near-real-time Auto Loader pipeline feeding a dashboard that must never
# MAGIC have ingestion downtime, even if upstream occasionally adds unexpected fields. You're fine with
# MAGIC occasionally reviewing unexpected data manually after the fact.
# MAGIC
# MAGIC **Question:** Which `cloudFiles.schemaEvolutionMode` best fits this requirement?
# MAGIC
# MAGIC - A) `addNewColumns` (the default)
# MAGIC - B) `failOnNewColumns`
# MAGIC - C) `rescue`
# MAGIC - D) `none`
# MAGIC

# COMMAND ----------

# Your answer — Exercise 13


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 13**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC `rescue` mode routes any new/unexpected columns into the `_rescued_data` column instead of stopping the
# MAGIC stream — exactly what's needed for an always-on, zero-downtime pipeline. `addNewColumns` (A) would stop
# MAGIC the stream on the very first unexpected column, violating the "never have downtime" requirement.
# MAGIC `failOnNewColumns` (B) is even stricter (fails and does not auto-update schema). `none` (D) would silently
# MAGIC **drop** the new data entirely, not rescue it — unacceptable if you still want to review it later.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 14 — 🔵 FREE EDITION: Inspect `_rescued_data`
# MAGIC
# MAGIC **Question:** Set `cloudFiles.schemaEvolutionMode` to `"rescue"` on a fresh stream/table. Upload a file
# MAGIC with a deliberately mismatched type (e.g., `amount` as a string `"not_a_number"` instead of a double).
# MAGIC Query the target table's `_rescued_data` column for that row.
# MAGIC
# MAGIC **Hint:** `.option("cloudFiles.schemaEvolutionMode", "rescue")`. Query with
# MAGIC `SELECT order_id, _rescued_data FROM main.bronze.orders_rescue WHERE _rescued_data IS NOT NULL;`
# MAGIC
# MAGIC **Expected Output:** The mismatched row still lands in the table (not dropped), with `_rescued_data`
# MAGIC containing a JSON string capturing the original offending field/value — proving no data loss occurred.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 14 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 15 — 🟠 MCQ (theory): File notification vs directory listing
# MAGIC
# MAGIC **Scenario:** A retail company ingests **50 million+ small event files per day** from IoT point-of-sale
# MAGIC devices across thousands of stores, arriving continuously throughout the day. Their current
# MAGIC directory-listing-mode Auto Loader pipeline is falling behind, with growing end-to-end latency.
# MAGIC
# MAGIC **Question:** What is the recommended change, and what does it require?
# MAGIC
# MAGIC - A) Switch to `COPY INTO` — it's simpler and will scale better than Auto Loader at this volume
# MAGIC - B) Switch Auto Loader to file notification mode (`cloudFiles.useNotifications = true`), which requires cloud-provider event infrastructure (e.g., SQS on AWS, Event Grid on Azure) and appropriate IAM/RBAC permissions, but avoids repeated directory listing and scales to very high file-arrival rates with lower latency
# MAGIC - C) Nothing can be done — Auto Loader has a hard limit of ~1 million files/day regardless of mode
# MAGIC - D) Reduce `maxFilesPerTrigger` to 1 so each file is processed individually as fast as possible
# MAGIC

# COMMAND ----------

# Your answer — Exercise 15


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 15**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC This is precisely the scenario file notification mode is designed for: very high file counts/arrival
# MAGIC rates where directory listing cost and latency become the bottleneck. It trades added infra
# MAGIC (cloud-native event queue + permissions) for near-constant, low-latency "told about new files" behavior
# MAGIC instead of repeated listing. `COPY INTO` (A) would be *worse* here, not better — it re-lists on every run
# MAGIC with no incremental tracking at all. There's no hard daily file limit (C). Lowering
# MAGIC `maxFilesPerTrigger` (D) would *increase* the number of micro-batches and overhead, making latency worse,
# MAGIC not better — it controls batch size, not the listing bottleneck.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 16 — 🟢 LOCAL: Simulate a checkpoint reset and observe full reprocessing
# MAGIC
# MAGIC **Question:** Delete the checkpoint folder from Exercise 9/10 and re-run the same stream against the
# MAGIC **same** (unchanged) landing folder and target table path (don't drop the target table first).
# MAGIC
# MAGIC **Hint:** `shutil.rmtree(checkpoint_path)` before re-running.
# MAGIC
# MAGIC **Expected Output:** All files are reprocessed from scratch (since the stream has no memory of what it
# MAGIC already loaded), and because the target Delta table wasn't truncated, you now have **duplicate rows** for
# MAGIC every previously-ingested record. This demonstrates why checkpoint deletion is a deliberate, risky
# MAGIC operation — it's a valid way to force a full backfill, but only if you also reset/truncate the target.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 16


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 3 — Lakeflow Connect, External Locations, Storage Credentials & Volumes
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 17 — 🟠 MCQ (theory): Auto Loader vs Lakeflow Connect
# MAGIC
# MAGIC **Scenario:** Your company wants to replicate the `Accounts` and `Opportunities` objects from **Salesforce**
# MAGIC into Delta tables, kept reasonably fresh (every 15 minutes), including capturing updates and deletes made
# MAGIC in Salesforce.
# MAGIC
# MAGIC **Question:** What is the most appropriate ingestion approach?
# MAGIC
# MAGIC - A) Auto Loader (`cloudFiles`), since it handles all file-based ingestion needs
# MAGIC - B) `COPY INTO`, scheduled every 15 minutes
# MAGIC - C) Lakeflow Connect's managed Salesforce connector, which handles authentication, extraction, and change tracking without custom code
# MAGIC - D) A custom PySpark job using the `requests` library to call the Salesforce REST API directly
# MAGIC

# COMMAND ----------

# Your answer — Exercise 17


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 17**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC Salesforce is a SaaS application, not a file-based or cloud-storage source — there are no "files" for
# MAGIC Auto Loader or `COPY INTO` to read (A and B are wrong; those tools operate on cloud object storage/Volumes).
# MAGIC Lakeflow Connect's managed connectors exist exactly for this case: authenticated, incremental extraction
# MAGIC from SaaS/DB systems, including update/delete tracking, without hand-building API pagination, OAuth
# MAGIC refresh, or CDC logic yourself. D would technically work but requires you to build and maintain everything
# MAGIC Lakeflow Connect already provides — not the recommended or exam-preferred answer.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 18 — 🟠 MCQ (theory): Storage Credential vs External Location
# MAGIC
# MAGIC **Question:** In Unity Catalog, what is the correct relationship between a **Storage Credential** and an
# MAGIC **External Location**?
# MAGIC
# MAGIC - A) They are two names for the same object; either term can be used interchangeably
# MAGIC - B) A Storage Credential defines *who/how* to authenticate to cloud storage (e.g., a managed identity); an External Location maps a specific storage *path* to a Storage Credential and applies Unity Catalog access grants at that path
# MAGIC - C) An External Location is created first, and a Storage Credential is automatically generated from it
# MAGIC - D) Storage Credentials are only used for Volumes; External Locations are only used for external tables
# MAGIC

# COMMAND ----------

# Your answer — Exercise 18


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 18**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC A Storage Credential is purely about **authentication** — the cloud identity (IAM role, managed identity,
# MAGIC service principal, service account) Databricks uses to access storage. An External Location binds that
# MAGIC credential to a **specific path**, and is the object you actually `GRANT READ FILES` / `WRITE FILES` on to
# MAGIC control who in Unity Catalog can use that path. They are distinct, related objects (A is wrong), created
# MAGIC credential-first (C is backwards), and both can back Volumes *and* external tables (D is an artificial
# MAGIC restriction that doesn't exist).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 19 — 🔵 FREE EDITION: Create and use a Volume
# MAGIC
# MAGIC **Question:** Create a managed Volume `main.bronze.practice_volume`, upload a small CSV file into it via
# MAGIC the Catalog Explorer UI (or `%fs cp` / `dbutils.fs.cp`), then read it directly with `spark.read.csv(...)`
# MAGIC using the `/Volumes/...` path.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```sql
# MAGIC CREATE VOLUME IF NOT EXISTS main.bronze.practice_volume;
# MAGIC ```
# MAGIC ```python
# MAGIC df = spark.read.option("header", "true").csv("/Volumes/main/bronze/practice_volume/sample.csv")
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** The DataFrame loads successfully and `df.show()` displays your uploaded rows,
# MAGIC proving the Volume path is a fully functional, governed file location.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 19 (Databricks Free Edition)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 20 — 🟢 LOCAL (optional, needs local Postgres/MySQL): JDBC read as a Lakeflow Connect conceptual analog
# MAGIC
# MAGIC **Question:** If you have Docker available, spin up a local Postgres container, create a small `orders`
# MAGIC table, and read it into Spark via the JDBC data source. This is **not** Lakeflow Connect (which is
# MAGIC managed/no-code), but it shows the destination shape (a Delta table from a non-file source).
# MAGIC
# MAGIC **Hint:**
# MAGIC ```bash
# MAGIC docker run --name pg-practice -e POSTGRES_PASSWORD=postgres -p 5432:5432 -d postgres
# MAGIC ```
# MAGIC ```python
# MAGIC df = (spark.read.format("jdbc")
# MAGIC       .option("url", "jdbc:postgresql://localhost:5432/postgres")
# MAGIC       .option("dbtable", "orders")
# MAGIC       .option("user", "postgres").option("password", "postgres")
# MAGIC       .load())
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** A DataFrame populated from your Postgres table, then written to
# MAGIC `d3_practice_data/bronze/orders_from_pg` as Delta. If Docker isn't available, skip this exercise — it's
# MAGIC optional and illustrative only.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 20 (optional, local Docker required)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 21 — 🟠 MCQ (theory): Managed vs External Volumes
# MAGIC
# MAGIC **Scenario:** You `DROP VOLUME` on two different volumes: `main.bronze.managed_vol` (a Managed Volume)
# MAGIC and `main.bronze.external_vol` (an External Volume pointing at your own ADLS container via an External
# MAGIC Location).
# MAGIC
# MAGIC **Question:** What happens to the underlying files in each case?
# MAGIC
# MAGIC - A) Both cases permanently delete the underlying files
# MAGIC - B) Neither case deletes underlying files — Unity Catalog never deletes physical data
# MAGIC - C) Dropping the Managed Volume deletes its underlying files (Databricks owns that storage); dropping the External Volume does NOT delete the underlying files (Databricks doesn't own that storage, only the catalog reference is removed)
# MAGIC - D) It depends on a `CASCADE` keyword that must be specified explicitly in both cases
# MAGIC

# COMMAND ----------

# Your answer — Exercise 21


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 21**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC Managed Volumes have their storage fully owned and lifecycle-managed by Databricks/the metastore, so
# MAGIC dropping one is destructive to the actual files. External Volumes merely *reference* storage you already
# MAGIC control (via an External Location/Storage Credential) — dropping the Volume only removes the Unity
# MAGIC Catalog registration/reference, leaving your actual cloud files untouched. This asymmetry is a common
# MAGIC exam trap and a real operational risk if misunderstood in production.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 4 — Landing Zone Design & Multiplexed Bronze Ingestion
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 22 — 🟢 LOCAL: Build an industry-standard partitioned landing zone
# MAGIC
# MAGIC **Question:** Create a local folder structure following the
# MAGIC `source_system=<x>/object=<y>/ingest_date=<yyyy-mm-dd>/` convention for **three** different source
# MAGIC systems (`erp`, `salesforce`, `iot`), each with at least one sample JSON/CSV file.
# MAGIC
# MAGIC **Hint:** Reuse the pattern from the Section 0 setup cell, looping over source system names.
# MAGIC
# MAGIC **Expected Output:** A folder tree under `d3_practice_data/landing/` with 3 `source_system=` folders,
# MAGIC each containing an `object=` and `ingest_date=` subfolder with sample files — ready to be used as a
# MAGIC multiplexed ingestion source in Exercise 24.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 22


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 23 — 🟢 LOCAL: Demonstrate the "overwrite-in-place" data loss edge case
# MAGIC
# MAGIC **Question:** Ingest a file once (any exercise's loader from Section 1/2). Then **overwrite that exact
# MAGIC same file** (same file name) with different content (e.g., change one row's `amount`). Re-run your
# MAGIC ingestion job.
# MAGIC
# MAGIC **Hint:** Use the same file name when you rewrite the file — don't create a new file.
# MAGIC
# MAGIC **Expected Output:** The changed content is **NOT** picked up on the re-run, because both `COPY INTO`-style
# MAGIC and streaming-checkpoint-style tools track ingestion by **file path**, not content. This proves why
# MAGIC landing zones must always write new, uniquely-named files rather than editing files in place.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 23


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 24 — 🟢 LOCAL: Multiplexed ingestion with `foreachBatch` fan-out
# MAGIC
# MAGIC **Question:** Using the 3-source landing zone from Exercise 22, build **one** streaming job that reads
# MAGIC from the landing zone root, extracts `source_system` and `object` from the file path, and uses
# MAGIC `foreachBatch` to route/write each source's rows into its own Delta table
# MAGIC (`bronze_erp_orders`, `bronze_salesforce_accounts`, etc.).
# MAGIC
# MAGIC **Hint:** Use `input_file_path()` (batch DataFrame API inside `foreachBatch`) or Python's `os.path`
# MAGIC parsing on a metadata column you add yourself, since local streaming won't have Databricks'
# MAGIC `_metadata.file_path`. Regex out the `source_system=` and `object=` values.
# MAGIC
# MAGIC **Expected Output:** After running once, you have multiple separate Delta tables, each containing only
# MAGIC the rows from its corresponding source folder, all produced by a single stream/checkpoint.
# MAGIC

# COMMAND ----------

# Your turn — Exercise 24


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 25 — 🔵 MCQ (theory): Multiplexed ingestion failure blast radius
# MAGIC
# MAGIC **Scenario:** You run one multiplexed Auto Loader stream (schema evolution mode = `addNewColumns`,
# MAGIC the default) covering 40 different source objects landing under a shared Volume path. One of those 40
# MAGIC source objects unexpectedly adds a new column in today's file drop.
# MAGIC
# MAGIC **Question:** What happens to ingestion for the **other 39** source objects in that same micro-batch run?
# MAGIC
# MAGIC - A) Nothing — Auto Loader isolates schema changes per source object automatically, even within one multiplexed stream
# MAGIC - B) The entire stream fails/stops (because schema evolution is stream-level, not per-object), delaying ingestion for all 40 source objects until the stream is restarted with the updated schema
# MAGIC - C) Only the affected object's table is skipped; the other 39 continue to be written normally in the same run
# MAGIC - D) Auto Loader automatically splits the stream into 40 independent streams the moment it detects multiple source objects
# MAGIC

# COMMAND ----------

# Your answer — Exercise 25


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — Exercise 25**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC Schema evolution behavior (and the stream-stopping side effect of `addNewColumns`) operates at the
# MAGIC **stream level**, not per logical source object — even though multiplexing fans out to many tables via
# MAGIC `foreachBatch`, it's still fundamentally *one* stream with *one* schema location and *one* checkpoint.
# MAGIC A schema change anywhere in that shared schema blast-radius stops the whole stream. This is exactly why
# MAGIC some teams choose `rescue` mode for multiplexed bronze streams (to avoid the whole-pipeline stall) and
# MAGIC handle true schema changes downstream, per object, deliberately. Auto Loader does not auto-isolate (A) or
# MAGIC auto-split into independent streams (D) — you'd have to architect that yourself with genuinely separate
# MAGIC streams per source if you want true isolation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 5 — 10 Scenario-Based Exam Questions
# MAGIC
# MAGIC These mirror the style of Databricks Certified Data Engineer Associate exam questions: a short business
# MAGIC scenario, four options, one correct answer, with a full explanation. Attempt each in the empty cell
# MAGIC (type your letter) before revealing the answer.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S1 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A data engineer needs to load a folder of ~3,000 Parquet files that arrived overnight as a single
# MAGIC scheduled batch. The schema is stable and has not changed in months. The team wants the simplest possible
# MAGIC solution that is safe to re-run if the overnight job fails partway through.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) Auto Loader with `trigger(processingTime="1 minute")` running continuously\n- B) `COPY INTO`, run as a scheduled Databricks Job task\n- C) A plain `spark.read.parquet(...).write.mode("append")` batch job with no additional logic\n- D) Lakeflow Connect's generic file connector
# MAGIC

# COMMAND ----------

# Your answer — S1 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S1**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC This is a textbook `COPY INTO` scenario: a bounded, moderate-size batch of files, stable schema, run on
# MAGIC a schedule, needing safe re-runnability. `COPY INTO`'s built-in idempotency (tracks already-loaded files
# MAGIC via the Delta log) makes it safe to retry without duplicate rows — exactly the requirement stated. A
# MAGIC continuously-running Auto Loader stream (A) is overkill/wasteful for a once-a-night bounded batch. Plain
# MAGIC `spark.read` + `append` (C) has no idempotency and would duplicate data on any retry. There's no
# MAGIC "generic file connector" concept in Lakeflow Connect (D) — Lakeflow Connect is for SaaS/DB sources, not
# MAGIC files.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S2 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** An IoT platform streams roughly 2 million small JSON event files per hour into cloud storage,
# MAGIC continuously, 24/7. The business requires end-to-end ingestion latency under 2 minutes. The team already
# MAGIC has the necessary cloud IAM permissions to create event notification infrastructure.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) `COPY INTO` scheduled every 2 minutes via a Databricks Job\n- B) Auto Loader in directory listing mode\n- C) Auto Loader in file notification mode\n- D) A daily batch `spark.read.json()` job
# MAGIC

# COMMAND ----------

# Your answer — S2 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S2**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC Very high, continuous file arrival rate + strict low-latency requirement + IAM permissions available
# MAGIC is precisely the profile file notification mode is designed for — it avoids repeated directory listing
# MAGIC entirely by being event-driven. `COPY INTO` (A) re-lists the whole directory every run, which would be
# MAGIC far too slow and costly at 2M files/hour. Directory listing mode (B) would work but scales/lats worse
# MAGIC than notification mode at this volume — notification is the better-fit answer given permissions are
# MAGIC available. A daily batch job (D) violates the 2-minute latency requirement outright.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S3 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A pipeline ingesting nightly CSV drops has started silently producing NULL values in a `region` column
# MAGIC that used to always be populated. Investigation reveals the upstream source began sending the field with
# MAGIC inconsistent casing (`Region` vs `region`) and occasionally omitting it. Currently `cloudFiles.rescuedDataColumn`
# MAGIC is enabled and set to `_rescued_data`.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) This is expected — Auto Loader always drops fields with inconsistent casing to `NULL` by design and there is nothing to inspect\n- B) The casing/omission issue is very likely captured in `_rescued_data`; querying that column for affected rows should reveal the original field values Auto Loader couldn't cleanly map\n- C) `_rescued_data` only applies to Parquet and Avro sources, not CSV, so this issue is unrelated to it\n- D) The fix is to switch from Auto Loader to `COPY INTO`, which handles casing differences automatically
# MAGIC

# COMMAND ----------

# Your answer — S3 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S3**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC `_rescued_data` exists exactly to catch data that doesn't cleanly map to the expected schema — including
# MAGIC case-mismatch and missing/extra fields — instead of silently losing it. The engineer's first troubleshooting
# MAGIC step should be querying `_rescued_data` for the affected rows to see what Auto Loader actually received.
# MAGIC Option A mischaracterizes this as expected/undebuggable — the raw values are recoverable, not silently
# MAGIC gone. `_rescued_data` works across supported formats including CSV/JSON, not just Parquet/Avro (C is
# MAGIC wrong). `COPY INTO` has no special automatic casing-normalization feature that Auto Loader lacks (D is
# MAGIC wrong).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S4 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A team wants a single, centrally governed way to grant/revoke a data engineer's access to a raw ADLS
# MAGIC container, fully audited, without distributing storage account keys to individuals.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) Share the ADLS storage account access key directly with each engineer who needs access\n- B) Create a Storage Credential backed by a managed identity, register an External Location for the container using that credential, and use Unity Catalog `GRANT`/`REVOKE` statements on the External Location\n- C) Create a SAS token with a long expiry and post it in the team's internal wiki\n- D) Give every engineer's cluster the `Contributor` role directly on the storage account in Azure
# MAGIC

# COMMAND ----------

# Your answer — S4 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S4**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC This is exactly the intended Unity Catalog governance pattern: a Storage Credential provides secure,
# MAGIC centrally-managed authentication (no distributed keys), and the External Location is the object that
# MAGIC Unity Catalog `GRANT`/`REVOKE` statements act on for fine-grained, audited access control. Sharing raw
# MAGIC keys (A) or long-lived SAS tokens (C) are exactly the insecure, unauditable anti-patterns Unity Catalog
# MAGIC governance is designed to replace. Granting broad cloud-level roles like `Contributor` directly (D)
# MAGIC bypasses Unity Catalog's governance layer entirely and is far too permissive/ungoverned.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S5 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A data engineering team needs to replicate a production PostgreSQL OLTP database's `customers` and
# MAGIC `orders` tables into the lakehouse, capturing inserts, updates, and deletes with minimal custom code and
# MAGIC without building their own log-based CDC pipeline.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) A nightly full-table `spark.read.jdbc()` overwrite of both tables\n- B) `COPY INTO`, since Postgres tables can be treated as a file source\n- C) Lakeflow Connect's managed database connector (CDC-based) for PostgreSQL\n- D) Auto Loader with `cloudFiles.format = "jdbc"`
# MAGIC

# COMMAND ----------

# Your answer — S5 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S5**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC Lakeflow Connect's database connectors are specifically built for exactly this: managed, CDC-based
# MAGIC replication of operational database tables (capturing inserts/updates/deletes) without hand-building log
# MAGIC mining or replication logic. `COPY INTO` (B) and Auto Loader (D) are both file-based/cloud-storage
# MAGIC ingestion tools — Postgres isn't a file source, and `cloudFiles.format = "jdbc"` isn't a real, valid
# MAGIC Auto Loader format. A nightly full overwrite (A) technically works but loses delete-tracking granularity,
# MAGIC is expensive at scale, and is explicitly the kind of manual approach Lakeflow Connect exists to replace.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S6 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** An Auto Loader stream configured with the default schema evolution settings has just failed with an
# MAGIC error stating the schema has changed. The team's on-call engineer wants ingestion resumed as quickly as
# MAGIC possible with minimal manual intervention, and is comfortable accepting the new column automatically.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) Simply restart the exact same stream — since the schema was already updated by the failed run under `addNewColumns` mode, the restart will proceed successfully with the new column included\n- B) The table must be dropped and recreated from scratch before the stream can ever run again\n- C) Manually run an `ALTER TABLE ADD COLUMN` statement before Auto Loader will ever recognize the new field\n- D) Switch `cloudFiles.schemaEvolutionMode` to `failOnNewColumns` and restart
# MAGIC

# COMMAND ----------

# Your answer — S6 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S6**
# MAGIC
# MAGIC **Correct answer: A**
# MAGIC
# MAGIC Under the default `addNewColumns` mode, the stream's failure on encountering a new column is itself
# MAGIC part of the mechanism — it also updates the persisted schema at that moment. A simple restart of the same
# MAGIC stream will then proceed using the updated schema, picking up the new column going forward with no other
# MAGIC manual work required. Dropping/recreating the table (B) is unnecessary and destructive. A manual `ALTER
# MAGIC TABLE` (C) is redundant — Auto Loader already updated the schema location itself. Switching to
# MAGIC `failOnNewColumns` (D) would make future schema changes *require* manual intervention, which contradicts
# MAGIC the stated goal of minimal manual effort.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S7 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A newly hired data engineer notices that a `COPY INTO` job that has run nightly for six months is
# MAGIC taking progressively longer each month, even though the number of *new* files per night has stayed
# MAGIC roughly constant at 500 files/night. The landing folder now contains roughly 400,000 total historical
# MAGIC files (never archived or moved).
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) This is unrelated to file count; the slowdown must be due to cluster under-provisioning\n- B) `COPY INTO` re-lists the entire source directory on every run, so total historical file count (not just new files) drives listing cost — implement a landing zone retention/archival policy and/or migrate to Auto Loader\n- C) `COPY INTO` has a hidden monthly cache that must be manually cleared via `VACUUM`\n- D) The Delta table's `_delta_log` has grown too large and must be reset
# MAGIC

# COMMAND ----------

# Your answer — S7 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S7**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC This is the classic `COPY INTO`-at-scale symptom directly tied to total historical file count in the
# MAGIC source location, not just the nightly new-file count — because the listing operation scans everything
# MAGIC present, not only what's new. The two standard fixes are: (1) reduce the ever-growing directory via a
# MAGIC retention/archival policy (e.g., moving/deleting old ingested files, or using date-partitioned subfolders
# MAGIC and only pointing `COPY INTO` at recent partitions), and/or (2) migrate to Auto Loader, which avoids
# MAGIC full re-listing. Cluster sizing (A), a nonexistent monthly cache (C), and `_delta_log` size (D, which
# MAGIC affects table metadata operations, not source-directory listing) are all red herrings here.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S8 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A pipeline design review flags that a junior engineer's bronze ingestion script is periodically
# MAGIC overwriting files in the landing zone with the same filename when upstream systems resend corrected data,
# MAGIC and the team has noticed the corrected data never appears in the bronze Delta table.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) This is expected and requires no fix — Delta Lake automatically detects content changes in files with the same name\n- B) Both `COPY INTO` and Auto Loader/streaming checkpoints track ingestion by file path, not content — overwriting a file with the same name will not trigger reprocessing; the fix is to always write new, uniquely-named files (e.g., include a timestamp or batch ID) rather than overwriting in place\n- C) The fix is to enable `cloudFiles.inferColumnTypes`, which will detect the content change automatically\n- D) The fix is to use `COPY_OPTIONS ('force' = 'true')` on every single run, permanently, to guarantee all files are always reprocessed
# MAGIC

# COMMAND ----------

# Your answer — S8 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S8**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC This is the landing-zone immutability edge case: both ingestion tools key off file **path**, not file
# MAGIC **content hash**, so an in-place overwrite with an unchanged filename is invisible to them. The correct,
# MAGIC durable fix is a landing zone design discipline — always write new files with unique names (timestamp or
# MAGIC batch-id suffixes) — never edit/overwrite in place. Delta does not auto-detect content changes on a fixed
# MAGIC path (A is wrong). `inferColumnTypes` (C) is about type inference, unrelated to file-path tracking.
# MAGIC Permanently forcing reprocessing on every run (D) would reprocess the **entire** matched file set
# MAGIC repeatedly, causing massive duplication and defeating the purpose of idempotent ingestion — a bad
# MAGIC practice, not a real fix.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S9 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A company is evaluating whether to use a single multiplexed Auto Loader stream to ingest 25 different
# MAGIC source tables that land under a shared container, versus building 25 separate Auto Loader streams (one
# MAGIC per table).
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) Multiplexing is strictly better in every scenario and separate streams should never be used\n- B) Separate streams are strictly better in every scenario and multiplexing should never be used\n- C) Multiplexing reduces operational overhead (fewer streams/checkpoints to manage, more efficient cluster usage) but couples failure/schema-evolution blast radius across all 25 sources sharing that stream; separate streams isolate failures per source at the cost of more operational overhead and cluster resources\n- D) The choice has no meaningful tradeoffs — both approaches behave identically in every respect
# MAGIC

# COMMAND ----------

# Your answer — S9 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S9**
# MAGIC
# MAGIC **Correct answer: C**
# MAGIC
# MAGIC This question tests understanding of the real tradeoff behind multiplexed ingestion, not a one-size-fits-all
# MAGIC rule. Multiplexing is operationally simpler and more resource-efficient (one job, checkpoint, and schema
# MAGIC location instead of 25), which is why it's used — but it also means a schema change or failure in *any one*
# MAGIC of the 25 sources can stop ingestion for *all* of them, since schema evolution and checkpointing happen at
# MAGIC the stream level. Separate per-source streams isolate that blast radius but cost more in operational
# MAGIC overhead and cluster/job resources. Neither "always multiplex" (A) nor "never multiplex" (B) is correct —
# MAGIC it's a genuine engineering tradeoff decision, and (D) incorrectly claims there's no difference at all.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### S10 — 🔵 Scenario-Based Exam Question
# MAGIC
# MAGIC **Scenario:** A data engineer needs to grant a downstream analytics team read-only access to raw CSV files that will
# MAGIC later be ingested into Bronze tables, without giving that team direct cloud storage account credentials,
# MAGIC and wants the access to show up alongside the team's other governed data assets in Catalog Explorer.
# MAGIC
# MAGIC **Question:** Which option is correct?
# MAGIC
# MAGIC - A) Share the storage account's access key with the analytics team directly\n- B) Create a Volume over the CSV files' location and grant the analytics team `READ VOLUME` via Unity Catalog, so the files are governed and discoverable alongside tables in Catalog Explorer\n- C) Mount the storage location using a legacy DBFS mount point and share the mount path informally\n- D) Export the CSV files as email attachments to the analytics team on request
# MAGIC

# COMMAND ----------

# Your answer — S10 (type A/B/C/D)


# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Answer & Explanation — S10**
# MAGIC
# MAGIC **Correct answer: B**
# MAGIC
# MAGIC Volumes are exactly the Unity-Catalog-governed answer for this: they bring file-based assets under the
# MAGIC same `GRANT`/`REVOKE` permission model as tables, make them discoverable in Catalog Explorer alongside
# MAGIC other governed objects, and avoid distributing raw cloud credentials. Sharing storage keys (A) and ad hoc
# MAGIC DBFS mounts (C) are exactly the legacy, ungoverned, unauditable patterns Unity Catalog/Volumes are meant to
# MAGIC replace. Emailing files (D) is neither scalable, governed, nor remotely appropriate for a production data
# MAGIC platform.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Wrap-up
# MAGIC
# MAGIC You've now practiced:
# MAGIC - **25 ingestion exercises** spanning `COPY INTO` idempotency & schema drift, Auto Loader schema
# MAGIC   inference/evolution/rescued-data/notification-vs-listing/checkpointing, Lakeflow Connect concepts,
# MAGIC   External Locations/Storage Credentials/Volumes, and landing-zone/multiplexed-bronze design.
# MAGIC - **10 scenario-based exam questions**, in the exact reasoning style the Databricks Certified Data
# MAGIC   Engineer Associate exam uses for its Data Ingestion & Loading domain (21% weight).
# MAGIC
# MAGIC **Next recommended step:** re-attempt any 🟠 PAID/ENTERPRISE-ONLY question you got wrong purely from
# MAGIC theory — those are the ones you can't "just try it and see," so understanding the *why* behind the
# MAGIC correct answer matters most for exam day.
# MAGIC