# Databricks notebook source
# MAGIC %md
# MAGIC # D2 — Delta Lake Deep Dive: Practice Notebook
# MAGIC ### 28 hands-on SQL/PySpark exercises + 10 scenario questions (Associate + Professional exam depth)
# MAGIC
# MAGIC **Tag legend** (shown next to each exercise title):
# MAGIC
# MAGIC - `[RUNNABLE]` — works identically on Databricks Free Edition and local PySpark, no changes needed.
# MAGIC - `[LOCAL-SPECIFIC]` — code shown assumes a local filesystem path / local `delta-spark` setup; on Free Edition replace the path with a Unity Catalog table name or a Volume path (e.g. `/Volumes/main/default/...`) and it behaves the same conceptually.
# MAGIC - `[PAID/DBR-SPECIFIC]` — depends on a Databricks Runtime feature/version (e.g. liquid clustering, deletion vectors, Photon) that may not exist in an older local `delta-spark` pip install, or is not guaranteed on Free Edition compute — theoretical explanation given as a fallback.
# MAGIC - `[MCQ-THEORY]` — not meaningfully runnable as a single code exercise; answered as multiple choice with explanation instead.
# MAGIC
# MAGIC **How to use this notebook:** each exercise has a Question, Hint, and Expected Output in a markdown cell. If a dataset/table needs to be created first, a **pre-filled SETUP cell** follows (run it as-is). Then an **empty cell** is provided for you to write and run your own solution. MCQ exercises have an empty markdown cell for your answer attempt, followed by the revealed Answer & Explanation cell — try to answer before reading it.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0 — Environment Setup
# MAGIC
# MAGIC Run **ONE** of the two cells below depending on where you are running this notebook.

# COMMAND ----------

# --- SETUP CELL A: LOCAL PYSPARK + JUPYTER ONLY --- [LOCAL-SPECIFIC]
# Skip this cell entirely if you are running on Databricks Free Edition (use Setup Cell B instead).
# pip install delta-spark --break-system-packages   (run once in a terminal if not already installed)

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder
    .appName("D2-delta-practice")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE_PATH = "/tmp/d2_practice"   # all exercises below write under this local path
import shutil, os
shutil.rmtree(BASE_PATH, ignore_errors=True)
os.makedirs(BASE_PATH, exist_ok=True)
print("Local Spark + Delta session ready. BASE_PATH =", BASE_PATH)


# COMMAND ----------

# --- SETUP CELL B: DATABRICKS FREE EDITION ONLY --- [PAID/DBR-SPECIFIC environment, but feature itself is free]
# `spark` already exists in a Databricks notebook — do not create a new SparkSession.
# Use a Unity Catalog schema you have CREATE privileges on (Free Edition gives you a personal 'main.default'-style schema).

CATALOG = "main"        # adjust to your Free Edition default catalog if different
SCHEMA  = "d2_practice"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")
print(f"Using {CATALOG}.{SCHEMA} — refer to tables as unqualified names (e.g. 'orders') from here on.")


# COMMAND ----------

# MAGIC %md
# MAGIC > **Path/name convention used below:** exercises show a **local path** style (`f"{BASE_PATH}/orders"`) for Setup Cell A users. If you're on Free Edition (Setup Cell B), mentally substitute every `.save(f"{BASE_PATH}/xxx")` / `.load(f"{BASE_PATH}/xxx")` with `.saveAsTable("xxx")` / `spark.table("xxx")`, and every `` delta.`{BASE_PATH}/xxx` `` in SQL with plain `xxx`. This substitution is noted again wherever it matters.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section A — Fundamentals, ACID & Transaction Log (D2.1) — Exercises 1–6
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1 — Create a Delta table and inspect `_delta_log` `[LOCAL-SPECIFIC]`
# MAGIC
# MAGIC **Dataset:** a fresh DataFrame with columns `user_id` (0–4).
# MAGIC
# MAGIC **Question:** Create a Delta table at `f"{BASE_PATH}/users"` from `spark.range(0,5).withColumnRenamed("id","user_id")`, then list the contents of its `_delta_log` directory using Python's `os.listdir`.
# MAGIC
# MAGIC **Hint:** `df.write.format("delta").mode("overwrite").save(path)`, then `os.listdir(path + "/_delta_log")`.
# MAGIC
# MAGIC **Expected Output:** a list containing exactly `00000000000000000000.json` (plus possibly a `_last_checkpoint` / `.crc` file, no checkpoint yet since only 1 commit has occurred).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2 — Parse the first commit JSON `[LOCAL-SPECIFIC]`
# MAGIC
# MAGIC **Dataset:** reuses the `users` table from Exercise 1.
# MAGIC
# MAGIC **Question:** Open `00000000000000000000.json`, parse each line as JSON, and print only the `commitInfo` and `add` action dictionaries (skip `metaData`/`protocol`).
# MAGIC
# MAGIC **Hint:** `import json; [json.loads(line) for line in open(path)]` then filter dict keys.
# MAGIC
# MAGIC **Expected Output:** one `commitInfo` dict showing `operation: "WRITE"`, and one or more `add` dicts each with a `path`, `size`, and `stats` (containing min/max/nullCount per column).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3 — Managed vs. external table drop behavior `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** a small `products` DataFrame (`id`, `name`, `price`).
# MAGIC
# MAGIC **Question:** (a) Create a **managed** table `products_managed` via `saveAsTable`. (b) Write the same data to `f"{BASE_PATH}/products_ext"` and register it as an **external** table `products_external` via `CREATE TABLE ... LOCATION`. (c) `DROP TABLE` both. (d) Check with `os.path.exists` (local) or `dbutils.fs.ls` (Free Edition) whether the underlying data files still exist for each.
# MAGIC
# MAGIC **Hint:** compare `spark.sql("DROP TABLE products_managed")` vs `spark.sql("DROP TABLE products_external")`.
# MAGIC
# MAGIC **Expected Output:** managed table's data directory is gone after DROP; external table's data files at `f"{BASE_PATH}/products_ext"` still exist after DROP (only the metastore entry is removed).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4 — `DESCRIBE HISTORY` and `operationMetrics` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** reuses/extends the `users` table (Exercise 1). Perform a `WRITE` (append), then a `MERGE` (upsert one existing + one new user_id), then run history.
# MAGIC
# MAGIC **Question:** Run `DeltaTable.forPath(spark, path).history()` and print the `operation` and `operationMetrics` columns only. Compare the metric key names between the `WRITE` row and the `MERGE` row.
# MAGIC
# MAGIC **Hint:** `dt.history().select("version","operation","operationMetrics").show(truncate=False)`.
# MAGIC
# MAGIC **Expected Output:** `WRITE` row shows metrics like `numOutputRows`; `MERGE` row shows different keys like `numTargetRowsInserted`, `numTargetRowsUpdated` — confirming metric schemas differ per operation type.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5 — `CONVERT TO DELTA` with partitioning `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** write a DataFrame with an `order_date` column as plain **Parquet** (not Delta), partitioned by `order_date`, to `f"{BASE_PATH}/legacy_orders"`.
# MAGIC
# MAGIC **Question:** Convert that Parquet directory to Delta in place using `CONVERT TO DELTA ... PARTITIONED BY (order_date DATE)`, then confirm a `_delta_log` now exists and `DESCRIBE DETAIL` reports `format = delta`.
# MAGIC
# MAGIC **Hint:** `spark.sql(f"CONVERT TO DELTA parquet.\`{BASE_PATH}/legacy_orders\` PARTITIONED BY (order_date DATE)")`.
# MAGIC
# MAGIC **Expected Output:** `_delta_log/00000000000000000000.json` created with `add` actions referencing the pre-existing Parquet files (no data rewritten); `DESCRIBE DETAIL` shows `format='delta'` and correct `partitionColumns`.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6 — Concurrency model `[MCQ-THEORY]`
# MAGIC
# MAGIC **Question:** What concurrency-control mechanism does Delta Lake use to guarantee ACID writes across multiple simultaneous writers?
# MAGIC
# MAGIC A. Pessimistic row-level locking, like a traditional RDBMS
# MAGIC B. Optimistic concurrency control — write data files first, then atomically claim the next log version number, retrying/failing on conflict
# MAGIC C. A global distributed lock service that all writers must acquire before any write
# MAGIC D. Last-write-wins with no conflict detection at all

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: B.**
# MAGIC
# MAGIC **Explanation:** Delta never locks the table. Each writer writes its data files independently, then attempts to atomically create the *next* sequential `_delta_log` JSON file (an atomic "create-if-not-exists"/conditional-put operation on the underlying storage). If another writer already claimed that version number, the loser re-reads the new state and either retries with the next version (if no real conflict) or fails with a concurrency exception (if there's a genuine logical conflict, e.g. two MERGEs touching the same rows). This is why the log filenames are strictly sequential zero-padded integers.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section B — Schema Enforcement, Evolution, Generated Columns, Constraints (D2.2) — Exercises 7–12
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7 — Trigger a schema enforcement failure `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `products` table from Exercise 3 (columns: `id`, `name`, `price`).
# MAGIC
# MAGIC **Question:** Attempt to append a DataFrame with an EXTRA column (`category`) and a type mismatch (`price` as STRING instead of DOUBLE). Wrap the write in a `try/except AnalysisException` and print the exception message.
# MAGIC
# MAGIC **Hint:** `from pyspark.sql.utils import AnalysisException`.
# MAGIC
# MAGIC **Expected Output:** the write raises an `AnalysisException` whose message explicitly compares the table schema vs. the data schema and mentions the mismatch.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 8 — Schema evolution with `mergeSchema` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** same as Exercise 7.
# MAGIC
# MAGIC **Question:** Write the SAME extra-column DataFrame again, but this time with `.option("mergeSchema", "true")` and a corrected `price` type (DOUBLE). Then query the full table and check what value existing (pre-evolution) rows have in the new `category` column.
# MAGIC
# MAGIC **Hint:** `df.write.format("delta").mode("append").option("mergeSchema","true").save(path)`.
# MAGIC
# MAGIC **Expected Output:** write succeeds; table schema now has 4 columns; all rows written BEFORE this evolution show `NULL` for `category`.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 9 — Generated column `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** none yet — you will create it.
# MAGIC
# MAGIC **Question:** Create a Delta table `orders_gen` with columns `order_id BIGINT`, `order_ts TIMESTAMP`, and a generated column `order_date DATE GENERATED ALWAYS AS (CAST(order_ts AS DATE))`, partitioned by `order_date`. Insert 2 rows providing ONLY `order_id` and `order_ts` (omit `order_date`). Query the table and confirm `order_date` was computed automatically.
# MAGIC
# MAGIC **Hint:** use `DeltaTable.createIfNotExists(spark)...addColumn(..., generatedAlwaysAs=...)` or the equivalent `CREATE TABLE` SQL.
# MAGIC
# MAGIC **Expected Output:** `order_date` is populated correctly for both rows without you ever supplying it.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 10 — `NOT NULL` and `CHECK` constraints `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** reuses `orders_gen` from Exercise 9.
# MAGIC
# MAGIC **Question:** Add a `CHECK` constraint `order_id > 0` to `orders_gen`. Attempt to insert a row with `order_id = -5`. Then try adding a `NOT NULL` constraint on `order_ts` — first insert one row with a `NULL` order_ts before adding the constraint, and observe what happens when you try to add the constraint afterward.
# MAGIC
# MAGIC **Hint:** `ALTER TABLE orders_gen ADD CONSTRAINT positive_id CHECK (order_id > 0);`
# MAGIC
# MAGIC **Expected Output:** the `-5` insert fails immediately with a constraint violation error; adding `NOT NULL` on a column that ALREADY has a `NULL` value fails at `ALTER TABLE` time (you must clean the data first).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 11 — Table properties `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `orders_gen` table.
# MAGIC
# MAGIC **Question:** Set `delta.deletedFileRetentionDuration = 'interval 7 days'` and `delta.autoOptimize.optimizeWrite = 'true'` via `ALTER TABLE ... SET TBLPROPERTIES`, then confirm both appear via `SHOW TBLPROPERTIES`.
# MAGIC
# MAGIC **Hint:** `spark.sql("SHOW TBLPROPERTIES orders_gen").show(truncate=False)`.
# MAGIC
# MAGIC **Expected Output:** both properties listed with the exact values you set.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 12 — Foreign keys `[MCQ-THEORY]`
# MAGIC
# MAGIC **Question:** You declare a `FOREIGN KEY` relationship between two Delta tables for documentation/BI-tool purposes. Does Delta Lake reject an `INSERT` that violates that foreign key (i.e., references a non-existent parent row)?
# MAGIC
# MAGIC A. Yes, always — foreign keys are fully enforced like in a relational database
# MAGIC B. Only if `delta.enableFKEnforcement = true` is set
# MAGIC C. No — by default Delta's PRIMARY KEY/FOREIGN KEY constraints are informational only (optimizer/BI-tool hints), not enforced on write
# MAGIC D. Only during `MERGE`, not plain `INSERT`

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: C.**
# MAGIC
# MAGIC **Explanation:** Delta added informational PRIMARY KEY / FOREIGN KEY constraints so BI tools and the query optimizer can understand table relationships, but — unlike `NOT NULL` and `CHECK` — these are NOT enforced at write time by default. A row referencing a non-existent parent key will insert successfully. This is a very common exam trap distinguishing *enforced* constraints (`NOT NULL`, `CHECK`) from *informational* ones (`PRIMARY KEY`, `FOREIGN KEY`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section C — Time Travel, MERGE, UPDATE, DELETE (D2.3) — Exercises 13–20
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 13 — Time travel by version `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** create a fresh `accounts` table (`acct_id`, `balance`) with 3 rows (version 0). Then overwrite it twice more with modified balances (versions 1 and 2).
# MAGIC
# MAGIC **Question:** Query `VERSION AS OF 0`, `1`, and `2` and print the `balance` values at each version to show how the table changed over time.
# MAGIC
# MAGIC **Hint:** `spark.read.format("delta").option("versionAsOf", 0).load(path)`.
# MAGIC
# MAGIC **Expected Output:** three different balance snapshots printed, one per version, matching what you wrote at each step.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 14 — Time travel by timestamp `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `accounts` table from Exercise 13.
# MAGIC
# MAGIC **Question:** Get the exact `timestamp` of version 1 from `DESCRIBE HISTORY`, then query the table using `TIMESTAMP AS OF` that exact value and confirm it matches the version-1 result from Exercise 13.
# MAGIC
# MAGIC **Hint:** `dt.history().filter("version = 1").select("timestamp").collect()[0][0]`.
# MAGIC
# MAGIC **Expected Output:** identical rows to the `VERSION AS OF 1` query in Exercise 13.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 15 — `RESTORE TABLE` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `accounts` table (currently at version 2).
# MAGIC
# MAGIC **Question:** Run `RESTORE TABLE accounts TO VERSION AS OF 0`. Confirm (a) the table's current data now matches version 0, and (b) `DESCRIBE HISTORY` shows a NEW commit (e.g. version 3) with operation `RESTORE`, rather than the version counter going backwards.
# MAGIC
# MAGIC **Hint:** `spark.sql("RESTORE TABLE accounts TO VERSION AS OF 0")`.
# MAGIC
# MAGIC **Expected Output:** current table state == old version 0 state; `DESCRIBE HISTORY` has a new highest version number with `operation = 'RESTORE'`.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 16 — Classic `MERGE INTO` upsert `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** target table `customers` (`customer_id`, `name`, `tier`) with 3 existing rows. Source DataFrame `customers_incremental` with 2 rows: one matching an existing `customer_id` with a changed `tier`, one brand-new `customer_id`.
# MAGIC
# MAGIC **Question:** Write a `MERGE INTO` that updates matched rows' `tier` and inserts unmatched rows. Verify the final row count and that the matched row's `tier` changed while unrelated rows are untouched.
# MAGIC
# MAGIC **Hint:** `WHEN MATCHED THEN UPDATE SET * / WHEN NOT MATCHED THEN INSERT *` or the `DeltaTable.merge()` Python builder.
# MAGIC
# MAGIC **Expected Output:** table has 4 rows total (3 original + 1 new); the matched customer's `tier` reflects the new value; other 2 original rows unchanged.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 17 — `WHEN NOT MATCHED BY SOURCE` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `customers` table from Exercise 16. Build a source DataFrame that only contains 2 of the 4 current customer_ids (i.e., 2 customers are 'missing' from source).
# MAGIC
# MAGIC **Question:** Write a `MERGE` where `WHEN NOT MATCHED BY SOURCE THEN UPDATE SET is_active = false` flags the 2 customers absent from source, without deleting them.
# MAGIC
# MAGIC **Hint:** you'll need to add an `is_active` column first (schema evolution, or recreate the table with it).
# MAGIC
# MAGIC **Expected Output:** the 2 customers missing from the source DataFrame now have `is_active = false`; the other 2 remain `true` (or unchanged if you defaulted existing rows to `true`).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 18 — `UPDATE` with a `WHERE` clause `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `accounts` table (post-restore, from Exercise 15).
# MAGIC
# MAGIC **Question:** Run `UPDATE accounts SET balance = balance * 1.05 WHERE balance > 1000`. Then check `DESCRIBE HISTORY`'s latest row for the `operationMetrics` — specifically how many rows were updated.
# MAGIC
# MAGIC **Hint:** `dt.update(condition="balance > 1000", set={"balance": "balance * 1.05"})`.
# MAGIC
# MAGIC **Expected Output:** only rows with `balance > 1000` are increased by 5%; `operationMetrics` shows `numUpdatedRows` matching the count of qualifying rows.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 19 — `DELETE` with a `WHERE` clause `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `customers` table.
# MAGIC
# MAGIC **Question:** Count rows before, run `DELETE FROM customers WHERE tier = 'basic'`, then count rows after. Also confirm via `VERSION AS OF` (the version BEFORE the delete) that the deleted rows are still visible in the older version.
# MAGIC
# MAGIC **Hint:** compare `spark.table("customers").count()` before/after, and `spark.read.format("delta").option("versionAsOf", <pre-delete version>).load(...)`.
# MAGIC
# MAGIC **Expected Output:** row count decreases by however many `tier='basic'` rows existed; the pre-delete version still shows those rows (proving logical, not immediate physical, deletion).

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 20 — Time travel + VACUUM interaction `[MCQ-THEORY]`
# MAGIC
# MAGIC **Question:** You run `DELETE FROM orders WHERE status = 'cancelled'`, then immediately run `VACUUM orders RETAIN 0 HOURS` (with the retention safety check disabled). You then try `SELECT * FROM orders VERSION AS OF <version before the delete>`. What happens?
# MAGIC
# MAGIC A. It works fine — VACUUM never affects time travel
# MAGIC B. It fails with a file-not-found style error, because VACUUM physically deleted the data files that older version needed to reconstruct its snapshot
# MAGIC C. It automatically falls back to the nearest still-available version silently
# MAGIC D. It works, but returns an empty DataFrame instead of the historical rows

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: B.**
# MAGIC
# MAGIC **Explanation:** `VACUUM` physically deletes data files that are no longer referenced by the CURRENT table state and are older than the retention window. Time travel to an OLDER version works by replaying the log to reconstruct which files made up the table at that version — if those specific files have been physically deleted by an aggressive `VACUUM`, that reconstruction fails outright (not gracefully). This is exactly why Databricks defaults `VACUUM` retention to 168 hours (7 days) and requires you to explicitly disable a safety check (`spark.databricks.delta.retentionDurationCheck.enabled = false`) to go lower — it's protecting you from breaking time travel and any long-running concurrent readers.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section D — OPTIMIZE, ZORDER, Liquid Clustering, Deletion Vectors, VACUUM (D2.4) — Exercises 21–26
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 21 — Small-file compaction with `OPTIMIZE` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** create a table `events` and append to it in a loop **10 separate times** (1 row per write) so you end up with many tiny files.
# MAGIC
# MAGIC **Question:** Count the number of Parquet data files in the table directory BEFORE `OPTIMIZE` (use `os.listdir` and filter `.parquet`, or `DESCRIBE DETAIL`'s `numFiles`), run `OPTIMIZE events`, then count again AFTER.
# MAGIC
# MAGIC **Hint:** `spark.sql("DESCRIBE DETAIL events").select("numFiles").show()`.
# MAGIC
# MAGIC **Expected Output:** file count drops from ~10 small files to 1 (or very few) larger files after `OPTIMIZE`; row count and data content are unchanged.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 22 — `OPTIMIZE ... ZORDER BY` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `events` table from Exercise 21, now with more rows added covering a `user_id` column with varied values.
# MAGIC
# MAGIC **Question:** Run `OPTIMIZE events ZORDER BY (user_id)` and confirm it completes without error and `DESCRIBE HISTORY`'s latest row shows `operation = 'OPTIMIZE'` with Z-Order-related parameters in `operationParameters`.
# MAGIC
# MAGIC **Hint:** `spark.sql("OPTIMIZE events ZORDER BY (user_id)")`; then `dt.history(1).select("operationParameters").show(truncate=False)`.
# MAGIC
# MAGIC **Expected Output:** `operationParameters` includes something like `zOrderBy: ["user_id"]`. (Note: observing the actual data-skipping benefit requires a large dataset and `EXPLAIN`-level file-pruning stats — at small local scale the command's *correctness*, not its performance win, is what you're verifying here.)

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 23 — Liquid clustering `[PAID/DBR-SPECIFIC]`
# MAGIC
# MAGIC **Dataset:** none yet.
# MAGIC
# MAGIC **Question:** Attempt to create a table `events_lc` using `CLUSTER BY (user_id)` instead of `PARTITIONED BY`, then run `OPTIMIZE events_lc` (no `ZORDER BY` — plain `OPTIMIZE` is what triggers clustering maintenance on a liquid-clustered table).
# MAGIC
# MAGIC **Hint:** `CREATE TABLE events_lc (...) USING DELTA CLUSTER BY (user_id)`. Wrap in `try/except` — this requires a Delta protocol version that may not be supported by an older local `delta-spark` pip install.
# MAGIC
# MAGIC **Expected Output:** on a sufficiently recent Databricks Runtime / `delta-spark` version, the table is created successfully with no Hive-style partition directories and `OPTIMIZE` performs incremental clustering maintenance. **If it fails locally with a protocol/feature-not-supported error, that failure itself is the learning point** — print the error and move on; this confirms liquid clustering needs a newer Delta protocol than may be available in your local install.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 24 — Deletion vectors `[PAID/DBR-SPECIFIC]`
# MAGIC
# MAGIC **Dataset:** a table `dv_test` with ~1000 rows written as a SINGLE file (so a small `DELETE` would normally force a full-file rewrite).
# MAGIC
# MAGIC **Question:** Enable `delta.enableDeletionVectors = 'true'` on `dv_test`, then `DELETE` 3 specific rows by primary key. Inspect `DESCRIBE DETAIL` / the table directory for a `deletion_vector` reference in the log's latest `add`/`remove` actions, versus the same experiment WITHOUT deletion vectors enabled.
# MAGIC
# MAGIC **Hint:** compare file counts/sizes after DELETE in both cases; inspect the raw JSON commit for a `deletionVector` field on an `add` action.
# MAGIC
# MAGIC **Expected Output:** WITHOUT deletion vectors: the single file is fully rewritten (new file replaces old). WITH deletion vectors enabled (and supported by your Delta version): a small separate deletion-vector file is written instead, and the original data file is left physically untouched. **If your local `delta-spark` version doesn't support this feature, note the version-gap as the takeaway rather than forcing it to work.**

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 25 — `VACUUM DRY RUN` and safe retention `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** `events` table (post-OPTIMIZE, so it has orphaned pre-compaction files sitting on disk).
# MAGIC
# MAGIC **Question:** Run `VACUUM events DRY RUN` first to preview what would be deleted, then run the real `VACUUM events RETAIN 168 HOURS` (the safe default). Explain in a markdown cell why the orphaned small files from Exercise 21's compaction are probably NOT deleted yet even after this VACUUM.
# MAGIC
# MAGIC **Hint:** `spark.sql("VACUUM events DRY RUN").show(truncate=False)`.
# MAGIC
# MAGIC **Expected Output:** `DRY RUN` lists candidate file paths without deleting; the real run with the default 168-hour retention deletes nothing yet if those files are younger than 7 days old (which they will be, since you just created them) — this is expected, safe behavior, not a bug.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 26 — Z-Order vs. partitioning choice `[MCQ-THEORY]`
# MAGIC
# MAGIC **Question:** You have a 2 TB `orders` table. Queries almost always filter on `order_date` (coarse, ~365 distinct values/year) AND `customer_id` (very high cardinality, millions of distinct values). What is the best layout strategy?
# MAGIC
# MAGIC A. Partition by both `order_date` and `customer_id`
# MAGIC B. Partition by `customer_id` only, since it's used most often in point lookups
# MAGIC C. Partition by `order_date` (low cardinality, good for physical directory separation) and Z-Order (or use liquid clustering) by `customer_id` (high cardinality, better served by file-level data skipping within partitions)
# MAGIC D. Don't partition or Z-Order at all — rely purely on `OPTIMIZE` compaction

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: C.**
# MAGIC
# MAGIC **Explanation:** Partitioning by a high-cardinality column like `customer_id` (millions of distinct values) would create millions of tiny partition directories — the classic small-file explosion. Low-cardinality, frequently-equality-filtered columns like `order_date` are ideal partition keys. High-cardinality columns used in filters/joins should instead be Z-Ordered (or handled via liquid clustering's `CLUSTER BY`, which doesn't require this partition-vs-cluster tradeoff decision at all) so that file-level min/max statistics become useful for data skipping without exploding the directory structure.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section E — Change Data Feed (D2.5) — Exercises 27–28
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 27 — Enable CDF and inspect `_change_type` `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** create a fresh table `cdf_demo` (`id`, `value`) with CDF enabled at creation (`TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')`). Perform: (1) an initial insert of 3 rows, (2) an `UPDATE` on 1 row, (3) a `DELETE` of 1 row.
# MAGIC
# MAGIC **Question:** Read the full change history using `table_changes('cdf_demo', 0, <latest_version>)` (or the `readChangeFeed` DataFrame option) and print `_change_type`, `_commit_version`, and all data columns for every row.
# MAGIC
# MAGIC **Hint:** `spark.sql("SELECT * FROM table_changes('cdf_demo', 0, 10)").show()`.
# MAGIC
# MAGIC **Expected Output:** rows tagged `insert` (x3), `update_preimage` + `update_postimage` (one pair, showing before/after values), and `delete` (x1) — 6 total change rows from 3 operations.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 28 — Compute "current state" from CDF output correctly `[RUNNABLE]`
# MAGIC
# MAGIC **Dataset:** the CDF output from Exercise 27.
# MAGIC
# MAGIC **Question:** A colleague wrote `changes_df.groupBy().sum("value")` directly on the raw CDF output to get a "total value" and got a number that's too high. Identify why, then fix it by filtering out the row type that's causing double-counting, and recompute.
# MAGIC
# MAGIC **Hint:** think about which `_change_type` represents a *duplicate* view of a row that's already counted by another row.
# MAGIC
# MAGIC **Expected Output:** raw sum double-counts updated rows because BOTH `update_preimage` and `update_postimage` carry a `value`; filtering `_change_type != 'update_preimage'` (keeping insert + update_postimage, excluding delete's contribution if computing a 'current' total) gives the correct total.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Section F — 10 Scenario Questions (Associate + Professional Exam Style)
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1 — Streaming small-file cleanup pipeline `[RUNNABLE]`
# MAGIC
# MAGIC **Scenario:** A bronze table `bronze_events` receives 1-row micro-batches from a simulated streaming source every few seconds all day, producing hundreds of tiny files. You need a maintenance job.
# MAGIC
# MAGIC **Question:** Simulate 8 separate 1-row appends to `bronze_events`. Then write a single maintenance routine that: (1) runs `OPTIMIZE`, (2) runs `VACUUM ... RETAIN 168 HOURS`, (3) prints `DESCRIBE HISTORY`'s last 3 operations as a sanity check.
# MAGIC
# MAGIC **Hint:** wrap steps 1–3 in a Python function `def run_maintenance(table_name): ...` so it's reusable.
# MAGIC
# MAGIC **Expected Output:** file count drops after OPTIMIZE; VACUUM dry-run/real run completes without error (likely deletes nothing yet, since files are <7 days old); history shows OPTIMIZE as the latest meaningful operation.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2 — Concurrent MERGE conflict `[MCQ-THEORY]`
# MAGIC
# MAGIC **Scenario:** Two separate Databricks jobs both run a `MERGE INTO orders ...` at nearly the same time, both matching and updating overlapping sets of rows based on `order_id`.
# MAGIC
# MAGIC **Question:** What is the MOST LIKELY outcome?
# MAGIC
# MAGIC A. Both MERGEs succeed and their updates are silently combined/merged together
# MAGIC B. The first MERGE to successfully commit its log entry wins; the second either automatically retries against the new state (if no real conflict) or fails with a `ConcurrentModificationException`-style error if there's a genuine overlapping-row conflict, requiring the caller to catch and retry
# MAGIC C. Both MERGEs fail immediately
# MAGIC D. Delta locks the table so only one MERGE can run at a time system-wide, the other waits

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: B.**
# MAGIC
# MAGIC **Explanation:** Delta has no table-level locking (D) and never silently combines conflicting writes (A). It uses optimistic concurrency control: the losing writer re-checks whether its transaction still makes sense against the newly committed version — if the changes don't actually overlap, it can often retry silently; if there's a genuine row-level conflict (both touching the same target rows), it throws a concurrency exception and your application code must catch and retry the whole `MERGE`. This is precisely why production MERGE jobs against high-concurrency tables should have explicit retry logic.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 3 — SCD Type 2 via two-step MERGE `[RUNNABLE]`
# MAGIC
# MAGIC **Scenario:** `dim_customer` needs full history tracking (SCD Type 2): `customer_id`, `name`, `address`, `effective_start`, `effective_end`, `is_current`.
# MAGIC
# MAGIC **Question:** Seed `dim_customer` with 2 current customers. Then simulate one customer's `address` changing in a `staging_customer` source. Implement the standard 2-statement pattern: **Step 1** — `MERGE` to close out (`is_current=false`, set `effective_end`) any existing current row whose attributes changed. **Step 2** — `INSERT` the new current version row for that customer. Verify the customer now has 2 rows in `dim_customer` (one historical, one current).
# MAGIC
# MAGIC **Hint:** Step 1's `MERGE` only ever UPDATEs (never inserts new rows in the same statement) — that's exactly why a second `INSERT` step is required; a single MERGE can't both close an old version AND insert a new one for the same key in one pass.
# MAGIC
# MAGIC **Expected Output:** the changed customer has 2 rows: one with `is_current=false` and a populated `effective_end`, one with `is_current=true` and `effective_end=NULL` holding the new address. The unchanged customer still has exactly 1 row.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 4 — `delta.appendOnly` `[MCQ-THEORY]`
# MAGIC
# MAGIC **Scenario:** A compliance/audit-log table has `delta.appendOnly = 'true'` set.
# MAGIC
# MAGIC **Question:** Which of these operations will be BLOCKED on this table?
# MAGIC
# MAGIC A. `INSERT`, `OPTIMIZE`, and `VACUUM` are all blocked
# MAGIC B. Only `VACUUM` is blocked
# MAGIC C. `UPDATE`, `DELETE`, and `MERGE`'s update/delete clauses are blocked; `INSERT`, `OPTIMIZE`, and `VACUUM` are still allowed
# MAGIC D. Nothing is blocked — `delta.appendOnly` is purely documentation/metadata with no enforcement

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: C.**
# MAGIC
# MAGIC **Explanation:** `delta.appendOnly=true` blocks row-level DML that modifies or removes existing logical rows (`UPDATE`, `DELETE`, and the matched-update/delete clauses of `MERGE`). It does NOT block `INSERT`/append writes (the table's whole purpose), and it does NOT block `OPTIMIZE` or `VACUUM`, because those are physical file-layout/cleanup operations that don't change any row's logical data — a common exam trap is assuming appendOnly blocks maintenance operations too.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 5 — CDC apply pattern with `op_type` `[RUNNABLE]`
# MAGIC
# MAGIC **Scenario:** You receive a CDC-style feed (like from Debezium) into a `staging_cdc` DataFrame with columns `id`, `value`, `op_type` (one of `'I'`, `'U'`, `'D'`), plus a `sequence_num` for ordering.
# MAGIC
# MAGIC **Question:** Build a `staging_cdc` DataFrame with a mix of I/U/D rows (some targeting existing rows in a seeded `cdc_target` table, some new). Write a single `MERGE` that: deletes when `op_type='D'`, updates when `op_type='U'`, inserts when `op_type='I'` and not matched. Verify final table state.
# MAGIC
# MAGIC **Hint:** multiple `WHEN MATCHED AND ...` clauses evaluated top-to-bottom — put the DELETE condition clause before the generic UPDATE clause.
# MAGIC
# MAGIC **Expected Output:** rows marked `'D'` are gone, rows marked `'U'` reflect new values, rows marked `'I'` (not previously present) are newly inserted.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 6 — GDPR-style erasure `[MCQ-THEORY]`
# MAGIC
# MAGIC **Scenario:** Legal requires that a specific customer's data be PERMANENTLY and physically erased from a Delta table for compliance, not just logically removed.
# MAGIC
# MAGIC **Question:** Which sequence correctly achieves true physical erasure across all retained history?
# MAGIC
# MAGIC A. `DELETE FROM table WHERE customer_id = X` — that alone is sufficient
# MAGIC B. `DELETE FROM table WHERE customer_id = X`, then `VACUUM table` with a retention period short enough to purge the now-orphaned files (understanding this may also affect time travel/concurrent readers), and be aware that very old `_delta_log` JSON commit files may still reference the file path even after the physical bytes are gone
# MAGIC C. Just run `VACUUM` — no `DELETE` needed
# MAGIC D. Time travel automatically expires old data after 30 days, so no action is needed

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: B.**
# MAGIC
# MAGIC **Explanation:** A plain logical `DELETE` leaves the physical bytes intact in older files (that's the entire mechanism enabling time travel). True physical erasure requires a `DELETE` followed by `VACUUM` with a short enough retention window to actually remove the now-orphaned files — done carefully, since this also affects time travel range and any long-running concurrent readers. Even then, be aware the `_delta_log` JSON history itself (not the data files) may still contain metadata referencing that file's path/stats until log retention (`delta.logRetentionDuration`) also expires — a nuance worth knowing for genuinely rigorous compliance requirements.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 7 — Diagnose and fix a schema mismatch `[RUNNABLE]`
# MAGIC
# MAGIC **Scenario:** A nightly job writing to `sales_summary` (`region STRING`, `total_sales DOUBLE`) starts failing after an upstream team adds a new `currency` field to their export.
# MAGIC
# MAGIC **Question:** Reproduce the failure (append a DataFrame with the extra `currency` column, no special options) and print the exact error. Then FIX the pipeline properly: decide whether `mergeSchema` (evolve) or `overwriteSchema` (replace, if this were a corrected reprocessing of the whole table) is the right tool here, apply it, and confirm the write now succeeds with all 3 columns.
# MAGIC
# MAGIC **Hint:** since this is an ongoing incremental append with a genuinely new field to retain going forward, `mergeSchema` is the appropriate choice, not `overwriteSchema`.
# MAGIC
# MAGIC **Expected Output:** first write fails with an `AnalysisException`; second write (with `mergeSchema=true`) succeeds; table now has `currency` as a 3rd column, `NULL` for all pre-existing rows.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 8 — Legacy Parquet lake migration `[MCQ-THEORY]`
# MAGIC
# MAGIC **Scenario:** You've inherited a large, actively-queried, partitioned Parquet lake (partitioned by `event_date`) feeding several downstream consumers. You need to migrate it to Delta with minimal downtime and without breaking existing readers immediately.
# MAGIC
# MAGIC **Question:** What is the recommended, LOWEST-RISK migration approach?
# MAGIC
# MAGIC A. Read the whole Parquet dataset into a DataFrame and `overwrite` it as a brand-new Delta table, then redirect all consumers at once
# MAGIC B. Use `CONVERT TO DELTA parquet.\`path\` PARTITIONED BY (event_date DATE)` to generate the initial `_delta_log` in place (no data rewrite), verify with `DESCRIBE DETAIL`/`DESCRIBE HISTORY`, then migrate consumers to read via `format("delta")` incrementally, enabling CDF/constraints afterward as needed
# MAGIC C. Manually write a `_delta_log/00000000000000000000.json` file by hand matching the existing Parquet files
# MAGIC D. It's not possible to convert a partitioned Parquet table to Delta at all

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: B.**
# MAGIC
# MAGIC **Explanation:** `CONVERT TO DELTA` is purpose-built for exactly this: it scans existing Parquet files and generates the transaction log referencing them WITHOUT rewriting any data — this is fast (relative to a full rewrite) and low-risk. Because the underlying Parquet files are untouched, existing plain-Parquet readers keep working unaffected during a gradual migration; only readers that need Delta features (ACID guarantees, time travel, MERGE) need to switch their read path to `format("delta")`. Partitioning must be explicitly declared via `PARTITIONED BY` during conversion since Delta doesn't always reliably auto-discover Hive-style partitions. Option A is high-risk (full rewrite, all-at-once cutover); C is not a supported/safe approach; D is simply false.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 9 — End-to-end mini medallion pipeline `[RUNNABLE]`
# MAGIC
# MAGIC **Scenario:** Simulate a tiny end-to-end flow: raw JSON-like records land, get ingested into bronze with schema evolution enabled, then upserted into a deduplicated silver table, then the silver table gets maintained.
# MAGIC
# MAGIC **Question:** (1) Create `bronze_orders` from an initial batch of order dicts (as a DataFrame). (2) Append a second batch that includes one new field (using `mergeSchema`). (3) `MERGE` bronze's LATEST value per `order_id` (dedupe by highest `event_ts` per id, e.g., via `ROW_NUMBER()`/`QUALIFY` or a `groupBy`+`agg` approach) into a `silver_orders` table. (4) Run `OPTIMIZE` + `VACUUM RETAIN 168 HOURS` on `silver_orders`. (5) Use `VERSION AS OF` on `silver_orders` to confirm you can see its state before your MERGE.
# MAGIC
# MAGIC **Hint:** dedupe logic: `df.withColumn("rn", row_number().over(Window.partitionBy("order_id").orderBy(col("event_ts").desc()))).filter("rn = 1")`.
# MAGIC
# MAGIC **Expected Output:** `silver_orders` ends up with exactly one row per `order_id` reflecting the latest known values; `OPTIMIZE`/`VACUUM` run without error; time travel correctly shows the pre-merge silver state.

# COMMAND ----------

# TODO: write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 10 — Multi-concept wrap-up `[MCQ-THEORY]`
# MAGIC
# MAGIC **Scenario:** A Professional-exam-style question combining several D2 concepts. A table has: `delta.enableChangeDataFeed=true`, liquid clustering (`CLUSTER BY (customer_id)`), and deletion vectors enabled. A downstream streaming job reads it with `readStream.format("delta").option("readChangeFeed", "true")`. An `OPTIMIZE` job runs nightly.
# MAGIC
# MAGIC **Question:** Which statement is TRUE?
# MAGIC
# MAGIC A. The nightly `OPTIMIZE` runs will show up as `insert`/`update`/`delete` events in the CDF stream, since they rewrite files
# MAGIC B. Because `CLUSTER BY` is used, you must also specify `ZORDER BY` inside the nightly `OPTIMIZE` command for clustering to take effect
# MAGIC C. `OPTIMIZE` compaction is a `dataChange=false` operation and correctly does NOT appear as a logical change in the CDF stream, even though it physically rewrites files (including purging soft-deleted rows marked by deletion vectors during compaction)
# MAGIC D. Deletion vectors and Change Data Feed are mutually exclusive features and cannot be enabled on the same table

# COMMAND ----------

# MAGIC %md
# MAGIC *Your answer (attempt before revealing the answer cell below):*
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer: C.**
# MAGIC
# MAGIC **Explanation:** `OPTIMIZE` (including liquid clustering's incremental maintenance) is purely a physical file-layout operation — its log commits are marked `dataChange=false` precisely because no logical row was inserted, updated, or deleted. CDF is specifically scoped to LOGICAL changes, so compaction is correctly invisible to CDF consumers (A is false). Liquid-clustered tables use plain `OPTIMIZE` with NO `ZORDER BY` clause — specifying one is actually a command error, not a requirement (B is false and inverted). Deletion vectors and CDF are fully compatible and commonly used together — deletion vectors affect the physical storage layer, CDF operates at the logical row-change layer (D is false). As a bonus detail: compaction of files containing deletion-vector-marked rows is also when those soft-deleted rows finally get physically purged.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Progress Checklist
# MAGIC
# MAGIC - [ ] Section A (Exercises 1–6) — Fundamentals, ACID, transaction log
# MAGIC - [ ] Section B (Exercises 7–12) — Schema enforcement, evolution, generated columns, constraints
# MAGIC - [ ] Section C (Exercises 13–20) — Time travel, MERGE, UPDATE, DELETE
# MAGIC - [ ] Section D (Exercises 21–26) — OPTIMIZE, ZORDER, liquid clustering, deletion vectors, VACUUM
# MAGIC - [ ] Section E (Exercises 27–28) — Change Data Feed
# MAGIC - [ ] Section F (Scenarios 1–10) — Mixed Associate + Professional scenario questions
# MAGIC
# MAGIC **Total: 28 hands-on/MCQ exercises + 10 scenario questions = 38 practice items**, covering every subtopic listed under D2: ACID, `_delta_log`, managed/external `CREATE TABLE`, schema enforcement, `mergeSchema` evolution, `VERSION/TIMESTAMP AS OF`, `MERGE INTO`/upsert, `UPDATE`, `DELETE`, `OPTIMIZE`, `ZORDER BY`, `VACUUM`, Change Data Feed, `NOT NULL`/`CHECK` constraints, table properties, liquid clustering, deletion vectors, `DESCRIBE HISTORY`, `CONVERT TO DELTA`, generated columns.