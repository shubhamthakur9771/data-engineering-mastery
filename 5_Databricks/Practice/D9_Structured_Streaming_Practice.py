# Databricks notebook source
# MAGIC %md
# MAGIC # D9 — Structured Streaming on Databricks
# MAGIC ## Practice Notebook: 1 Mini-Project + 15 Exam-Style Questions
# MAGIC
# MAGIC **How this notebook is organized**
# MAGIC 1. Environment setup
# MAGIC 2. Dataset generation (synthetic IoT sensor events, simulating streaming file arrival)
# MAGIC 3. **Mini-Project**: Auto-Loader-style ingestion → Bronze Delta → Watermark + Windowed Aggregation → Silver Delta → Idempotent upsert to Gold (broken into guided steps)
# MAGIC 4. **15 Exam-Style Questions** — coding questions (empty cell provided for you to attempt) and MCQ questions (theory, answer + explanation given immediately since they test Databricks-only / non-locally-runnable concepts)
# MAGIC
# MAGIC **Tags used throughout:**
# MAGIC - 🖥️ **[LOCAL-SPECIFIC]** — this cell/approach is a local-PySpark substitute for a Databricks-only feature.
# MAGIC - ☁️ **[DATABRICKS FREE EDITION — RUNNABLE]** — works as-is if you paste this into a Databricks Free Edition notebook.
# MAGIC - 💰 **[PAID / ENTERPRISE FEATURE — THEORY ONLY]** — not available on Free Edition or locally; explained conceptually with an example, tested as MCQ.
# MAGIC - ✅ **[RUNS ON BOTH]** — identical behavior locally and on Databricks.
# MAGIC
# MAGIC Every question follows: **Dataset (if new) → Question → Hint → Expected Output → Empty cell for you to attempt.**
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Environment Setup
# MAGIC
# MAGIC 🖥️ **[LOCAL-SPECIFIC]** — This cell configures a local `SparkSession` with Delta Lake support.
# MAGIC On **Databricks (Free Edition or paid)**, skip this cell entirely — `spark` is already available as a pre-built SparkSession in every notebook.
# MAGIC
# MAGIC > Adjust the `delta-spark` version to match your installed PySpark version
# MAGIC > (e.g., PySpark 3.5.x → `delta-spark==3.2.0`; PySpark 3.4.x → `delta-spark==2.4.0`).
# MAGIC > Check with `pyspark --version` or `import pyspark; pyspark.__version__`.
# MAGIC

# COMMAND ----------

# 🖥️ [LOCAL-SPECIFIC] Run this cell ONLY in local Jupyter. Skip on Databricks (spark already exists).
import pyspark
print("PySpark version:", pyspark.__version__)

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
        .appName("D9-Structured-Streaming-Practice")
        .master("local[*]")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")   # match your PySpark version
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")   # keep small for local practice
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print("Spark session ready:", spark.version)


# COMMAND ----------

# ✅ [RUNS ON BOTH] Base working directories for this practice notebook.
# On Databricks, replace these with a Unity Catalog Volume path, e.g. "/Volumes/main/d9_practice/..."
import os, shutil

BASE_DIR = "d9_streaming_practice"
LANDING_DIR       = f"{BASE_DIR}/landing_iot_events"
BRONZE_CKPT       = f"{BASE_DIR}/checkpoints/bronze"
SILVER_CKPT       = f"{BASE_DIR}/checkpoints/silver_agg"
GOLD_CKPT         = f"{BASE_DIR}/checkpoints/gold_merge"
BRONZE_PATH       = f"{BASE_DIR}/tables/bronze_sensor_events"
SILVER_PATH       = f"{BASE_DIR}/tables/silver_temp_5min_agg"
GOLD_PATH         = f"{BASE_DIR}/tables/gold_latest_device_temp"

# Clean slate for repeatable practice runs
if os.path.exists(BASE_DIR):
    shutil.rmtree(BASE_DIR)
os.makedirs(LANDING_DIR, exist_ok=True)

print("Working directory ready at:", os.path.abspath(BASE_DIR))


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Dataset Generation — Synthetic IoT Sensor Events
# MAGIC
# MAGIC ✅ **[RUNS ON BOTH]** We simulate a stream of IoT temperature-sensor JSON files landing in a directory,
# MAGIC one small file "batch" at a time — mimicking what Auto Loader would ingest incrementally on Databricks.
# MAGIC
# MAGIC Each JSON record has: `device_id`, `event_time` (ISO timestamp, string), `temperature` (float), `humidity` (float).
# MAGIC We will intentionally include a few **late-arriving** records (older `event_time`) to test watermarking,
# MAGIC and one file with an **extra unexpected column** to discuss schema evolution (MCQ later).
# MAGIC

# COMMAND ----------

# ✅ [RUNS ON BOTH] Helper to write a new "micro-batch" of JSON files into the landing directory.
import json, random
from datetime import datetime, timedelta

DEVICES = [f"device_{i:03d}" for i in range(1, 6)]

def write_batch(batch_id, base_time, num_records=20, late_fraction=0.1, extra_column=False):
    """Writes one JSON-lines file simulating a new file arrival."""
    records = []
    for _ in range(num_records):
        is_late = random.random() < late_fraction
        # Late records get an event_time up to 20 minutes BEHIND base_time
        offset_minutes = -random.randint(11, 20) if is_late else random.randint(0, 4)
        event_time = base_time + timedelta(minutes=offset_minutes)
        rec = {
            "device_id": random.choice(DEVICES),
            "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%S"),
            "temperature": round(random.uniform(18.0, 32.0), 2),
            "humidity": round(random.uniform(30.0, 70.0), 2),
        }
        if extra_column:
            rec["battery_pct"] = round(random.uniform(10, 100), 1)
        records.append(rec)

    file_path = f"{LANDING_DIR}/batch_{batch_id:03d}.json"
    with open(file_path, "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
    return file_path

# Write the first 3 batches (simulating files that arrived "before" the stream starts)
now = datetime.now()
for i in range(3):
    p = write_batch(batch_id=i, base_time=now + timedelta(minutes=i*2), num_records=25)
    print("Wrote:", p)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. MINI-PROJECT — Auto-Loader-Style Ingestion → Bronze → Watermark + Window Agg → Silver → Gold
# MAGIC
# MAGIC **Project goal:** Build a Medallion-style streaming pipeline:
# MAGIC `Landing JSON files → Bronze Delta (raw) → Silver Delta (5-min tumbling window avg temp per device, 10-min watermark) → Gold Delta (latest reading per device via idempotent MERGE)`
# MAGIC
# MAGIC ### Step 3.1 — Define schema and start the streaming source
# MAGIC
# MAGIC 🖥️ **[LOCAL-SPECIFIC]**: We use the plain `format("json")` file source with an explicit schema.
# MAGIC ☁️ **On Databricks Free Edition**, replace this with **Auto Loader**:
# MAGIC ```python
# MAGIC spark.readStream.format("cloudFiles")
# MAGIC     .option("cloudFiles.format", "json")
# MAGIC     .option("cloudFiles.schemaLocation", schema_location)
# MAGIC     .option("cloudFiles.inferColumnTypes", "true")
# MAGIC     .load(landing_path)
# MAGIC ```
# MAGIC Auto Loader adds schema evolution + scalable file discovery, which the plain file source lacks — but the
# MAGIC **windowing, watermarking, checkpointing, and sink logic in the rest of this project are 100% identical either way.**
# MAGIC
# MAGIC **Question:** Define an explicit schema (`device_id STRING, event_time TIMESTAMP, temperature DOUBLE, humidity DOUBLE`)
# MAGIC and create a streaming DataFrame reading JSON files from `LANDING_DIR`, one file per trigger (`maxFilesPerTrigger=1`).
# MAGIC
# MAGIC **Hint:** Use `spark.readStream.format("json").schema(...).option("maxFilesPerTrigger", 1).load(LANDING_DIR)`.
# MAGIC
# MAGIC **Expected Output:** `raw_stream_df.isStreaming` should print `True`, and `raw_stream_df.printSchema()` should show
# MAGIC 4 columns with `event_time` as `timestamp`.
# MAGIC

# COMMAND ----------

# Step 3.1: Define schema + create the streaming source DataFrame (raw_stream_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.2 — Write raw stream to the Bronze Delta table
# MAGIC
# MAGIC **Question:** Write `raw_stream_df` to a Delta table at `BRONZE_PATH`, in **append** mode, using
# MAGIC `trigger(availableNow=True)` and `checkpointLocation=BRONZE_CKPT`. Block until it finishes with `awaitTermination()`.
# MAGIC
# MAGIC **Hint:** `.writeStream.format("delta").outputMode("append").option("checkpointLocation", BRONZE_CKPT).trigger(availableNow=True).start(BRONZE_PATH)`
# MAGIC
# MAGIC **Expected Output:** The query terminates on its own (because of `availableNow`). Reading
# MAGIC `spark.read.format("delta").load(BRONZE_PATH).count()` afterwards should show **75** rows (3 batches × 25 records).
# MAGIC

# COMMAND ----------

# Step 3.2: Write raw_stream_df to Bronze Delta table with availableNow trigger


# COMMAND ----------

# ✅ [RUNS ON BOTH] Sanity check — run this AFTER completing Step 3.2
bronze_df = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze row count:", bronze_df.count())
bronze_df.orderBy("event_time").show(5, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.3 — Simulate more streaming arrivals
# MAGIC
# MAGIC **Question:** Using the `write_batch()` helper from Section 2, write **2 more batches** (batch_id 3 and 4),
# MAGIC one of them (batch_id=4) with `late_fraction=0.3` (30% late-arriving records) to properly exercise watermarking later.
# MAGIC
# MAGIC **Hint:** Call `write_batch(batch_id=3, base_time=now + timedelta(minutes=6), num_records=25)` and
# MAGIC `write_batch(batch_id=4, base_time=now + timedelta(minutes=8), num_records=25, late_fraction=0.3)`.
# MAGIC
# MAGIC **Expected Output:** Two new files appear in `LANDING_DIR` (5 total).
# MAGIC

# COMMAND ----------

# Step 3.3: Simulate 2 more incoming file batches, one with 30% late records


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.4 — Re-run Bronze ingestion to pick up new files
# MAGIC
# MAGIC **Question:** Re-run the **exact same** Step 3.2 write-stream logic (same checkpoint, same source, same sink).
# MAGIC Because Auto-Loader-style / checkpointed file sources track already-processed files, only the 2 NEW files
# MAGIC should be picked up.
# MAGIC
# MAGIC **Hint:** Re-create `raw_stream_df` (Step 3.1 logic) and re-run the Step 3.2 write with the SAME `BRONZE_CKPT`.
# MAGIC
# MAGIC **Expected Output:** `spark.read.format("delta").load(BRONZE_PATH).count()` should now show **125** (75 + 2×25),
# MAGIC **not** 175 — proving the checkpoint prevented reprocessing the first 3 files.
# MAGIC

# COMMAND ----------

# Step 3.4: Re-run ingestion with the same checkpoint to pick up only new files


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.5 — Watermark + Tumbling Window Aggregation (Bronze → Silver)
# MAGIC
# MAGIC **Question:** Read the Bronze Delta table **as a stream** (`spark.readStream.table(...)` or
# MAGIC `spark.readStream.format("delta").load(BRONZE_PATH)`), apply a **10-minute watermark** on `event_time`,
# MAGIC group by a **5-minute tumbling window** on `event_time` + `device_id`, and compute `avg(temperature)`.
# MAGIC Flatten the `window` struct into `window_start` and `window_end` columns.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```python
# MAGIC from pyspark.sql.functions import window, col, avg
# MAGIC silver_df = (bronze_stream.withWatermark("event_time", "10 minutes")
# MAGIC     .groupBy(window(col("event_time"), "5 minutes"), col("device_id"))
# MAGIC     .agg(avg("temperature").alias("avg_temperature"))
# MAGIC     .select(col("device_id"), col("window.start").alias("window_start"),
# MAGIC             col("window.end").alias("window_end"), col("avg_temperature")))
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** `silver_df.isStreaming == True`. Its schema has 4 columns:
# MAGIC `device_id, window_start, window_end, avg_temperature`.
# MAGIC

# COMMAND ----------

# Step 3.5: Build the watermarked, windowed aggregation streaming DataFrame (silver_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.6 — Write the aggregation to Silver Delta (append mode)
# MAGIC
# MAGIC **Question:** Write `silver_df` to `SILVER_PATH` using `outputMode("append")`, `checkpointLocation=SILVER_CKPT`,
# MAGIC `trigger(availableNow=True)`.
# MAGIC
# MAGIC **Hint:** Same pattern as Step 3.2, but note: append mode + aggregation **requires** the watermark you already added in 3.5.
# MAGIC
# MAGIC **Expected Output:** Query completes. `spark.read.format("delta").load(SILVER_PATH).show()` displays one row
# MAGIC per `(device_id, window)` combination — **note:** because our simulated data spans only a few minutes and the
# MAGIC watermark is 10 minutes, you may see **few or zero finalized windows** on the first run — that is *expected*,
# MAGIC not a bug (revisit Question 6's MCQ on why).
# MAGIC

# COMMAND ----------

# Step 3.6: Write silver_df to Silver Delta table


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.7 — Idempotent upsert into Gold using `foreachBatch` + `MERGE`
# MAGIC
# MAGIC **Question:** Using `foreachBatch`, write a function that MERGEs each micro-batch of `silver_df` into a
# MAGIC Gold Delta table (`GOLD_PATH`) keyed by `device_id`, keeping only the **latest `window_end`** reading per device
# MAGIC (`WHEN MATCHED THEN UPDATE`, `WHEN NOT MATCHED THEN INSERT`). This must be safe to re-run (idempotent) even if
# MAGIC Spark retries the same batch.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```python
# MAGIC from delta.tables import DeltaTable
# MAGIC
# MAGIC def upsert_to_gold(batch_df, batch_id):
# MAGIC     if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
# MAGIC         batch_df.write.format("delta").mode("overwrite").save(GOLD_PATH)
# MAGIC         return
# MAGIC     gold = DeltaTable.forPath(spark, GOLD_PATH)
# MAGIC     (gold.alias("t")
# MAGIC         .merge(batch_df.alias("s"), "t.device_id = s.device_id")
# MAGIC         .whenMatchedUpdateAll(condition="s.window_end > t.window_end")
# MAGIC         .whenNotMatchedInsertAll()
# MAGIC         .execute())
# MAGIC
# MAGIC query = (silver_df.writeStream
# MAGIC     .foreachBatch(upsert_to_gold)
# MAGIC     .option("checkpointLocation", GOLD_CKPT)
# MAGIC     .trigger(availableNow=True)
# MAGIC     .start())
# MAGIC query.awaitTermination()
# MAGIC ```
# MAGIC
# MAGIC **Expected Output:** `spark.read.format("delta").load(GOLD_PATH).count()` equals the number of **distinct
# MAGIC `device_id`s** seen (at most 5), each with its most recent `window_end`.
# MAGIC

# COMMAND ----------

# Step 3.7: Implement foreachBatch MERGE upsert from silver_df into Gold Delta table


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.8 — Inspect monitoring metrics
# MAGIC
# MAGIC **Question:** After running any of the streaming queries above, capture and print its `lastProgress` and
# MAGIC identify the `inputRowsPerSecond`, `processedRowsPerSecond`, and any `stateOperators` entries (present for the
# MAGIC Step 3.5/3.6 aggregation query).
# MAGIC
# MAGIC **Hint:** Keep a reference to the `StreamingQuery` object returned by `.start()` (e.g., `q = df.writeStream...start()`),
# MAGIC then after `q.awaitTermination()` call `q.lastProgress` (dict) or `q.recentProgress` (list of dicts).
# MAGIC
# MAGIC **Expected Output:** A JSON-like dict printed containing keys such as `id`, `runId`, `batchId`,
# MAGIC `inputRowsPerSecond`, `processedRowsPerSecond`, `durationMs`, `stateOperators`, `sources`, `sink`.
# MAGIC

# COMMAND ----------

# Step 3.8: Capture and print query.lastProgress for one of your streaming queries


# COMMAND ----------

# MAGIC %md
# MAGIC ### 🎉 Mini-Project Complete
# MAGIC You have now practiced: file-based streaming ingestion (Auto-Loader-equivalent), checkpointed incremental reads,
# MAGIC watermarking, tumbling windows, Delta append sink, `foreachBatch` idempotent MERGE upserts, and monitoring —
# MAGIC covering every runnable subtopic of D9.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. 15 Exam-Style Questions
# MAGIC
# MAGIC Mix of **coding questions** (hint + expected output + empty cell for you to attempt) and
# MAGIC **MCQs** (theory / Databricks-only / non-locally-runnable concepts — answer & explanation given immediately).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 1 — [CODE] ✅ [RUNS ON BOTH]
# MAGIC **Topic:** readStream basics / streaming vs batch DataFrame
# MAGIC
# MAGIC Create a streaming DataFrame using the built-in synthetic **`rate`** source (`spark.readStream.format("rate")`,
# MAGIC `rowsPerSecond=5`), then write a one-line check confirming it is a streaming DataFrame (do NOT call `.show()`
# MAGIC directly on it — explain in a comment why that would fail).
# MAGIC
# MAGIC **Hint:** `spark.readStream.format("rate").option("rowsPerSecond", 5).load()`; check `.isStreaming`.
# MAGIC
# MAGIC **Expected Output:** Prints `True`. A code comment explaining that calling `.show()`/`.collect()` directly on a
# MAGIC streaming DataFrame raises `AnalysisException: Queries with streaming sources must be executed with writeStream.start()`.
# MAGIC

# COMMAND ----------

# Q1: Create a rate-source streaming DataFrame and verify isStreaming


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 2 — [MCQ] 💰 theory (execution-model internals)
# MAGIC **Topic:** Micro-batch vs Continuous Processing
# MAGIC
# MAGIC **Which of the following statements about Continuous Processing mode in Structured Streaming is TRUE?**
# MAGIC
# MAGIC A. It guarantees exactly-once end-to-end semantics like micro-batch mode.
# MAGIC B. It supports `groupBy` aggregations and stream-stream joins just like micro-batch mode.
# MAGIC C. It is experimental and only supports a limited operator set (map/filter/select-type operations), providing at-least-once guarantees.
# MAGIC D. It is the default trigger mode used by Databricks Auto Loader pipelines.
# MAGIC
# MAGIC **Correct Answer: C**
# MAGIC
# MAGIC **Explanation:** Continuous Processing is explicitly marked experimental in Spark. It supports only simple
# MAGIC map-like operators (no aggregations, no joins, no windowing) and only provides **at-least-once**, not exactly-once,
# MAGIC guarantees. Micro-batch is the default and production-recommended mode (A and D are false); Auto Loader itself
# MAGIC has no relation to continuous vs micro-batch — it's a *source*, independent of the trigger/engine mode (D false).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 3 — [CODE] 🖥️ [LOCAL-SPECIFIC substitute for Auto Loader]
# MAGIC **Topic:** Triggers — `availableNow` vs fixed interval
# MAGIC
# MAGIC Write (but do not necessarily run for long) two versions of a `writeStream` skeleton reading from the `rate`
# MAGIC source and writing to `console` sink: one using `trigger(processingTime="10 seconds")` and one using
# MAGIC `trigger(availableNow=True)`. In a comment, explain the key behavioral difference and which one is more
# MAGIC suitable for a cost-efficient, scheduled Databricks Job.
# MAGIC
# MAGIC **Hint:** Remember `availableNow` processes existing backlog then **stops**; `processingTime` runs forever
# MAGIC until `.stop()` is called.
# MAGIC
# MAGIC **Expected Output:** Two working code skeletons + a comment explaining `availableNow` is the
# MAGIC cost-efficient/scheduled-job-friendly choice (stream terminates itself; cluster can auto-terminate afterward).
# MAGIC

# COMMAND ----------

# Q3: Write both trigger variants (processingTime vs availableNow) with an explanatory comment


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 4 — [MCQ] 💰 [DATABRICKS-ONLY — Auto Loader, not runnable locally]
# MAGIC **Topic:** Auto Loader schema evolution
# MAGIC
# MAGIC **You are ingesting JSON files with Auto Loader using the default `cloudFiles.schemaEvolutionMode`
# MAGIC (`addNewColumns`). A new column suddenly appears in the source files. What happens?**
# MAGIC
# MAGIC A. The stream silently drops the new column and continues without interruption.
# MAGIC B. The stream fails immediately and permanently; you must manually drop the new column from source files to recover.
# MAGIC C. The stream intentionally fails once to signal the schema change, then automatically resumes successfully with the new column added to the schema.
# MAGIC D. The new column is automatically routed to a `_rescued_data` column forever, and the stream never fails.
# MAGIC
# MAGIC **Correct Answer: C**
# MAGIC
# MAGIC **Explanation:** The default `addNewColumns` mode is designed to **fail the stream exactly once** the moment a
# MAGIC new column is detected — a deliberate "checkpoint" for schema-change awareness — after which restarting the
# MAGIC stream picks up cleanly with the evolved schema (tracked via `cloudFiles.schemaLocation`). Option D describes
# MAGIC the **`rescue`** mode instead, and option A describes the **`none`** mode.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 5 — [CODE] ✅ [RUNS ON BOTH]
# MAGIC **Topic:** Watermarking + output mode
# MAGIC
# MAGIC Using the `rate` source, create a streaming DataFrame, cast its `timestamp` column as the event-time column,
# MAGIC apply a **1-minute watermark**, group by a **30-second tumbling window**, count rows per window, and write the
# MAGIC result to the `console` sink using `outputMode("append")`. Run it briefly (e.g., with
# MAGIC `.trigger(processingTime="5 seconds")` and stop after ~20 seconds using `query.stop()`), then explain in a
# MAGIC comment why the FIRST few triggers likely print **no rows** at all.
# MAGIC
# MAGIC **Hint:** `from pyspark.sql.functions import window`; `df.withWatermark("timestamp", "1 minute").groupBy(window("timestamp","30 seconds")).count()`.
# MAGIC
# MAGIC **Expected Output:** Console output initially empty, then windows begin appearing once the watermark has
# MAGIC advanced past a window's end boundary. Comment explains this is because `append` mode only emits a window once
# MAGIC it's finalized per the watermark.
# MAGIC

# COMMAND ----------

# Q5: Rate source -> watermark -> 30s tumbling window count -> console (append mode)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 6 — [MCQ] ✅ concept applies identically locally & on Databricks
# MAGIC **Topic:** Append mode + aggregation validation
# MAGIC
# MAGIC **You write: `df.groupBy("category").count().writeStream.outputMode("append").format("delta")...start()`
# MAGIC with NO watermark defined anywhere. What happens when you try to start this query?**
# MAGIC
# MAGIC A. It runs fine; results are just delayed until the stream ends.
# MAGIC B. `AnalysisException` at query start — append mode with aggregation requires a watermark so Spark knows when a group is "final."
# MAGIC C. It silently switches to `complete` mode automatically.
# MAGIC D. It works fine because `groupBy` on a non-timestamp column never needs a watermark.
# MAGIC
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation:** Spark cannot determine when an aggregated group will no longer receive new updates without a
# MAGIC watermark bounding "lateness," so `append` mode + any streaming aggregation without a watermark is rejected at
# MAGIC analysis time. Note that even here the watermark would technically need to be on an event-time column present in
# MAGIC the data — grouping by a non-time column like `category` still requires a watermark on some event-time column in
# MAGIC the DataFrame to make the query valid in append mode with the aggregation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 7 — [CODE] ✅ [RUNS ON BOTH]
# MAGIC **Topic:** Stream-static join
# MAGIC
# MAGIC Create a **static** DataFrame `device_metadata` with columns `device_id, location` for the 5 devices used in
# MAGIC Section 2's dataset (`device_001`...`device_005`, any dummy `location` values). Join it with a **streaming**
# MAGIC read of the Bronze Delta table (`device_id` as the join key), using a `left` outer join with the streaming
# MAGIC DataFrame as the left/outer side.
# MAGIC
# MAGIC **Hint:** `bronze_stream.join(device_metadata, on="device_id", how="left")`.
# MAGIC
# MAGIC **Expected Output:** A streaming DataFrame (`isStreaming == True`) with an added `location` column, no errors at
# MAGIC query-definition time (do not necessarily need to `.start()` it — defining and printing the schema is enough).
# MAGIC

# COMMAND ----------

# Q7: Perform a stream-static left outer join between bronze stream and a static device_metadata DF


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 8 — [MCQ] ✅ concept applies identically locally & on Databricks
# MAGIC **Topic:** Stream-static join restrictions
# MAGIC
# MAGIC **Which of the following stream-static join configurations will raise an `AnalysisException`?**
# MAGIC
# MAGIC A. Streaming DataFrame as the left side, static DataFrame as the right side, `how="left"`.
# MAGIC B. Streaming DataFrame as the left side, static DataFrame as the right side, `how="inner"`.
# MAGIC C. Streaming DataFrame as the left side, static DataFrame as the right side, `how="right"` (i.e., streaming side is the OUTER/preserved side is static, streaming is NOT preserved).
# MAGIC D. Static DataFrame as the left side, streaming DataFrame as the right side, `how="inner"`.
# MAGIC
# MAGIC **Correct Answer: C**
# MAGIC
# MAGIC **Explanation:** A right/full outer join where the **streaming** side is NOT the preserved/outer side (meaning
# MAGIC Spark would need to emit "no-match" rows for the static side while the stream is unbounded) is unsupported —
# MAGIC Spark cannot know if a static "no-match" row will later match an incoming stream row. Left outer (streaming
# MAGIC preserved) and inner joins in any orientation are supported.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 9 — [CODE] ✅ [RUNS ON BOTH]
# MAGIC **Topic:** Streaming deduplication with watermark
# MAGIC
# MAGIC Using the Bronze Delta table read as a stream, apply a **15-minute watermark** on `event_time` and then
# MAGIC `dropDuplicates(["device_id", "event_time"])` to remove duplicate sensor readings. Write the result to the
# MAGIC `console` sink in `append` mode with `trigger(availableNow=True)`.
# MAGIC
# MAGIC **Hint:** `.withWatermark("event_time", "15 minutes").dropDuplicates(["device_id", "event_time"])`.
# MAGIC
# MAGIC **Expected Output:** Console prints deduplicated rows; row count ≤ original Bronze row count. In a comment,
# MAGIC explain what would go wrong (unbounded memory) if the watermark were omitted.
# MAGIC

# COMMAND ----------

# Q9: Watermarked dropDuplicates on the bronze stream, written to console


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 10 — [MCQ] ✅ concept applies identically locally & on Databricks
# MAGIC **Topic:** Stream-stream outer joins
# MAGIC
# MAGIC **You are building a stream-stream LEFT OUTER join between `impressions` and `clicks` streams. Both streams
# MAGIC have watermarks defined, but you did NOT include any time-range condition (e.g., `click_time BETWEEN imp_time
# MAGIC AND imp_time + interval 1 hour`) in the join predicate — only an equality condition on `ad_id`. What happens?**
# MAGIC
# MAGIC A. The query runs fine; Spark buffers all rows forever since there's no time bound.
# MAGIC B. `AnalysisException` — outer stream-stream joins require an explicit time-range predicate in addition to watermarks, so Spark knows when to emit an unmatched (NULL-padded) row.
# MAGIC C. The join silently converts to an inner join.
# MAGIC D. The query runs but never emits any output rows.
# MAGIC
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation:** Watermarks alone bound *how long* state is retained, but for OUTER stream-stream joins, Spark
# MAGIC additionally needs an explicit time-range condition to determine WHEN it's safe to conclude "no match will ever
# MAGIC arrive" and emit a NULL-padded outer row. Without it, Spark rejects the query at analysis time. (Inner
# MAGIC stream-stream joins are more lenient and can run with just watermarks, though state can still grow large without
# MAGIC a time-range condition.)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 11 — [CODE] ✅ [RUNS ON BOTH — uses Delta MERGE, works locally with delta-spark]
# MAGIC **Topic:** `foreachBatch` idempotent upsert
# MAGIC
# MAGIC Write a `foreachBatch` function that takes a micro-batch DataFrame of `(device_id, avg_temperature)` rows and
# MAGIC performs an **idempotent** MERGE into a Delta table keyed by `device_id` (update on match, insert on no match).
# MAGIC Explain in a comment why a plain `.write.mode("append")` inside `foreachBatch` would NOT be idempotent on task
# MAGIC retries, while your MERGE-based approach is safe.
# MAGIC
# MAGIC **Hint:** Reuse the pattern from Mini-Project Step 3.7, but simplified to just `device_id` + one metric column.
# MAGIC
# MAGIC **Expected Output:** A reusable `foreachBatch` function; comment correctly explains that plain appends can
# MAGIC duplicate rows on retry, whereas MERGE keyed by `device_id` produces the same end-state no matter how many times
# MAGIC it's (re)applied for the same input batch.
# MAGIC

# COMMAND ----------

# Q11: Write an idempotent foreachBatch MERGE function and explain why plain append is not idempotent


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 12 — [MCQ] ✅ concept applies identically locally & on Databricks
# MAGIC **Topic:** Exactly-once semantics
# MAGIC
# MAGIC **Which combination below provides exactly-once processing guarantees with ZERO additional idempotency work
# MAGIC required from the developer?**
# MAGIC
# MAGIC A. Kafka source → `foreachBatch` performing a plain JDBC `INSERT` into a SQL Server table.
# MAGIC B. File source → `foreach` (row-level) calling an external REST API per record.
# MAGIC C. Auto Loader (or Kafka) source with checkpointing → Delta table sink (`writeStream.format("delta")`).
# MAGIC D. Continuous processing mode with any sink.
# MAGIC
# MAGIC **Correct Answer: C**
# MAGIC
# MAGIC **Explanation:** Exactly-once requires: (1) a replayable source, (2) Spark's checkpoint tracking offsets/state,
# MAGIC and (3) an idempotent/transactional sink. Delta Lake's transaction log natively tracks each streaming batch's
# MAGIC commit (`txnAppId`/`txnVersion`), so retried batches are recognized and not double-applied — this is provided
# MAGIC automatically. Options A and B use non-transactional sinks requiring the developer to build idempotency manually
# MAGIC (e.g., MERGE, unique constraints). Option D (continuous mode) only guarantees at-least-once, never exactly-once.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 13 — [CODE] ✅ [RUNS ON BOTH]
# MAGIC **Topic:** Monitoring streaming queries
# MAGIC
# MAGIC Run any simple streaming query from this notebook (e.g., the `rate` source to `console`), keep a reference to
# MAGIC the returned `StreamingQuery` object, let it run for a few triggers, `.stop()` it, then print `query.lastProgress`
# MAGIC and specifically extract and print just the `inputRowsPerSecond` and `processedRowsPerSecond` values.
# MAGIC
# MAGIC **Hint:** `q = df.writeStream...start()`; `import time; time.sleep(10); q.stop()`; then `q.lastProgress["inputRowsPerSecond"]`.
# MAGIC
# MAGIC **Expected Output:** Printed numeric values for both rates. In a comment, state what it would mean if
# MAGIC `inputRowsPerSecond` were consistently and significantly higher than `processedRowsPerSecond` over many triggers.
# MAGIC

# COMMAND ----------

# Q13: Run a query, capture lastProgress, print inputRowsPerSecond vs processedRowsPerSecond


# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 14 — [MCQ] 💰 [Kafka-specific — requires an external broker, theory-focused]
# MAGIC **Topic:** Kafka source — checkpoint/offset edge case
# MAGIC
# MAGIC **Your Structured Streaming query reading from Kafka has been stopped (e.g., cluster maintenance) for longer
# MAGIC than the Kafka topic's `retention.ms`. When you restart the query using the same checkpoint, what is the MOST
# MAGIC LIKELY outcome, and what option addresses it?**
# MAGIC
# MAGIC A. The query resumes perfectly from where it left off; Kafka retention has no effect on Structured Streaming checkpoints.
# MAGIC B. The query fails with an "offsets out of range" style error because the checkpointed offsets no longer exist on the broker; setting `.option("failOnDataLoss", "false")` allows the query to continue (accepting data loss) instead of failing.
# MAGIC C. The query automatically falls back to `startingOffsets="earliest"` and reprocesses the entire topic from the beginning without any configuration needed.
# MAGIC D. The query switches to `continuous` trigger mode automatically to catch up faster.
# MAGIC E. None of the above.
# MAGIC
# MAGIC **Correct Answer: B**
# MAGIC
# MAGIC **Explanation:** If checkpointed offsets have expired off the broker due to retention, Spark cannot resume from
# MAGIC that exact position, and by default (`failOnDataLoss=true`) the query fails loudly to protect you from silent
# MAGIC data loss. Explicitly setting `failOnDataLoss=false` allows the query to skip the missing range and continue,
# MAGIC at the cost of accepting that some messages were lost. `startingOffsets` only applies on the very first run of a
# MAGIC fresh checkpoint, not on restarts (ruling out C), and there's no such automatic trigger-mode switch (ruling out D).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Question 15 — [MCQ] ☁️ [Databricks Free Edition vs Local capability]
# MAGIC **Topic:** Free Edition / local environment limitations
# MAGIC
# MAGIC **Which of the following Structured Streaming capabilities is NOT reproducible in a local PySpark + Jupyter
# MAGIC setup and has no open-source equivalent (must be practiced on an actual Databricks workspace, including Free
# MAGIC Edition)?**
# MAGIC
# MAGIC A. Watermarking and windowed aggregations.
# MAGIC B. Writing to and reading from Delta tables.
# MAGIC C. The `cloudFiles` (Auto Loader) source format, including its built-in schema evolution and rescued-data handling.
# MAGIC D. `foreachBatch` with a custom idempotent MERGE function.
# MAGIC
# MAGIC **Correct Answer: C**
# MAGIC
# MAGIC **Explanation:** `cloudFiles`/Auto Loader is a Databricks-proprietary streaming source not included in open-source
# MAGIC Apache Spark — there is no pip-installable equivalent, so it must be practiced on an actual Databricks workspace
# MAGIC (Free Edition is sufficient for this). Watermarking, windowing, Delta read/write (via the `delta-spark` package),
# MAGIC and `foreachBatch` are all part of core (or freely available) Spark/Delta and work identically in local Jupyter.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## ✅ Notebook Complete
# MAGIC
# MAGIC You've now practiced every runnable D9 subtopic hands-on (sources, sinks, triggers, watermarking, windowing,
# MAGIC stateful dedup, stream-static joins, idempotent `foreachBatch` MERGE, and monitoring) and reinforced every
# MAGIC Databricks-only / theoretical concept (Auto Loader schema evolution, continuous mode, stream-stream outer join
# MAGIC rules, exactly-once semantics, Kafka retention edge cases, and Free Edition vs local limitations) via the 15
# MAGIC exam-style questions above.
# MAGIC