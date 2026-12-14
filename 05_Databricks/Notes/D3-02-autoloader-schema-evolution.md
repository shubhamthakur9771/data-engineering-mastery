# D3.2 — Auto Loader (`cloudFiles`) Deep Dive

> Domain: Data Ingestion and Loading (21%) — Auto Loader is the **most heavily tested single feature** in this domain.

---

## 1. What is Auto Loader?

Auto Loader is Databricks' **structured streaming source** (`cloudFiles`) purpose-built for incrementally and efficiently ingesting files landing in cloud object storage (S3, ADLS Gen2, GCS) — including Unity Catalog **Volumes**, which is what you'll use on Free Edition. It is a `readStream` source, so conceptually it's Spark Structured Streaming under the hood, not a special new engine.

```python
df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.schemaLocation", "/Volumes/main/bronze/_schemas/orders")
      .load("/Volumes/main/landing/orders/"))

(df.writeStream
   .format("delta")
   .option("checkpointLocation", "/Volumes/main/bronze/_checkpoints/orders")
   .trigger(availableNow=True)        # batch-like: process what's there, then stop
   .table("main.bronze.orders"))
```

This is **100% runnable on Databricks Free Edition** using a Volume as the landing path — no external cloud storage account required. This is the closest match to your local PySpark + Jupyter skillset (it's literally `readStream`/`writeStream`), so lean on your Structured Streaming knowledge here.

## 2. Why Auto Loader exists (vs plain `spark.read` / `COPY INTO`)

| Problem with naive approaches | How Auto Loader solves it |
|---|---|
| Re-listing millions of files every run is slow (`COPY INTO`, plain batch read) | Tracks new files **incrementally** using either scalable file notification or optimized checkpointed listing — never needs to re-scan already-seen files |
| Schema changes break jobs (new column appears → job fails) | **Schema inference + automatic schema evolution**, with configurable behavior on new columns |
| Malformed/unexpected data silently dropped or crashes the job | **Rescued data column** (`_rescued_data`) captures anything that doesn't fit the inferred schema instead of losing it |
| Restarting a job re-processes everything | **Checkpointing** — exactly-once, resume-from-where-it-left-off semantics, same guarantee as Structured Streaming |

## 3. Schema Inference & Evolution — the exam's favorite subtopic

### 3.1 Schema inference

On first run, if you don't supply `.schema(...)`, Auto Loader **samples files** from the source directory to infer a schema, then **persists** that inferred schema to the location given in `cloudFiles.schemaLocation`. Every subsequent run reads the schema from there instead of re-inferring — this is what makes runs fast and consistent.

- For **schema-less formats** (CSV, JSON, text) Auto Loader by default infers all columns as **`STRING`** type unless you set `cloudFiles.inferColumnTypes = true` (then it attempts real type inference, similar to `inferSchema` in batch `spark.read`).
- For **self-describing formats** (Parquet, Avro, ORC, Delta) the schema is read directly from file metadata — much more reliable, no guessing.

```python
.option("cloudFiles.inferColumnTypes", "true")   # infer real types, not just STRING, for CSV/JSON
.option("cloudFiles.schemaHints", "id INT, event_time TIMESTAMP")  # override inference for specific columns
```

### 3.2 Schema evolution — `cloudFiles.schemaEvolutionMode`

This controls what happens when a **new column** shows up in source files that wasn't in the last known schema:

| Mode | Behavior | When to use |
|---|---|---|
| `addNewColumns` (**default** when a schema location is set) | Stream **fails once**, updates the persisted schema to include the new column, then you restart the stream and it proceeds with the new column included | Most common; standard bronze ingestion — you want to *know* schema changed but not lose data |
| `rescue` | New/unexpected columns go into `_rescued_data` instead of stopping the stream — no failure, no schema update | High-availability pipelines where you can't tolerate a stream stopping; you'll periodically inspect `_rescued_data` to catch up schema manually |
| `failOnNewColumns` | Stream fails and does **not** auto-update schema; requires manual intervention | Strict governance — you want a human to explicitly approve every schema change |
| `none` | New columns are **ignored entirely** (not even rescued) | Schema is fixed by design/contract; rarely used for bronze, more for known/stable feeds |

> **Exam trap**: `addNewColumns` **stops the stream** the first time it sees a new column (this is intentional, not a bug) — the next run picks up the updated schema automatically. Candidates often think "evolution mode" means it evolves silently with zero interruption — only `rescue` and `none` avoid stopping the stream.

### 3.3 The Rescued Data Column (`_rescued_data`)

`_rescued_data` is a **special column** Auto Loader (and `COPY INTO`/`read_files` with the same option) automatically adds when enabled. It captures, as a JSON string, **any data that didn't match the expected schema**:
- Extra columns not in the schema
- Type mismatches (e.g., a string where a number was expected)
- Case-sensitivity mismatches (if `readerCaseSensitive` doesn't match)

```python
.option("cloudFiles.schemaEvolutionMode", "rescue")   # or leave default + rescuedDataColumn on
.option("cloudFiles.rescuedDataColumn", "_rescued_data")
```

**Why it matters**: Instead of silently dropping malformed/unexpected data (data loss!) or crashing the whole pipeline, you get a **complete, lossless bronze layer** — nothing is ever thrown away. Downstream (silver layer) you parse `_rescued_data` (it's a JSON string, use `from_json` or `get_json_object`) to recover/inspect anomalies.

**Edge case**: `_rescued_data` is captured **per-record**, not per-file — so a file can have some rows fully clean and other rows with rescued fields, all in the same micro-batch/table.

## 4. File Notification vs Directory Listing Mode

Auto Loader has to answer one core question every trigger: *"which files are new since last time?"* It has two mechanisms:

| Mode | How it works | Pros | Cons | When to use |
|---|---|---|---|---|
| **Directory listing** (default) | Lists the target directory (incrementally, using file timestamps/lexical ordering tracked in the checkpoint) on each trigger | Simple, **no cloud infra setup needed**, works out of the box, works great on Free Edition Volumes | Listing cost grows as the number of files in the directory grows; higher latency for very high file-arrival-rate scenarios | Small-to-medium file counts (up to ~millions with recent optimizations), simplicity preferred, **default choice unless you have a specific reason not to** |
| **File notification** | Sets up a cloud-native event pipeline (e.g., AWS: S3 event → SQS; Azure: Event Grid subscription → Queue Storage) so Auto Loader is **told** about new files instead of listing | Scales to **very high file volumes / very high arrival rate** with lower, near-constant latency; avoids repeated directory listing cost | Requires **cloud-provider permissions** to create queues/event subscriptions (Databricks can auto-provision if given the right IAM/RBAC permissions); more moving infrastructure parts | High-throughput production pipelines with huge or rapidly growing file counts, low-latency requirements |

```python
.option("cloudFiles.useNotifications", "true")   # switches to file notification mode
.option("cloudFiles.region", "us-east-1")         # cloud region context, needed for notification setup
```

**Free Edition constraint**: File notification mode requires cloud-provider-level resource creation (SQS queues, Event Grid, service principals with specific permissions) which is **not available/practical on Free Edition** (no BYO cloud account wiring for this). On Free Edition, you'll always effectively be using **directory listing mode** against Volumes — which is completely fine for learning and for the exam's conceptual understanding. Know the theory for the exam; you don't need to configure it hands-on.

## 5. Checkpointing

`cloudFiles.schemaLocation` and the streaming `checkpointLocation` are **two different things** that beginners conflate:

| Location | Stores | Purpose |
|---|---|---|
| `cloudFiles.schemaLocation` | The **inferred schema** (and its evolution history) | So schema isn't re-inferred every run; tracks schema version history |
| `checkpointLocation` (standard Structured Streaming option) | **Stream progress**: which files/offsets have been processed, plus state for aggregations if any | Enables **exactly-once processing** and resume-from-failure — this is the same checkpoint concept as any `readStream`/`writeStream` job you've run locally |

- Both **must be durable, persistent storage** (a Volume, DBFS, or cloud storage) — never a local/ephemeral path, or you lose all progress on cluster restart.
- **Never reuse** a checkpoint location across two different streaming queries/tables — Spark will get confused about state ownership; each stream needs its own checkpoint path.
- If you **delete the checkpoint**, Auto Loader has no memory of what it already ingested and will **reprocess all files from scratch** — this is actually a valid, intentional way to force a full backfill/reset, but it means you'll get duplicate rows in the target unless you also truncate the target table.

## 6. Trigger Modes (batch-like vs continuous)

Since `cloudFiles` is a streaming source, you choose *how* the stream runs via `.trigger(...)`:

```python
.trigger(availableNow=True)          # process everything currently available, then STOP (batch-like, recommended for scheduled Jobs)
.trigger(processingTime="5 minutes") # micro-batch every 5 min, keeps running continuously
.trigger(once=True)                  # legacy version of availableNow, processes one big batch then stops
```

**Exam-relevant pattern**: For **scheduled, Job-orchestrated ingestion** (the most common real-world + exam scenario — think of it as the Auto-Loader equivalent of an ADF pipeline trigger), you use `trigger(availableNow=True)` inside a Databricks Job that runs on a schedule. This gives you the low operational cost of batch (cluster spins up, processes what's new, spins down) with all of Auto Loader's incremental-tracking and schema-handling benefits. This is different from a 24/7 running continuous stream, which is used for true near-real-time needs and costs more (cluster runs constantly).

## 7. `read_files()` — the SQL-native sibling

Databricks SQL also exposes `read_files()` table-valued function, which wraps Auto Loader/`cloudFiles`-like capability for ad hoc SQL querying of files, and is used inside `CREATE STREAMING TABLE` definitions in Lakeflow Declarative Pipelines (formerly DLT):

```sql
CREATE OR REFRESH STREAMING TABLE main.bronze.orders
AS SELECT * FROM STREAM read_files(
  '/Volumes/main/landing/orders/',
  format => 'json',
  schemaLocation => '/Volumes/main/bronze/_schemas/orders'
);
```

## 8. Local PySpark equivalent (Jupyter)

Open-source PySpark **does support** `cloudFiles`... **no, it does not** — `cloudFiles` is a Databricks-Runtime-proprietary streaming source, unavailable in plain OSS Spark. For local practice, use the standard **file-source streaming** which mirrors the same directory-listing-incremental concept, minus Databricks' schema evolution/rescue features:

```python
schema = "order_id INT, customer STRING, amount DOUBLE, order_ts TIMESTAMP"

df = (spark.readStream
      .format("json")                 # instead of "cloudFiles"
      .schema(schema)                 # OSS file source requires explicit schema for streaming
      .option("maxFilesPerTrigger", 10)
      .load("data/landing/orders/"))

query = (df.writeStream
         .format("delta")
         .option("checkpointLocation", "data/checkpoints/orders")
         .trigger(availableNow=True)
         .start("data/bronze/orders"))

query.awaitTermination()
```

This teaches the *streaming file-source + checkpoint* mental model that Auto Loader is built on — for the actual exam-tested behaviors (schema evolution modes, `_rescued_data`, file notification), rely on Databricks Free Edition Volumes + `cloudFiles`, since those are Databricks-Runtime-only features and the free tier fully supports them via Volumes.

## 9. Edge Cases (exam favorites, consolidated)

- Auto Loader **schema inference samples a subset of files**, not the entire dataset — if early files aren't representative (e.g., a rare column only appears in file #50,000), inference can miss it initially; that's exactly what `_rescued_data`/schema evolution exists to catch later.
- Changing `cloudFiles.format` or fundamentally altering source file structure **without** changing the schema/checkpoint locations can cause **stream failures or silently wrong results** — best practice: new source contract → new checkpoint + new schema location.
- `cloudFiles.maxFilesPerTrigger` / `cloudFiles.maxBytesPerTrigger` control micro-batch size — important for controlling cluster memory pressure on very large backlogs; without limits, the first run after a huge backlog builds up can try to pull everything at once.
- Case sensitivity: by default schema inference is **case-insensitive** for column matching; a source file with `OrderID` and another with `orderid` may be treated as the same column — controllable via `cloudFiles.schemaHints` and `readerCaseSensitive`.
- Corrupt/unreadable files (e.g., truncated Parquet) can halt a stream unless you configure `badRecordsPath` (for the OSS-style options) or rely on `_rescued_data` handling for parseable-but-mismatched records — a fully unreadable file is a different failure mode than a schema mismatch.
- You **cannot** point two different Auto Loader streams (different checkpoint locations) at the **same schema location** expecting isolation — schema location and checkpoint location should be **1:1 with a single stream/table** in standard usage.

---

**Next file:** `D3-03-lakeflow-connect-storage-volumes.md` — Lakeflow Connect, external locations & storage credentials, Unity Catalog Volumes.
