# PySpark Structured Streaming — Revision Notes

## Part 3 of 5 — Your First Streaming Query, Checkpoints, Idempotency, Triggers and Archiving

> **Where we are:** Part 2 gave us working *batch* code that flattens the order JSON. Now we convert it into a **streaming query**, write it to a Delta table, and dig into the machinery that makes streaming reliable: the **checkpoint**, **triggers**, and **archiving of source files**.

---

## 1. Converting batch code to streaming

Only three things change:

1. `spark.read` → **`spark.readStream`**
2. Remove `display(...)` (streams can't be displayed like a static DataFrame; we **write** them instead).
3. Schema handling: **`inferSchema` is not available the same way** (see below).

The **transformations stay exactly the same** (the `select`, `explode_outer`, `drop` lines from Part 2). That is the whole promise of Structured Streaming.

### 1.1 The schema problem

In batch we used `.option("inferSchema", True)`. For streaming:

- Streaming file sources do **not** accept the normal `inferSchema` option.
- Spark has a configuration to allow schema inference in streaming: `spark.sql.streaming.schemaInference = true`. **But serverless compute does not support this property**, so it throws an error.
- The takeaway: **you have to define your own schema**. This is also what you do in **production** anyway (inference is slow, can change from batch to batch and can silently break pipelines).

> **Comparison:** ADF Mapping Data Flows have a similar "import schema / schema drift" decision; in Databricks Auto Loader you can use schema inference with `cloudFiles.schemaLocation` — but with a plain file stream, you give the schema explicitly.

### 1.2 Defining the schema (DDL string)

You can build a `StructType` in Python, or write a **DDL-style string** (shorter). Rules:

- `column_name TYPE` for simple columns.
- **Dictionary → `STRUCT<key: TYPE, ...>`** (nest structs for nested dictionaries).
- **List → `ARRAY<...>`**, and inside you declare what the array holds (here `STRUCT<...>`).

```python
from pyspark.sql.functions import *
from pyspark.sql.types import *

my_schema = """order_id STRING,
        timestamp STRING,
        customer STRUCT<
          customer_id: INT,
          name: STRING,
          email: STRING,
          address: STRUCT<
            city: STRING,
            postal_code: STRING,
            country: STRING
          >
        >,
        items ARRAY<STRUCT<
          item_id: STRING,
          product_name: STRING,
          quantity: INT,
          price: DOUBLE
        >>,
        payment STRUCT<
          method: STRING,
          transaction_id: STRING
        >,
        metadata ARRAY<STRUCT<
          key: STRING,
          value: STRING
        >>"""
```

Read it as a tree: `customer` is a struct containing `address`, which is also a struct; `items` is an array whose elements are structs; `metadata` is an array of key/value structs. (Defining it manually takes time — for big JSONs people print `df.schema` from a batch read and adapt it.)

### 1.3 The streaming reader + transformations

```python
df = (spark.readStream.format("json")
        .option("multiLine", True)
        .schema(my_schema)
        .load("/Volumes/workspace/stream/streaming/jsonsource"))

# ---- Transformations (identical to the batch version) ----
df = df.select("items", "order_id", "timestamp",
               "customer.customer_id", "customer.name", "customer.email",
               "customer.address.city", "customer.address.country",
               "customer.address.postal_code", "payment", "metadata")

df = df.withColumn("items", explode_outer("items"))

df = df.select("items.item_id", "items.price", "items.product_name", "items.quantity",
               "order_id", "timestamp", "customer_id", "name", "email",
               "city", "country", "postal_code",
               "payment.method", "payment.transaction_id", "metadata")

df = df.withColumn("metadata", explode_outer("metadata"))
df = df.select("*", "metadata.key", "metadata.value").drop("metadata")
```

> **Important:** running this cell does **nothing visible**. A streaming DataFrame is **lazy** — it only builds the plan. Nothing is read or processed until an **action** happens. For streaming, the action is **`start()`** on the `writeStream`.

---

## 2. Writing the stream

```python
(df.writeStream.format("delta")
    .outputMode("append")
    .trigger(once=True)
    .option("path", "/Volumes/workspace/stream/streaming/jsonsink/Data")
    .option("checkpointLocation", "/Volumes/workspace/stream/streaming/jsonsink/checkpoint")
    .start())
```

Piece by piece:

| Piece | Meaning |
|---|---|
| `writeStream` | The streaming counterpart of `df.write` |
| `.format("delta")` | Store as **Delta** — structured, queryable |
| `.outputMode("append")` | Only new rows (Part 1) |
| `.trigger(once=True)` | Process what's available now, then stop (see §5) |
| `.option("path", ...)` | Where the data goes |
| `.option("checkpointLocation", ...)` | **Mandatory in practice** — the memory of the stream (see §3, §4) |
| `.start()` | The **action** that launches the query |

**Folder convention:** keep the data and the checkpoint under the same parent folder but in *different sub-folders* (`.../jsonsink/Data` and `.../jsonsink/checkpoint`).

### 2.1 The streaming dashboard

After `start()` the cell shows **stream initializing**, then a dashboard: **input rate vs processing rate, batch duration, averages and latest values**. When the query finishes, the button turns from the green "running" state to a grey one (stopped) — with `once=True` it stops after processing what existed.

### 2.2 Verify what was written

Query the Delta folder with SQL (note the **backticks**, the key above the Tab key — not single quotes):

```sql
%sql
SELECT * FROM delta.`/Volumes/workspace/stream/streaming/jsonsink/Data`
```

With `day1.json` the result is **4 rows**: 2 items × 2 metadata keys. These are not duplicates — the same item appears once per metadata key (`campaign`, `channel`) because both arrays were exploded.

The `jsonsink` folder now contains the `Data` folder (Delta files) and the `checkpoint` folder.

---

## 3. Idempotency — the biggest feature of streaming

**Experiment:** upload `day2.json` into the source folder, then re-run the same write cell (we use `once=True`, so we have to trigger it again).

**Result:** the sink gets **only the day-2 rows** added. Day 1 is **not** processed again. Total rows now: 6 (4 + 2).

**Re-run the query once more** with no new file: nothing changes — still 6 rows.

> **Idempotency = data that was already processed is never processed again.** Think: if 365 files have already been processed, would you want to reprocess all of them every run? Obviously not. Spark handles this **internally, via the checkpoint location.**

You didn't write any "which files have I loaded" logic (unlike a hand-rolled ADF pipeline with watermark tables / lookup activities). The checkpoint does it for you.

---

## 4. The checkpoint folder — internals (interview favourite)

The checkpoint is "the backbone of efficient streaming". It tracks your **state, files, metadata**, everything the query needs to resume. Inside you'll see **one file and three sub-folders**:

```
checkpoint/
 ├── metadata      (file)   → streaming query ID
 ├── sources/      (folder) → which files were read
 ├── offsets/      (folder) → what range/index each batch intends to read
 └── commits/      (folder) → which batches completed successfully
```

### 4.1 `metadata` file

- Stores the **streaming query ID** (plus start timestamp, engine version).
- Purpose: when you re-trigger the query, Spark sees there's already an ID for this checkpoint and **resumes the same query** instead of starting a new one. Ensures continuity and avoids inconsistency after restarts.
- It also helps Spark decide whether it can resume an interrupted job.

### 4.2 `sources` folder — the heart of idempotency

- Tracks the **files Spark has already read**.
- For a file source like JSON, Spark does **not** use Kafka-style offsets; it records the **full path of each file**. So it knows "this file at this path was read".
- If you drop 10 JSON files into the folder, the checkpoint remembers which were picked up and which weren't.
- **Even if you delete `day1.json` and upload a file with the same name again, it will not be processed again**, because that path is already recorded. (Demonstrated live: after deleting and re-uploading `day1.json` and re-running, the table still had 6 rows.)
- Note: this `sources` folder applies to file-type sources like ours. With a **Delta table as a source** the folder content/behaviour differs (e.g., you won't see the same file tracking), but the rest still applies.

### 4.3 `offsets` folder

- Assigns an **index** to the data being read for each batch, i.e. a record of *what this batch is going to process*. Helps when reprocessing the next batch.

### 4.4 `commits` folder — the tick mark

- A batch gets a commit entry **only after it has been successfully written to the destination**.
- If a batch fails for any reason, there is **no commit**, so on the next run Spark **reprocesses that batch**.
- Think of it as a check mark: "this data was read **and** safely written".

> **Precision note (extra):** offsets are written *before* processing and commits *after*. Comparing the two tells Spark exactly where it crashed. Combined with a replayable source and an idempotent sink (Delta), this gives **exactly-once** end-to-end results.

### 4.5 Rules

- You only **define** the checkpoint directory. Spark manages everything inside it.
- **Do not touch or edit these files.** If you mess with them, your streaming query breaks.
- Each streaming query needs **its own** checkpoint location (don't share one between queries).
- In Databricks volumes you can see these folders and even download the files to inspect them.

> **Comparison:** In ADF the closest thing is the tumbling-window trigger state / a manually maintained watermark table. In Databricks Auto Loader the checkpoint is the same idea (plus its own file-discovery state). Checkpoint = *the* mechanism for restart and exactly-once.

---

## 5. Triggers

A **trigger** decides **when the query runs a micro-batch**. "Streaming" is subjective: for some businesses it means every hour, for others every 10 seconds or 1 millisecond. A business processing once a day can't jump to 24 seconds overnight — but Spark/Databricks make it easy to shift from batch to streaming gradually. As a data engineer you must know the options so you can advise the business.

### 5.1 The five trigger types

#### a) Default (no trigger specified)
- Micro-batch 1 runs → as soon as it finishes, micro-batch 2 starts immediately → and so on.
- Speed depends on how long each batch takes to process.

#### b) Fixed interval — `processingTime`
```python
.trigger(processingTime="10 seconds")
```
- Every 10 seconds the query checks the source; if there is data it processes it all, then waits for the next interval.
- Runs **continuously** (green running state) until you stop it or stop the cluster. Needs an **all-purpose cluster** (or job cluster) — not available on serverless free.
- Good when the business says "process every N seconds/minutes".

#### c) `once`
```python
.trigger(once=True)
```
- Process **all data currently available in the source in one micro-batch**, then **stop**. Behaves like a batch job. Great for the first load or scheduled catch-up runs.

#### d) `availableNow` — the better `once`
```python
.trigger(availableNow=True)
```
- Also processes all available data and stops, **but splits the work into multiple small micro-batches** instead of one big batch. Less load, safer when the backlog is large.
- Since you can't predict how much data will have piled up, **`availableNow` is the better choice**.

> **Precision note (extra):** `trigger(once=True)` is considered legacy; `availableNow=True` is the recommended replacement for "process and stop" jobs.

#### e) `continuous`
```python
.trigger(continuous="1 second")
```
- Newest and experimental. **Row-by-row processing, no micro-batches.**
- Limited compatibility: works with a few sources/sinks only (memory, console, **Kafka**) and supports **append-only** style, simple transformations.
- The `"1 second"` is **not** how often data is processed — it is how often the **checkpoint is updated** (since there are no micro-batches to mark boundaries).
- Lowest latency; possibly the future, but "everything is both future and present" — pick what the requirement needs.

### 5.2 Summary

| Trigger | Syntax | Behaviour | Stops by itself? | Typical use |
|---|---|---|---|---|
| Default | *(none)* | Next micro-batch immediately after previous | No | Lowest micro-batch latency |
| Fixed interval | `processingTime="10 seconds"` | Check/process every interval | No | "Every N seconds/minutes" requirement |
| Once | `once=True` | One micro-batch with all data, then stop | Yes | Simple scheduled loads |
| Available now | `availableNow=True` | All data in several micro-batches, then stop | Yes | Scheduled loads / big backlogs |
| Continuous | `continuous="1 second"` | Row-by-row, checkpoint interval | No | Ultra-low latency (Kafka, append only) |

> **In this course we use `once=True`** because the free serverless compute supports only limited triggers (`once` / `availableNow`). Infinite triggers (`processingTime`, default continuous running) give a "not supported on this cluster type" error — you'll see that error again in Part 4. Forgetting to set the trigger on serverless is a very common mistake.

> **Design principle:** there are no hard rules in data engineering — thousands of approaches exist; choose the one that satisfies the requirement.

> **Comparison:** ADF triggers are *external* schedulers that launch a pipeline run (schedule, tumbling window, storage event). Spark triggers are *inside* the query and define the micro-batch cadence of a long-running stream (or a run-and-stop job when `availableNow`). A common pattern: run `availableNow` from a Databricks Job on a schedule — streaming semantics, batch cost.

---

## 6. Archiving processed source files

### 6.1 The problem

A source folder with `day1.json … day365.json` becomes a mess. If you receive 10 or 100 files per day it is unmanageable. Ideally the **source folder contains only new files**, and processed ones go to an **archive directory**. It improves readability, and the engine has fewer files to list/scan.

### 6.2 Behaviour (important — easy to get wrong)

Files are **not moved immediately after processing**:

1. `file1` arrives and is processed → it **stays in the source** folder.
2. When the **next new file** (`file2`) arrives and gets processed → **`file1` is moved to the archive**; `file2` stays in source.
3. So the source folder always holds the **most recently processed file** (plus any not-yet-processed ones).
4. **Re-uploading an already processed file** (same name/path) → no processing happens (idempotency), so **nothing is archived and the duplicate just sits there**. It is "garbage" that waits until a *new* file arrives and triggers processing.
5. When a genuinely new file is processed, the previously processed file(s) move to the archive. (In the demo, the re-uploaded duplicate `day1.json` stayed behind, because that name already existed in the archive and it had been processed before.)

### 6.3 Code

```python
# Create the folders
dbutils.fs.mkdirs("/Volumes/workspace/stream/streaming/jsonsourcenew")
dbutils.fs.mkdirs("/Volumes/workspace/stream/streaming/jsonsourcearchive")

df = (spark.readStream.format("json")
        .option("multiLine", True)
        .schema(my_schema)
        .option("cleanSource", "archive")                         # default is off
        .option("sourceArchiveDir",
                "/Volumes/workspace/stream/streaming/jsonsourcearchive")
        .load("/Volumes/workspace/stream/streaming/jsonsourcenew"))

# ... same transformations ...

(df.writeStream.format("delta")
    .outputMode("append")
    .trigger(once=True)
    .option("path", "/Volumes/workspace/stream/streaming/jsonsinknew/Data")
    .option("checkpointLocation", "/Volumes/workspace/stream/streaming/jsonsinknew/checkpoint")
    .start())
```

Notes:
- **`cleanSource`** controls what happens to processed files; by default it does nothing. `archive` moves them to `sourceArchiveDir`.
- Use a **new sink and checkpoint** (`jsonsinknew`) for this experiment — a new query needs a new checkpoint.
- **Gotcha:** the helper is **`dbutils.fs.mkdirs`** (with an *s*), not `mkdir`. `dbutils` is available without importing in Databricks notebooks (no `fs` → attribute error too).
- Serverless is slow to refresh the catalog UI; if a folder doesn't appear, refresh again and trust the logs.

### 6.4 The live demo, step by step

| Step | Action | Source folder | Archive folder |
|---|---|---|---|
| 1 | Upload `day1.json`, run | day1 | *(empty)* |
| 2 | Upload `day2.json`, run (first attempt forgot to run the cell, so nothing moved) | day2 | day1 |
| 3 | Re-upload `day1.json` (duplicate), run | day2, day1(dup) | day1 |
| 4 | Upload `day3.json`, run | day3 (+ the duplicate day1 stays, since an already-archived file isn't moved again) | day1, **day2** (moved now because day3 was processed) |

Takeaways:
- A re-sent duplicate never creates corrupt/duplicate rows in the destination — **idempotency again**.
- Archiving is triggered by *new processed data*, not by time.

> **Comparison:** In ADF you'd typically add a *Copy + Delete* (or "move") step to archive source files after a successful load. Here it is a **single reader option** and is tied to the streaming progress.

---

## 7. Quick revision box (Part 3)

- Streaming conversion = `readStream` + explicit **schema** (no inference on serverless; also best practice) + same transformations + `writeStream ... start()`.
- Streaming DataFrames are **lazy**; `start()` is the action.
- Write essentials: `format`, `outputMode`, `trigger`, `path`, **`checkpointLocation`**.
- **Idempotency** = processed files never reprocessed; achieved with checkpoint.
- Checkpoint: `metadata` (query ID), `sources` (files read), `offsets` (what to read), `commits` (successfully written). Don't edit.
- Triggers: default, `processingTime`, `once`, `availableNow` (better once), `continuous` (row-by-row, limited, interval = checkpoint frequency).
- Serverless free tier: only finite triggers → use `once` / `availableNow`.
- Archiving: `cleanSource=archive` + `sourceArchiveDir`; moves happen only when a **new** file is processed.

## 8. Interview / client questions

**Q1. How does Structured Streaming avoid reprocessing files?**
Through the checkpoint location: the `sources` folder records the full path of every file read, `offsets` records the batch ranges, and `commits` marks successfully written batches. On restart, Spark skips files already recorded and re-runs uncommitted batches, giving idempotent processing (exactly-once with an idempotent sink like Delta).

**Q2. `once` vs `availableNow`?**
Both process all available data and stop. `once` does it in a single micro-batch; `availableNow` splits it into multiple micro-batches, so it handles large backlogs with less pressure. `availableNow` is the recommended one.

**Q3. What does the time in `trigger(continuous="1 second")` mean, and when would you avoid continuous mode?**
It's the checkpoint interval, not a processing interval. Avoid it when you need aggregations, other sources/sinks, or anything beyond the limited supported set — it only supports a narrow set (e.g. Kafka, console, memory) with simple append-style operations.

---

*Next: Part 4 — output modes in action (complete vs update with a live demo) and `foreachBatch`.*
