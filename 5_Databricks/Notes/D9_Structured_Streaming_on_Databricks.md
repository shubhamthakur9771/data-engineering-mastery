# D9. Structured Streaming on Databricks
### Complete Guide — Beginner to Databricks Certified Data Engineer Professional Level

> **How to use this doc:** Each subtopic follows **What → Why → Where else (context/comparisons, e.g. ADF) → How (code) → Edge Cases → Exam Traps**. Everything is runnable on **Databricks Free Edition** unless explicitly marked `[PAID/CLUSTER-ONLY]`, in which case a **local PySpark + Jupyter** equivalent or a **theory-only walkthrough** is given instead.

---

## Table of Contents
1. [Structured Streaming Model: Micro-batch vs Continuous](#1)
2. [readStream / writeStream API Basics](#2)
3. [Sources: Files, Kafka, Auto Loader](#3)
4. [Sinks: Delta, foreachBatch, console, others](#4)
5. [Output Modes: append / complete / update](#5)
6. [Triggers: fixed interval, once, availableNow, continuous](#6)
7. [Watermarking](#7)
8. [Windowed Aggregations: Tumbling vs Sliding](#8)
9. [Stateful Operations](#9)
10. [Checkpointing & Fault Tolerance](#10)
11. [Stream-Static and Stream-Stream Joins](#11)
12. [Exactly-Once Semantics](#12)
13. [Monitoring Streaming Queries](#13)
14. [End-to-End Hands-on Pipeline (Auto Loader → Delta, watermark + window agg)](#14)
15. [Checkpoint Recovery & Exactly-Once — Deep Dive Explanation](#15)
16. [Free Edition vs Local Jupyter — What Works Where](#16)
17. [Master Edge-Case Cheat Sheet](#17)
18. [Exam Traps Summary](#18)

---

<a name="1"></a>
## 1. Structured Streaming Model: Micro-batch vs Continuous

### What
Structured Streaming is Spark's engine for treating a **live, unbounded data stream as an ever-growing table**. You write the *same* DataFrame/SQL logic you'd write for batch, and Spark repeatedly (or continuously) applies it to new data as it arrives.

Two execution engines exist:
| Mode | How it works | Latency | Maturity |
|---|---|---|---|
| **Micro-batch (default)** | Spark polls the source at intervals, groups new data into a "micro-batch," runs the batch job, commits results + checkpoint | ~100ms–minutes | Production-grade, default, supports all sources/sinks |
| **Continuous Processing** | Long-running tasks process each record as it arrives (no batching) | ~1ms | **Experimental**, very limited operator/source support, rarely tested deeply, rarely used in production |

### Why
- Unifies batch and streaming code (the "unbounded table" model) — you don't learn two APIs.
- Micro-batch gives you exactly-once semantics with Delta Lake, which continuous mode largely cannot guarantee.

### Where else (ADF/PySpark reference)
- In **Azure Data Factory**, the closest concept is a **tumbling window trigger** pipeline running on a schedule — but ADF triggers a whole pipeline run; Structured Streaming manages state *incrementally* between micro-batches (no restart overhead, retains aggregation state).
- If you've used **Kafka Streams** or **Flink**, Structured Streaming's micro-batch is conceptually similar to Flink's "batch-of-events" windowed processing, but Flink defaults to true continuous/event-at-a-time.

### Edge Cases
- Continuous mode only supports a small subset: `map`, `filter`, `select` — **no aggregations, no joins, no window functions**. If you `groupBy` in continuous mode → runtime error.
- Continuous mode does **not** guarantee exactly-once end-to-end (only at-least-once) unless the sink is idempotent.
- Switching a query from micro-batch to continuous (or vice versa) requires **starting fresh** — checkpoints are not compatible across modes.

### Exam Trap
The exam will describe a scenario needing millisecond latency and ask "which trigger/mode?" — correct answer is **usually still micro-batch with a small `processingTime` trigger**, because continuous mode is rarely the "supported production" answer given its experimental status and operator limitations.

---

<a name="2"></a>
## 2. readStream / writeStream API Basics

### What
- `spark.readStream` → returns a **streaming DataFrame** (structurally identical to a batch DataFrame, but flagged internally as streaming — `df.isStreaming == True`).
- `.writeStream` → configures and starts a **StreamingQuery** (an actively running background job on the cluster).

### Why
This mirrors the DataFrame API you already know from PySpark batch jobs — transformations (`select`, `filter`, `withColumn`, `groupBy`) work identically. Only I/O and execution control differ.

### Code — Minimal Skeleton
```python
# READ
streaming_df = (
    spark.readStream
        .format("delta")            # or "cloudFiles", "kafka", "rate", "socket"
        .option("maxFilesPerTrigger", 100)
        .load("/path/to/source")
)

# TRANSFORM (identical to batch API)
transformed_df = streaming_df.filter("status = 'active'")

# WRITE
query = (
    transformed_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", "/mnt/checkpoints/my_stream")
        .trigger(processingTime="30 seconds")
        .start("/path/to/sink")
)

query.awaitTermination()   # blocks; keeps the query alive in a notebook/job
```

### Where else
- Equivalent to defining a **pipeline** in ADF, but instead of a drag-drop canvas, everything is code. `checkpointLocation` is functionally like ADF's watermark table in incremental copy patterns — it remembers "where I left off."

### Edge Cases
- Calling an **action** (e.g., `.show()`, `.collect()`, `.count()`) directly on a streaming DataFrame → **AnalysisException: Queries with streaming sources must be executed with writeStream.start()**. You cannot `.show()` a streaming DataFrame directly (use `display()` in a Databricks notebook — it wraps a temporary stream under the hood, or use `.writeStream.format("memory")` for debugging).
- Schema **must** be defined explicitly for file-based sources in production (streaming file sources disallow schema inference by default for reliability — exception: Auto Loader can infer/evolve schema, covered in §3).
- If you don't call `.awaitTermination()` in a plain `.py` script, the driver process may exit and kill the stream; in a Databricks **Job**, the job itself keeps the cluster/notebook alive as long as the stream runs (continuous job).
- Multiple `writeStream` calls off the same source DataFrame create **independent** StreamingQueries (separate checkpoints needed for each), unless you explicitly fan out using `foreachBatch` (§4).

### Exam Trap
Know that `df.isStreaming` is the property used to programmatically check if a DataFrame is a streaming one — occasionally tested in "predict the error" questions.

---

<a name="3"></a>
## 3. Sources

### 3.1 File Source (`format("json"/"csv"/"parquet"/...)`)

**What:** Spark watches a directory and treats new files landing in it as new streaming input.

**Code:**
```python
schema = "id INT, name STRING, event_time TIMESTAMP"

df = (
    spark.readStream
        .format("json")
        .schema(schema)                 # REQUIRED for file sources
        .option("maxFilesPerTrigger", 50)
        .load("/mnt/raw/json_events/")
)
```

**Edge Cases:**
- File source **lists the entire directory** on every trigger by default (`O(n)` directory listing) — this becomes catastrophically slow with millions of files. This is *precisely* why **Auto Loader** was built (§3.3).
- Files must be **written atomically** (renamed into place) into the source directory; if a process writes partial files in-place, Spark may pick up incomplete files.
- New files that arrive with the **same name** as a previously-processed file are **ignored** (idempotency by filename, not by content).
- Deleting/modifying already-processed files does **not** trigger reprocessing.

---

### 3.2 Kafka Source `[Partially Free-Edition Limited]`

**What:** Reads from a Kafka topic as a stream; each Kafka message becomes a row with columns: `key, value, topic, partition, offset, timestamp, timestampType`.

**Code:**
```python
kafka_df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "broker1:9092,broker2:9092")
        .option("subscribe", "orders-topic")
        .option("startingOffsets", "latest")   # or "earliest" or JSON offsets
        .load()
)

parsed_df = kafka_df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
```

**Where else (ADF reference):** Kafka source ≈ ADF's "Event Hub"/"Kafka" linked service reading into a pipeline, except Structured Streaming keeps a persistent connection and tracks **offsets** in the checkpoint instead of relying on watermark columns in a control table.

**[Free Edition / Local Note]:** Databricks Free Edition typically has **no external network access to arbitrary Kafka brokers** and no bundled Kafka cluster. To practice locally:
```bash
# Local: run Kafka via Docker (docker-compose) then connect with local PySpark
pip install pyspark==<your-databricks-runtime-matching-version>
```
```python
# Local Jupyter + PySpark, using a locally running Kafka broker
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "test-topic")
      .load())
```
If you cannot run Kafka locally, **use the `rate` source** (`spark.readStream.format("rate")`) to simulate a continuously arriving stream for practicing windowing/watermarking logic — it generates synthetic rows with a timestamp + monotonically increasing value, no external dependency needed.

**Edge Cases:**
- `startingOffsets="latest"` on **first run only** — after the first checkpoint is written, offsets always resume from the checkpoint, ignoring this option on restart.
- Kafka retention: if your stream is down longer than the topic's `retention.ms`, offsets recorded in the checkpoint may no longer exist on the broker → **query fails with "offsets out of range."** Fix: set `.option("failOnDataLoss", "false")` (accepts data loss) or rebuild the checkpoint.
- Kafka source does not preserve message order **across partitions** (only within a partition) — never assume global ordering.

**Exam Trap:** Know `failOnDataLoss` default is `true` — the exam likes to test what happens when offsets expire mid-stream.

---

### 3.3 Auto Loader (`cloudFiles`) — **Professional-exam favorite**

**What:** Databricks-native, production-grade evolution of the file source. Uses cloud-native notification services (or scalable file listing) to incrementally and efficiently discover new files, at massive scale, without listing the whole directory every trigger.

**Two file discovery modes:**
| Mode | How | Best for |
|---|---|---|
| **Directory listing** (`cloudFiles.useNotifications = false`, default) | Incrementally lists only new files since last checkpoint using optimized listing | Simpler setup, works everywhere, good for moderate file volume |
| **File notification** (`cloudFiles.useNotifications = true`) `[Cloud/Paid infra feature]` | Subscribes to cloud provider event notifications (e.g., Azure Event Grid + Queue Storage, AWS SNS/SQS) — Databricks auto-provisions these resources | Very high file volumes (millions of files/day), lower listing cost |

**Code:**
```python
autoloader_df = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/mnt/checkpoints/orders_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # default
        .load("/mnt/raw/orders/")
)
```

**Why (vs plain file source):**
- Schema **inference AND evolution** built-in (tracked in `schemaLocation`) — new columns in incoming files are detected automatically instead of erroring out.
- Scales to millions of files economically via checkpointed file-state tracking (RocksDB-backed) instead of re-listing.
- Handles **rescued data**: columns that don't match the inferred schema (type mismatches, unexpected fields) are captured in a special `_rescued_data` column instead of silently dropped or crashing the job.

**Where else (ADF reference):** Auto Loader is the closest Databricks-native equivalent to an ADF pipeline with a **"Get Metadata" + incremental file watermarking pattern**, but fully automated and stateful — you don't need to build your own "last modified" tracking table.

**Edge Cases:**
- `schemaEvolutionMode` options and behavior:
  - `addNewColumns` (default): stream **fails intentionally** the first time a new column appears (to let you acknowledge the schema change), then restarts cleanly with the new column added.
  - `rescue`: new/mismatched columns always routed to `_rescued_data`, stream never fails.
  - `failOnNewColumns`: stream fails and stays failed until schema is manually updated.
  - `none`: new columns are ignored/dropped silently.
- **`inferColumnTypes`** defaults to `false` — without it, all inferred columns default to `STRING` type, a very common exam trap.
- Auto Loader needs a **separate directory for `cloudFiles.schemaLocation`** from the data checkpoint — mixing them or omitting it entirely is a common misconfiguration.
- File notification mode `[requires cloud resource creation permissions — may not work on Free Edition]`: needs the Databricks-associated service principal to have rights to create Event Grid subscriptions/queues. On Free Edition or restricted workspaces, **fall back to directory listing mode** (the default) — fully sufficient for learning/certification purposes.
- Duplicate file handling: Auto Loader guarantees **exactly-once file processing** via its own internal RocksDB-based state store, independent of the Structured Streaming checkpoint offsets — this is what allows very large backlogs to be processed reliably.

**Exam Trap:** The exam frequently asks "why did my Auto Loader stream fail after a new column appeared in source files?" → Answer: default `schemaEvolutionMode=addNewColumns` intentionally fails once, by design, to force awareness — **not a bug**.

---

<a name="4"></a>
## 4. Sinks: Delta, foreachBatch, console, others

### 4.1 Delta Sink (most common in production)
```python
(transformed_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/mnt/checkpoints/orders_delta")
    .toTable("catalog.schema.orders_silver"))   # Unity Catalog 3-level naming
```
**Why:** Delta sink gives ACID transactions, exactly-once write semantics (via checkpoint + Delta transaction log coordination), schema enforcement, and immediate queryability by BI tools/batch jobs on the same table — the classic **Medallion Architecture** (bronze → silver → gold) building block.

### 4.2 `foreachBatch` — the escape hatch
**What:** Lets you treat each micro-batch as a **regular batch DataFrame** and run arbitrary batch logic (writes to multiple sinks, upserts via `MERGE`, calling non-streaming-native connectors like JDBC).

```python
def upsert_to_delta(batch_df, batch_id):
    (batch_df.createOrReplaceTempView("updates"))
    batch_df.sparkSession.sql("""
        MERGE INTO catalog.schema.customers_gold t
        USING updates s
        ON t.customer_id = s.customer_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

(transformed_df.writeStream
    .foreachBatch(upsert_to_delta)
    .option("checkpointLocation", "/mnt/checkpoints/customers_merge")
    .start())
```
**Why:** MERGE/upsert (SCD Type 1/2 patterns) is **not natively supported** as a streaming output mode — `foreachBatch` is the standard, exam-tested workaround.

**Edge Cases:**
- `foreachBatch` function can be called **more than once for the same `batch_id`** on task retries/failures → your logic **must be idempotent** (e.g., MERGE is naturally idempotent; a plain `INSERT` is not — duplicates possible on retry unless you dedupe).
- Actions inside `foreachBatch` run on the **driver**, using the passed `batch_df` — you can freely mix streaming-sourced data with batch reads/writes to other tables inside this function.
- Writing to **multiple sinks** from one stream: use `foreachBatch` and `batch_df.persist()` before writing to sink A and sink B, then `.unpersist()`, to avoid recomputing the batch DataFrame twice.

### 4.3 Console Sink (debugging only)
```python
query = df.writeStream.format("console").outputMode("append").start()
```
Prints micro-batch results to driver logs/notebook output. **Never used in production** — only for local debugging in Jupyter/notebooks.

### 4.4 Memory Sink (debugging only)
```python
query = df.writeStream.format("memory").queryName("debug_table").outputMode("complete").start()
spark.sql("SELECT * FROM debug_table").show()
```
Stores results in an **in-memory table** queryable via SQL — useful in local Jupyter for inspecting stream output without writing files. **Not fault-tolerant, not for production, memory-bound.**

### 4.5 Other Sinks
- `kafka` sink — write transformed stream back to another Kafka topic.
- Custom sinks via `foreach()` (row-by-row, implement `ForeachWriter` — much slower than `foreachBatch`, used only when you truly need per-record logic, e.g., calling an external API per row).

### Edge Cases (general sink rules)
- Every sink writing to persistent storage **requires** a unique `checkpointLocation`. Reusing a checkpoint path across two different queries corrupts both.
- `display()` in a Databricks notebook is itself a lightweight memory-sink-like mechanism — don't confuse it with a production sink.

### Exam Trap
`foreach` vs `foreachBatch`: exam tests that `foreachBatch` is preferred for performance (batch-level, supports DataFrame/SQL ops) whereas `foreach` is row-level and only usable when you need custom per-record side effects (rare, slow).

---

<a name="5"></a>
## 5. Output Modes

| Mode | Meaning | Valid with |
|---|---|---|
| **Append** (default) | Only *new* rows added since last trigger are written to the sink. Cannot be used with aggregations **unless** watermarking is applied (then only *finalized* window rows are appended). | Most transformations; required for Delta file sinks generally |
| **Complete** | The *entire* result table is rewritten to the sink every trigger. Only feasible for aggregations with bounded/manageable result size. | `groupBy` aggregations without watermark limits, `memory`/`console` sinks for debugging |
| **Update** | Only rows that *changed* since the last trigger are written (new + updated aggregate rows). | Aggregations where you want incremental updates, e.g., writing running counts to a Delta table for near-real-time dashboards |

### Code Example — mode differences on the same aggregation
```python
counts = df.groupBy("category").count()

# complete: rewrites entire "category counts" table every trigger
counts.writeStream.outputMode("complete").format("console").start()

# update: only categories whose count changed this trigger
counts.writeStream.outputMode("update").format("console").start()
```

### Edge Cases
- **Append mode + aggregation without watermark** → **AnalysisException**: Spark refuses to run it because it cannot know when a group is "final" (never emits without a watermark cutoff).
- **Complete mode** on an unbounded `groupBy` (e.g., grouping by `user_id` across millions of users) → state grows unbounded → eventual **OOM** on the driver/executors. Complete mode is only safe when cardinality is small and bounded.
- Delta sink to a table generally requires `append`, `update`, or `complete` depending on the aggregation — but Delta itself, as a sink format, does **not support `update` mode directly for `writeStream.format("delta")`** table writes in all versions — `foreachBatch` + `MERGE` is the standard workaround for true incremental upserts to Delta (see §4.2).

### Exam Trap
The exam loves: *"You have a groupBy aggregation and want output mode append — what's missing?"* → Answer: a **watermark** on the event-time column.

---

<a name="6"></a>
## 6. Triggers

| Trigger | Syntax | Behavior | Use case |
|---|---|---|---|
| **Fixed interval (default)** | `.trigger(processingTime="1 minute")` | Runs micro-batches at the specified interval; if a batch takes longer than the interval, next batch starts immediately after (no overlap, no skipped runs) | Regular near-real-time ingestion |
| **One-time** | `.trigger(once=True)` *(deprecated)* | Processes **all available data as a single micro-batch**, then stops. **Deprecated** in favor of `availableNow`. | Legacy jobs |
| **Available-now** | `.trigger(availableNow=True)` | Processes **all currently available data in multiple micro-batches** (respecting `maxFilesPerTrigger`/`maxBytesPerTrigger` limits), then stops automatically. Combines the "batch-like, run-and-stop" behavior of `once` with the resource-friendly chunking of continuous triggers. | **The recommended pattern for scheduled/orchestrated "streaming-as-batch" jobs** — e.g., a Databricks Job that runs every hour via a job scheduler (analogous to an ADF tumbling window trigger) |
| **Continuous** | `.trigger(continuous="1 second")` | Enables experimental continuous processing mode (§1) | Ultra-low latency, very limited operator support |
| **No trigger specified** | (default) | Same as fixed interval with the smallest possible interval — runs micro-batches back-to-back as fast as possible | Maximum throughput streaming |

### Code
```python
(df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/mnt/checkpoints/x")
    .trigger(availableNow=True)     # process all backlog then stop
    .start("/mnt/silver/x"))
```

### Why `availableNow` matters for the exam
This is **the** professional-exam pattern for cost-efficient "streaming ingestion, run on a schedule" pipelines: you get Auto Loader's incremental, exactly-once, stateful file tracking, but the cluster **doesn't run 24/7** — a Databricks Job triggers the notebook/task on a schedule (e.g., every 15 min via Job scheduler, similar to an ADF trigger), the stream processes the backlog, and the cluster can then auto-terminate. This is dramatically cheaper than a standing always-on streaming cluster for moderate-latency needs.

### Edge Cases
- `availableNow` still **respects rate limits** (`maxFilesPerTrigger`, `maxBytesPerTrigger`, Kafka's `maxOffsetsPerTrigger`) — so it may still take multiple micro-batches internally, but the query terminates itself once the backlog existing *at start time* is exhausted (new data arriving mid-run is **not** picked up in that same execution).
- If a batch's processing time **exceeds** the fixed interval, Spark does **not** skip or queue extra batches — it just starts the next batch immediately, so your "1 minute" trigger effectively becomes "however long processing actually takes" under sustained backlog — a common cause of ever-growing lag that the exam probes ("what happens if processing time > trigger interval?").
- Continuous trigger interval (e.g., `"1 second"`) is a **checkpoint interval**, not a batch interval — records are still processed individually/continuously; this distinction is exam-tested.

### Exam Trap
Given a scenario "cost-sensitive, hourly batch-like ingestion using Auto Loader, cluster should shut down after" → correct trigger is **`availableNow=True`**, NOT `once=True` (deprecated) and NOT a fixed `processingTime` (which never stops).

---

<a name="7"></a>
## 7. Watermarking

### What
A **watermark** tells Spark: *"I don't expect to see event-time data older than `(max event time seen so far) - threshold`."* It bounds how long Spark keeps state around for late-arriving data, enabling old aggregation state to be dropped (preventing unbounded memory growth) and enabling `append` mode output for aggregations.

### Code
```python
from pyspark.sql.functions import window, col

windowed_counts = (
    df
    .withWatermark("event_time", "10 minutes")   # tolerate up to 10 min lateness
    .groupBy(window(col("event_time"), "5 minutes"))
    .count()
)
```

### Why
- Without a watermark, Spark must keep **all** aggregation state forever (every group ever seen) → unbounded memory growth → eventual job failure.
- With a watermark, once the "current max event time – threshold" passes a window's end boundary, that window is considered **final**, its state is dropped, and (in append mode) the result row is emitted exactly once.

### Where else (ADF reference)
There is no direct ADF equivalent — ADF has no native concept of event-time lateness tolerance; this is a stream-processing-specific concept shared with Kafka Streams/Flink ("allowed lateness").

### Edge Cases
- **Watermark must be defined on the same column used for windowing**, and `.withWatermark()` **must be called before** `.groupBy(window(...))` in the chain — order matters.
- Watermark threshold is a **trade-off**: too short → legitimately late data gets dropped (never counted); too long → more memory held, more latency before final results emit.
- Watermark is computed from the **maximum event time seen across all partitions/tasks so far** — if one partition/source is lagging (e.g., one Kafka partition stalls), the watermark can advance based on a *different*, faster partition, causing that lagging partition's data to be **dropped as "too late"** even though it wasn't actually late from its own source's perspective. This is a classic professional-exam edge case.
- Data arriving **later than the watermark threshold** is **silently dropped** in aggregation contexts (not errored) — unless you're only filtering/deduplicating (see stateful ops §9), where watermark still bounds state but behavior differs slightly per operation.
- Watermark only affects **stateful** operations (aggregations, joins, dedup) — it has zero effect on stateless transformations like `filter`/`select`.
- In `update`/`complete` mode, the watermark still limits *state retention* but you may see intermediate (non-final) results for a window multiple times before it's dropped — only `append` mode guarantees a window emits exactly once, upon finalization.

### Exam Trap
"Why is my append-mode windowed aggregation producing NO output at all, even though data is flowing?" → Because no window has yet become "final" per the watermark (max event time hasn't advanced past `window_end + watermark_threshold` yet) — this is expected, not a bug, especially early in a stream's life or with sparse data.

---

<a name="8"></a>
## 8. Windowed Aggregations: Tumbling vs Sliding

### Tumbling Windows
**What:** Fixed-size, **non-overlapping** windows. Each event belongs to exactly one window.
```python
df.withWatermark("event_time", "10 minutes") \
  .groupBy(window(col("event_time"), "5 minutes")) \
  .agg({"amount": "sum"})
```
`window("event_time", "5 minutes")` → windows like `[00:00-00:05)`, `[00:05-00:10)`, etc.

### Sliding Windows
**What:** Fixed-size windows that **overlap**, advancing by a smaller "slide" interval. An event can belong to **multiple** windows.
```python
df.withWatermark("event_time", "10 minutes") \
  .groupBy(window(col("event_time"), "10 minutes", "5 minutes")) \
  .agg({"amount": "sum"})
```
`window("event_time", "10 minutes", "5 minutes")` → 10-minute windows starting every 5 minutes (each event counted in 2 overlapping windows) — e.g., `[00:00-00:10)`, `[00:05-00:15)`.

### Why
- Tumbling: simple periodic rollups (e.g., "orders per 5-minute bucket").
- Sliding: smoother, more responsive trend metrics (e.g., "rolling 10-minute average, updated every minute") — common in fraud detection/anomaly monitoring scenario questions.

### Where else (ADF reference)
Conceptually similar to ADF's **tumbling window trigger** (tumbling only — ADF has no native sliding-window equivalent); sliding windows are a Spark/streaming-engine-specific construct.

### Edge Cases
- `window` column in the output is a **struct** with `start` and `end` fields — you typically `.select("window.start", "window.end", "sum(amount)")` to flatten it for downstream consumption.
- Sliding window with a slide interval that doesn't evenly divide the window size is allowed but produces **uneven/irregular window boundaries** — best practice is to keep slide as a clean divisor of window length.
- Combining **grouping by an additional key** with windowing is common and fully supported:
  ```python
  df.groupBy(window("event_time", "5 minutes"), "category").count()
  ```
- Session windows (a third, dynamic-length window type keyed by inactivity gaps) also exist via `session_window()` — less commonly tested but worth knowing exists for "dynamic gap-based windows" scenario questions.

### Exam Trap
Distinguish "window" (event-time bucket) from "trigger interval" (how often Spark checks for new data) — these are **independent, unrelated concepts** that the exam frequently conflates in wrong-answer choices.

---

<a name="9"></a>
## 9. Stateful Operations

### What
Any operation where Spark must **remember information across micro-batches** to produce correct results: aggregations (`groupBy`), deduplication (`dropDuplicates` with watermark), stream-stream joins, and custom arbitrary state via `mapGroupsWithState` / `flatMapGroupsWithState`.

### 9.1 Streaming Deduplication
```python
deduped = (
    df.withWatermark("event_time", "10 minutes")
      .dropDuplicates(["order_id", "event_time"])
)
```
**Why:** Removes duplicate records (e.g., from at-least-once source delivery like Kafka producer retries) within the watermark-bounded window — without a watermark, Spark would need to remember **every unique key ever seen, forever**.

### 9.2 Arbitrary Stateful Ops — `mapGroupsWithState` / `flatMapGroupsWithState` `[Advanced/Professional-exam]`
**What:** Custom, user-defined state machines per group key (e.g., tracking a "session" per user with custom logic: start session, update session, expire session after timeout).
```python
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

def update_session_state(user_id, events, state: GroupState):
    if state.hasTimedOut:
        state.remove()
        return []  # emit session-closed record, simplified
    # custom logic to merge new events into existing state
    ...
    state.update(new_state)
    state.setTimeoutDuration("30 minutes")
    return [...]

result = events_df.groupByKey(lambda row: row.user_id) \
    .flatMapGroupsWithState(
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
        func=update_session_state
    )
```
**Why:** Used for custom sessionization, complex event pattern detection, running custom business-logic state machines that built-in `window()`/`groupBy()` can't express.

### Edge Cases
- `mapGroupsWithState` supports only ONE output row per group per trigger; `flatMapGroupsWithState` supports **zero-to-many** — this distinction is exam-relevant.
- State store is backed by **RocksDB (recommended)** or in-memory HDFS-state-store (default in some configs) — for production professional-scale streams, **RocksDB state store** (`spark.sql.streaming.stateStore.providerClass`) is strongly recommended to avoid driver/executor OOM on large state, and is explicitly a tested professional-exam concept.
- `dropDuplicates` **without** a watermark column in the dedup key set will retain **unbounded state forever** — a very common professional-exam "identify the memory leak" scenario.
- State schema changes (e.g., changing the aggregation logic or grouping columns) between restarts of the *same* checkpoint are generally **not supported** — you must use a new checkpoint location, or in some cases explicitly evolve via `stateSchemaVersion` config for supported operator changes only.

### Exam Trap
"Deduplication in streaming without watermark" → memory grows unbounded → correct fix is always to add `.withWatermark()` before `.dropDuplicates()`, and include the event-time column in the checked columns.

---

<a name="10"></a>
## 10. Checkpointing & Fault Tolerance

### What
The **checkpoint directory** (set via `.option("checkpointLocation", ...)`) stores everything Spark needs to resume a stream exactly where it left off after a failure or planned restart:
- **Offsets/source progress** (e.g., which Kafka offsets or which files have been read).
- **State store data** (aggregation state, dedup state, join buffers) — as RocksDB/HDFS-backed state files.
- **Metadata / commit log** — records which batches were fully, successfully committed to the sink.
- **Sink-specific metadata** (e.g., for Delta sink, the transaction IDs used to guarantee idempotent writes).

### Why
This is what makes Structured Streaming **fault-tolerant**: if the cluster crashes mid-batch, on restart Spark reads the checkpoint, determines the last successfully committed batch, and **reprocesses only from that point** — neither losing data nor (with a transactional sink like Delta) duplicating it.

### Where else (ADF reference)
Checkpointing replaces the manual "watermark table" / "last processed timestamp" pattern you'd hand-build in an ADF incremental-load pipeline — it's automatic, transactional, and far more granular (down to file/offset level, not just a coarse timestamp column).

### Edge Cases — **Critical, heavily exam-tested**
- **Never reuse a checkpoint location across two different queries** — corrupts both (offsets/state become inconsistent with the actual query logic).
- **Never delete/move a checkpoint** unless you intend to fully reprocess from scratch (loses all "already processed" tracking → duplicates on Delta if the sink write isn't otherwise deduped, or full reprocessing of file/Kafka sources).
- Changing the **query logic** significantly (e.g., adding a new aggregation, changing the grouping columns, changing the output schema in incompatible ways) after a checkpoint exists can cause the stream to **fail to restart** — Spark validates that the new plan is compatible with the saved state. Minor changes (filter conditions, non-stateful transformations) are usually safe; changing stateful operator structure often is not.
- Checkpoint location must be on **durable, fault-tolerant storage** (DBFS/cloud object storage/ADLS/S3) — never local disk on a worker node (lost on cluster restart/scale-down) `[on local Jupyter: use a durable local folder outside any temp directory, and understand this is single-machine only — no distributed fault tolerance to demo locally, but the checkpoint-resume behavior itself still works]`.
- If you change the **cluster's Databricks Runtime version** drastically, occasionally the checkpoint's internal format compatibility should be verified — generally forward-compatible but worth knowing as an edge case for long-lived production streams.

### Exam Trap
"Stream fails to restart after adding a new `groupBy` column" → root cause: **checkpoint's saved state schema is incompatible with new query plan** → correct fix: use a **new checkpoint location** (accepting reprocessing/state reset), not "just restart the cluster."

---

<a name="11"></a>
## 11. Stream-Static and Stream-Stream Joins

### 11.1 Stream-Static Join
**What:** Joining a streaming DataFrame with a regular (batch/static) DataFrame — e.g., enriching a stream of orders with a static `dim_customers` table.
```python
static_customers = spark.read.table("catalog.schema.dim_customers")

enriched = streaming_orders.join(static_customers, on="customer_id", how="left")
```
**Edge Cases:**
- The static side is **re-read fresh on every micro-batch by default is FALSE** — actually Spark caches the static DataFrame's plan; if the underlying static table changes, you need to **explicitly re-read/re-cache** (or rely on Delta's auto-refresh behavior when the static side is a Delta table, which does pick up new commits on each micro-batch scan since it's re-evaluated per trigger — but genuinely long-cached static DataFrames via `.cache()` will NOT reflect updates until uncached/recomputed).
- Only **left outer, inner, and left semi** joins are supported when the **streaming side is the left/outer side**; a **right outer or full outer join with the stream on the outer side is NOT supported** (Spark cannot know if a "no-match" streaming row will eventually match without buffering it forever) — stream-static right/full outer joins throw an `AnalysisException`.

### 11.2 Stream-Stream Join `[Professional/Advanced]`
**What:** Joining two independent streaming DataFrames — e.g., joining a stream of `clicks` with a stream of `impressions` to compute ad conversion, matching within a time window.
```python
clicks = spark.readStream...withWatermark("click_time", "2 hours")
impressions = spark.readStream...withWatermark("imp_time", "3 hours")

joined = impressions.join(
    clicks,
    expr("""
        clickAdId = impressionAdId AND
        click_time >= imp_time AND
        click_time <= imp_time + interval 1 hour
    """),
    "inner"
)
```
**Why watermarks are mandatory here:** Spark must buffer rows from **both sides** until it's sure no future match is possible; without watermarks on **both streams** plus a **time-range join condition**, state grows unbounded forever → stream-stream joins **require** watermarks (inner joins can technically run without, but will buffer indefinitely — strongly discouraged and generally disallowed for outer joins).

**Edge Cases:**
- **Outer stream-stream joins** (`left_outer`, `right_outer`) additionally **require** an explicit time-range/interval join condition (not just watermarks) so Spark knows when to emit a "no-match found" row (a NULL-padded row) — omitting the range condition throws an `AnalysisException` for outer joins specifically.
- Each side's watermark + the join's time constraints jointly determine how long state is buffered per side — mismatched or overly generous watermarks can cause excessive state growth.
- **Full outer stream-stream joins** are supported in newer runtimes but historically more limited — check the specific Databricks Runtime's release notes for the exact supported join types (this evolves across versions, a known "it depends on DBR version" exam-answer pattern).

### Exam Trap
"Stream-stream outer join stream keeps growing state indefinitely" → root cause: **missing or too-generous watermark**, or **missing time-range predicate** in the join condition.

---

<a name="12"></a>
## 12. Exactly-Once Semantics

### What
"Exactly-once" means every input record affects the final result **exactly one time** — no duplicates, no data loss — **end-to-end**, from source through processing to sink.

### How it's achieved (the professional-exam core concept)
Exactly-once in Structured Streaming is a **combination of three properties**, ALL of which must hold:
1. **Replayable source** — the source can re-deliver data from a specific offset/position (files by path, Kafka by offset, Auto Loader by its internal file-tracking state). This makes the *input side* deterministic/idempotent on retry.
2. **Checkpointing of offsets + state** (§10) — Spark tracks exactly which micro-batch/offsets have been fully processed.
3. **Idempotent / transactional sink** — the sink must be able to either (a) reject/ignore a rewrite of an already-committed batch, or (b) atomically commit a batch's results exactly once. **Delta Lake sinks provide this natively** — Delta's transaction log records the streaming batch ID with each commit, so if Spark retries a batch after a partial failure, Delta recognizes the batch was already committed and **skips the duplicate write**.

### Why this matters
Without ALL three legs, you only get **at-least-once** (possible duplicates on retry) — a common professional-exam scenario is: *"Sink is a plain JDBC table via foreachBatch doing INSERT — is this exactly-once?"* → **No**, because plain `INSERT` in `foreachBatch` is not idempotent on retry → you get at-least-once unless you add your own idempotency (e.g., `MERGE`, or a unique constraint + `INSERT ... ON CONFLICT DO NOTHING` equivalent).

### Edge Cases
- Structured Streaming's exactly-once guarantee is about **Spark's own processing + checkpoint**, not automatically about arbitrary downstream systems — any custom sink (`foreach`, JDBC via `foreachBatch`, calling an external API) needs the **developer** to build idempotency in.
- Kafka **sink** is only exactly-once for the write **if you also design for idempotent consumption downstream** — Kafka producer retries from Spark can create duplicate messages in the target topic (Kafka's own idempotent producer settings help but are a Kafka-side concern, not automatic via Structured Streaming alone).
- `foreach`/`foreachBatch` functions being called multiple times for the same batch on task retry is expected behavior — **your function's idempotency is your responsibility.**
- Continuous processing mode (§1) provides only **at-least-once**, not exactly-once — a frequently tested distinction.

### Exam Trap
"Which combination of source + sink guarantees exactly-once out of the box with zero extra developer work?" → **Auto Loader (or Kafka with checkpointing) → Delta table sink**. Any other sink (JDBC insert, console, custom `foreach`, Kafka sink) needs additional idempotency work by the developer.

---

<a name="13"></a>
## 13. Monitoring Streaming Queries

### What
Tools/APIs to observe a running StreamingQuery's health, throughput, latency, and backlog.

### 13.1 Programmatic Monitoring
```python
query = df.writeStream. ... .start()

query.id                     # unique, persists across restarts (tied to checkpoint)
query.runId                  # changes every time the query (re)starts
query.status                 # {"message": ..., "isDataAvailable": ..., "isTriggerActive": ...}
query.lastProgress            # detailed JSON: batch duration, input/output rows/sec, sources, sink, state ops
query.recentProgress          # array of recent progress reports
query.awaitTermination(timeout=None)
query.stop()
```
Key fields inside `lastProgress` (JSON) to know for the exam:
- `inputRowsPerSecond` vs `processedRowsPerSecond` — if input consistently exceeds processed rate → **the stream is falling behind (backlog growing)**.
- `durationMs` — breakdown of time spent in `addBatch`, `getBatch`, `queryPlanning`, etc.
- `stateOperators` — array with `numRowsTotal`, `numRowsUpdated`, `memoryUsedBytes` per stateful operator — key for diagnosing state bloat.
- `sources` / `sink` — per-source offset progress (e.g., Kafka's `startOffset`/`endOffset`).

### 13.2 Databricks UI — **Structured Streaming tab**
In a Databricks notebook running a stream, the cell shows a live **Structured Streaming dashboard**: input rate, processing rate, batch duration, and (for aggregations) aggregation state size over time — directly in the notebook UI, no extra code needed.

### 13.3 Spark UI — "Streaming Query" tab / Cluster metrics
The cluster's Spark UI (`Streaming` / `Structured Streaming` tab) shows historical batch details, and standard **Spark UI Jobs/Stages/SQL tabs** apply to each micro-batch's underlying jobs for deep debugging (e.g., data skew within a batch).

### 13.4 Listener API `[Professional/Advanced]`
```python
from pyspark.sql.streaming import StreamingQueryListener

class MyListener(StreamingQueryListener):
    def onQueryStarted(self, event): print("started", event.id)
    def onQueryProgress(self, event): print(event.progress.prettyJson)
    def onQueryTerminated(self, event): print("terminated", event.id)

spark.streams.addListener(MyListener())
```
**Why:** Enables pushing streaming metrics to external monitoring systems (e.g., custom alerting, writing metrics to a monitoring Delta table, integrating with observability tools) — this is the exam-relevant "how do you build custom alerting on a streaming pipeline" answer.

### Edge Cases
- `query.id` stays the same across restarts (as long as the same checkpoint is used); `query.runId` changes every restart — useful to distinguish "same logical stream, Nth restart" vs "a genuinely new stream."
- Databricks Jobs UI also shows a "Streaming" indicator and lets you set up **alerts on stream failure** — for production monitoring, combine Job-level failure alerts + `lastProgress` metrics pushed to a monitoring table/dashboard.
- A query showing `isTriggerActive: false` with a stable low `inputRowsPerSecond` doesn't necessarily mean failure — could simply mean no new data has arrived (idle stream is normal, not automatically unhealthy).

### Exam Trap
Differentiate `inputRowsPerSecond` (arrival rate) vs `processedRowsPerSecond` (Spark's throughput) — sustained `input > processed` is the textbook definition of a stream **falling behind**, tested via scenario questions asking you to diagnose growing latency.

---

<a name="14"></a>
## 14. End-to-End Hands-on Pipeline: Auto Loader → Delta, with Watermark + Windowed Aggregation

**Scenario:** IoT sensor events land as JSON files in a landing directory. Build a streaming pipeline that: (1) ingests via Auto Loader with schema evolution, (2) writes raw records to a **bronze** Delta table, (3) computes a 5-minute tumbling window average temperature per `device_id` with a 10-minute watermark, writing to a **silver aggregated** Delta table.

```python
from pyspark.sql.functions import col, window, avg

# ---------- CONFIG ----------
raw_path        = "/mnt/raw/iot_events/"                      # or dbfs:/FileStore/... on Free Edition
schema_loc      = "/mnt/checkpoints/iot_schema/"
bronze_ckpt     = "/mnt/checkpoints/iot_bronze/"
silver_ckpt     = "/mnt/checkpoints/iot_silver_agg/"
bronze_table    = "main.iot.sensor_events_bronze"              # Unity Catalog 3-level name
silver_table    = "main.iot.sensor_temp_5min_agg"

# ---------- 1. AUTO LOADER SOURCE ----------
bronze_stream_df = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_loc)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(raw_path)
        .withColumn("ingest_timestamp", col("_metadata.file_modification_time"))
)

# ---------- 2. WRITE RAW TO BRONZE (append, exactly-once via Delta) ----------
bronze_query = (
    bronze_stream_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", bronze_ckpt)
        .trigger(availableNow=True)          # scheduled-job-friendly, cost-efficient
        .toTable(bronze_table)
)
bronze_query.awaitTermination()

# ---------- 3. READ BRONZE AS STREAM FOR AGGREGATION ----------
bronze_for_agg = spark.readStream.table(bronze_table)

windowed_avg = (
    bronze_for_agg
        .withWatermark("event_time", "10 minutes")      # tolerate 10 min lateness
        .groupBy(
            window(col("event_time"), "5 minutes"),      # tumbling 5-min window
            col("device_id")
        )
        .agg(avg("temperature").alias("avg_temperature"))
        .select(
            col("device_id"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("avg_temperature")
        )
)

# ---------- 4. WRITE AGGREGATES TO SILVER (append -> only finalized windows) ----------
silver_query = (
    windowed_avg.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", silver_ckpt)
        .trigger(availableNow=True)
        .toTable(silver_table)
)
silver_query.awaitTermination()

print("Bronze rows:", spark.table(bronze_table).count())
print("Silver aggregated windows:", spark.table(silver_table).count())
```

### Running this on **Databricks Free Edition**
- Works as-is. Use a **Unity Catalog volume path** (e.g., `/Volumes/main/iot/raw_landing/`) instead of `/mnt/...` if your Free Edition workspace uses UC Volumes rather than legacy DBFS mounts (`/mnt` DBFS mounts are increasingly deprecated in favor of UC Volumes — check your workspace).
- Drop sample JSON files manually into the landing volume/directory between runs to simulate streaming arrival, then re-run the notebook cell (with `availableNow=True` it will pick up new files and stop automatically — ideal for free-tier, non-always-on clusters).

### Running this **locally with PySpark + Jupyter**
```python
import pyspark
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("local-autoloader-sim")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")  # match your Spark/Delta version
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())
```
**Key local limitation:** `cloudFiles` (Auto Loader) is a **Databricks-proprietary source**, not available in open-source PySpark. Local equivalent: use the **plain file source** (`format("json")` with explicit schema) pointed at a local folder — it gives you the same *conceptual* "new files streaming in" behavior for learning watermarking/windowing/checkpointing, just without Auto Loader's schema-evolution/rescued-data/scale features. Everything from step 3 onward (watermark, window, checkpoint, Delta sink) works identically locally using `delta-spark`.

### Edge Cases Recap for This Pipeline
- Because `trigger(availableNow=True)` stops the query, you must **re-run the cell** (not just `awaitTermination` once) each time new files land — this is expected/by-design for scheduled-job style pipelines, not a bug.
- Reading the **bronze Delta table as a stream** (`spark.readStream.table(...)`) means the silver aggregation only sees **new bronze commits since its own checkpoint** — bronze and silver each maintain **independent** checkpoints and can be run/scheduled on different cadences (classic Medallion streaming pattern).
- If the raw JSON's `event_time` field is missing/null for some rows, those rows will still pass through Auto Loader (unless you explicitly filter), but will be **excluded from the watermark's max-time calculation and from correct window bucketing** — always validate/filter null event-time rows before windowing in production.

---

<a name="15"></a>
## 15. Checkpoint Recovery & Exactly-Once — Deep-Dive Walkthrough

**Scenario walkthrough (this is exactly how the exam frames "explain what happens" questions):**

1. Stream is running, `trigger(processingTime="1 minute")`, source = Auto Loader, sink = Delta.
2. Micro-batch #47 starts: Auto Loader determines 200 new files are available, reads them, Spark computes the transformation, and **begins** writing results to the Delta sink.
3. **Cluster crashes mid-write** of batch #47 (only half the output partitions got written to the Delta table before the failure).
4. Job scheduler / Databricks restarts the cluster and re-launches the streaming query, pointing at the **same checkpoint location**.
5. On restart, Spark reads the checkpoint's **offset log** — it sees that batch #47's *input* (which 200 files) was recorded as "planned" but the **commit log** shows batch #47 was **never marked as fully committed**.
6. Spark **re-executes batch #47 from scratch** — same 200 input files (source is replayable — Auto Loader's file-tracking state confirms these files were not yet marked "processed" since the batch never committed), re-runs the full transformation, and **re-writes** to the Delta sink.
7. **Why this doesn't create duplicates:** Delta Lake's transaction log records, per commit, the **`txnAppId` + `txnVersion`** (the streaming query's checkpoint-derived batch identifier) alongside the data. When Spark retries batch #47 and attempts to commit again, Delta checks: "have I already committed a transaction with this exact `(appId, batchId)` pair?" Since the *first, partial* attempt never reached a successful commit (it crashed mid-write, so **no Delta commit ever completed** for that half-written attempt — Delta's atomic commit means a partially-written batch is **never visible/committed at all**, it's simply discarded), the retry's commit is accepted as **the one and only successful commit for batch #47** → **no duplicates, no data loss.**
8. If instead the crash happened **after** the Delta commit succeeded but **before** Spark updated its own checkpoint's commit log (a narrower race window), on restart Spark would see the input as "not yet committed" per its own log and **retry** — but this time, Delta's idempotency check (`txnAppId`/`txnVersion` already present in the transaction log) causes Delta to **recognize and skip** the duplicate write, again yielding exactly-once.

### Why this matters (exam framing)
This "belt and suspenders" mechanism — **Spark's own checkpoint commit log** PLUS **Delta's independent idempotent transaction tracking** — is precisely why **Auto Loader/Kafka → Delta** is the textbook exactly-once combination repeatedly tested on the Professional exam, versus other sinks that lack this second layer of protection.

### Edge Cases in Recovery
- If the checkpoint directory itself is **lost/corrupted** (e.g., accidentally deleted), there is **no way to resume precisely** — the stream must be restarted from a chosen starting point (`startingOffsets`/re-scan directory), and **duplicates become likely** unless the sink has its own independent dedup (e.g., a `MERGE`-based upsert keyed by business key, not just relying on Structured Streaming's own exactly-once machinery).
- Manually editing files inside the checkpoint directory is **unsupported and dangerous** — always treat it as an opaque, Spark-managed directory.
- State store recovery (for aggregations) works similarly: RocksDB state snapshots + changelogs are stored in the checkpoint, and are replayed/restored on restart so aggregation state (e.g., partial window sums) is not lost.

---

<a name="16"></a>
## 16. Free Edition vs Local Jupyter — Feature Availability Matrix

| Feature | Databricks Free Edition | Local PySpark + Jupyter |
|---|---|---|
| File source streaming | ✅ Works | ✅ Works |
| Delta sink/source | ✅ Native | ✅ Works via `delta-spark` pip package + config |
| Auto Loader (`cloudFiles`) | ✅ Works (directory-listing mode); file-notification mode may be restricted by cloud permissions | ❌ Not available (Databricks-proprietary) — simulate with plain file source |
| Kafka source/sink | ⚠️ Usually no external network egress to arbitrary brokers | ✅ Works if you run Kafka locally (e.g., Docker) |
| `rate` source (synthetic data) | ✅ Works | ✅ Works — best tool for practicing windowing/watermarking without any external dependency |
| Unity Catalog 3-level naming | ✅ Available | ❌ N/A (no UC locally) — use plain Hive-style/local paths or `spark.sql.catalog` config |
| `mapGroupsWithState`/`flatMapGroupsWithState` | ✅ Works | ✅ Works |
| Structured Streaming notebook dashboard (live charts) | ✅ Databricks-only UI feature | ❌ Not available — use `query.lastProgress` printed manually or `format("console")` |
| Multi-node cluster scaling / true distributed fault tolerance | ✅ (on paid multi-node clusters; Free Edition is typically single-node/serverless-limited) | ❌ Local = single machine only, no real distributed fault-tolerance demo, but checkpoint-resume logic still demonstrable by manually restarting the Spark session |
| Jobs scheduler (for `availableNow` scheduled pattern) | ✅ Available | ❌ Use `cron`/Airflow/manual re-run locally to simulate |

**Practical advice:** Learn **conceptual behavior** (watermarking, windowing, checkpointing, exactly-once, joins) equally well locally using the `rate` source or local file source + Delta — these concepts are 100% identical locally and on Databricks. Reserve actual Databricks Free Edition time specifically for practicing **Auto Loader syntax/options** and the **notebook streaming dashboard**, since those are the two genuinely Databricks-specific pieces not reproducible locally.

---

<a name="17"></a>
## 17. Master Edge-Case Cheat Sheet

| Situation | What Happens | Fix / Correct Understanding |
|---|---|---|
| `groupBy` + `outputMode("append")`, no watermark | `AnalysisException` at query start | Add `.withWatermark()` before the `groupBy` |
| `dropDuplicates` with no watermark | Unbounded state growth | Add watermark on the event-time column, include it in dedup keys |
| Continuous mode + aggregation/join | Not supported, runtime error | Use micro-batch (default) mode instead |
| Kafka checkpoint offsets expired (retention passed) | Query fails: "offsets out of range" | Set `failOnDataLoss=false` or reset checkpoint (accept data loss/reprocessing trade-off) |
| Auto Loader sees a new column, default schema evolution mode | Stream fails once intentionally, then resumes cleanly with new column | Expected behavior — not a bug; re-run the stream |
| `inferColumnTypes` not set on Auto Loader | All columns default to STRING | Explicitly set `cloudFiles.inferColumnTypes=true` |
| Reusing checkpoint across two different queries | Corrupted state/offsets for both | Always use a unique checkpoint path per query |
| Changing stateful query logic on existing checkpoint | Restart failure (incompatible state schema) | Use a new checkpoint location |
| `foreachBatch` function has side effects, task retried | Function runs again for same batch_id | Ensure idempotency (e.g., MERGE, upsert-by-key) |
| Stream-static right/full outer join with stream as outer side | Not supported, `AnalysisException` | Restructure join direction, or use `foreachBatch` with custom logic |
| Stream-stream outer join missing time-range predicate | `AnalysisException` | Add explicit time-range condition in join expression |
| Processing time consistently > trigger interval | Growing backlog/lag, next batch starts immediately after prior finishes | Scale cluster, optimize transformation, or increase trigger interval realistically |
| `trigger(availableNow=True)` and new data arrives mid-run | Not included in current run | Re-trigger the job on next scheduled run to pick it up |
| Watermark computed across skewed/lagging partitions | Legitimately-on-time data from a lagging partition gets dropped as "too late" | Understand as an inherent trade-off of global watermark computation; tune threshold generously if partition lag is expected |
| Deleting/losing the checkpoint directory | No precise resume possible; risk of duplicates/reprocessing | Never delete checkpoints in production; treat as critical state |

---

<a name="18"></a>
## 18. Exam Traps Summary (Quick Revision)

- **Micro-batch is the default and production-recommended mode**; continuous mode is experimental, limited operator support, at-least-once only.
- **`availableNow=True`** is the modern, recommended replacement for the deprecated `once=True` trigger — process all backlog in efficient chunks, then stop (perfect for scheduled Jobs + Auto Loader).
- **Auto Loader's default schema evolution behavior intentionally fails the stream once** when a new column appears — by design, not a defect.
- **Watermark must precede** `groupBy(window(...))` in the code, and is required for `append` mode aggregations and for bounding state in dedup/stream-stream joins.
- **Exactly-once = replayable source + checkpoint + idempotent/transactional sink** — Delta sink provides the transactional piece natively; custom sinks (`foreach`/`foreachBatch` to JDBC, etc.) need developer-built idempotency.
- **Never share checkpoints across queries; never delete a checkpoint casually.**
- **`inputRowsPerSecond > processedRowsPerSecond` sustained** = stream falling behind.
- **`foreachBatch`** is the standard workaround for MERGE/upsert and multi-sink fan-out, since native streaming output modes don't support arbitrary upserts.
- Stream-stream **outer** joins require BOTH a watermark on both sides AND an explicit time-range join predicate; inner joins are more lenient but still need watermarks to bound state in practice.
