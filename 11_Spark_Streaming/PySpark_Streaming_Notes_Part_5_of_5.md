# PySpark Structured Streaming — Revision Notes

## Part 5 of 5 — Event Time, Windows (Tumbling / Sliding / Session), Watermarking, Extras and Final Cheat-Sheet

> **Where we are:** This is the last stretch. Windows are the "game-changing, slightly complex" part of streaming, and watermarking is what ties together state, late data and output modes. Take it slowly; re-read the diagrams.

---

## 1. Event time vs processing time

Imagine an IoT device generating data, and a store (Kafka / Event Hubs / data lake — here a data lake) holding it until we process it.

| | Definition |
|---|---|
| **Event time** | The timestamp **when the data was generated at the source** (carried inside the record) |
| **Processing time** | The moment the data is **ready to be processed** in our system (when it reached the store/engine) |

In an ideal world (no delays, no failures) they're almost the same. In reality, network latency, failures or outages mean some records reach us **late**. Suppose one record was generated at 11:07 but only arrived at 11:22:

- Its **processing time** is 11:22.
- Its **event time** is 11:07 — the *source of truth*.

> **Tip (rule): always aggregate on event time.** Processing time depends on delays and network latency, so it can be accurate or not. The originating time is what the business cares about.

---

## 2. Window operations

### 2.1 Normal aggregation vs windowed aggregation

- Normal aggregation: "how many times did *purple* appear in this whole dataset/batch?"
- Window aggregation: "how many times did *purple* appear **between 1:00 and 1:05**, between 1:05 and 1:10, …?" You aggregate by **key column + time window**.

There are three window types: **tumbling, sliding, session**.

---

## 3. Tumbling window

**Fixed-size, non-overlapping windows.** Each event belongs to exactly one window.

Example windows (size = 10 minutes): 11:00–11:10, 11:10–11:20, 11:20–11:30 …

### 3.1 Walk-through (window = 10 min, trigger = every 5 min)

Our query aggregates "count per colour". The trigger fires at 11:00, 11:05, 11:10, 11:15, 11:20 …

| Time | Event | What the destination looks like after the trigger |
|---|---|---|
| 11:00 trigger | no data | nothing |
| data at 11:04 | red, green | at 11:05 trigger → (window 11:00–11:10) red 1, green 1 |
| data at 11:07 | green | at 11:10 trigger → red 1, **green 2** (same window) |
| data at 11:12 | blue, green | at 11:15 trigger → window 11:00–11:10: red 1, green 2 · window 11:10–11:20: blue 1, **green 1** |

The 11:12 green is **not** added to the earlier green because it falls in a **different window**. Re-read this until it clicks: *window size = 10 minutes (what a bucket covers), trigger = 5 minutes (how often we compute).* They are independent.

### 3.2 Code

Notebook "Windows": create a table with `color STRING, event_date TIMESTAMP`, insert rows with explicit timestamps (red at `2025-01-01T11:07:00`, green around `11:01`), then:

```sql
%sql
CREATE TABLE workspace.stream.windowtbl (color STRING, event_date TIMESTAMP);
INSERT INTO workspace.stream.windowtbl VALUES ('red','2025-01-01T11:07:00.000+00:00');
```

```python
from pyspark.sql.functions import *

df = spark.readStream.table("workspace.stream.windowtbl")

df = df.groupBy("color", window("event_date", "10 minutes")) \
       .agg(count(lit(1)).alias("color_count"))

(df.writeStream.format("delta")
    .outputMode("complete")             # stateful aggregation
    .trigger(once=True)
    .option("path", "/Volumes/workspace/stream/streaming/windows/Data")
    .option("checkpointLocation", "/Volumes/workspace/stream/streaming/windows/checkpoint")
    .start())
```

```sql
SELECT * FROM delta.`/Volumes/workspace/stream/streaming/windows/Data`
```

Result has `color`, `window` and `color_count`. We never created the `window` column — **`window()` generates it automatically** as a struct containing a **start** and an **end** (e.g., start 11:00, end 11:10).

**Demo sequence**
1. Source has green 11:01 + red 11:07 → rows per colour with window 11:00–11:10.
2. Add **green at 11:07** and re-run → green's count becomes **2** (same window).
3. Add **green at 11:12** and re-run → **a new row**: green 1 in window 11:10–11:20 (not merged).

> **Hack to remember:** treat the `window` column as a **regular column** and imagine a plain `groupBy(color, window)`. If the window value differs, the rows are aggregated separately.

> **Comparison:** ADF's *tumbling window trigger* uses the same idea (fixed, non-overlapping intervals), but there it schedules pipeline runs; here the window is a grouping key inside a query. In SQL batch you'd do `GROUP BY color, date_trunc('minute', ts)`-style bucketing.

---

## 4. Sliding window

**Fixed size but overlapping.** You define a window size **and a slide interval**.

```python
df.groupBy("color", window("event_date", "10 minutes", "5 minutes"))
#                          ^ window size    ^ slide
```

Example windows (10-min size, 5-min slide): 11:00–11:10, 11:05–11:15, 11:10–11:20 …

- An event at 11:07 belongs to **11:00–11:10 *and* 11:05–11:15** — it is counted in **both** windows.
- So when you sum the per-window counts you get **more than the raw record count** (e.g., 3 real greens can show up as 4 across windows). This is expected and intended: you use sliding windows when the same record should participate in multiple overlapping time ranges (e.g., moving averages, "last 10 minutes updated every 5").

> **Precision:** with window size *W* and slide *S*, each event lands in about *W / S* windows.

---

## 5. Session window

**Non-fixed size.** Window length depends on the **arrival of data** and a **gap of inactivity**.

Example (gap = 10 minutes):

- Session starts at 11:00 and would stay active until 11:10.
- Event arrives at 11:02 → session is **extended/reset**; now active until 11:12.
- Event at 11:08 → session extended again, until 11:18.
- Nothing arrives until 11:28 → the session **ends**; a new session starts at the next event.

So a session keeps growing as long as events keep arriving within the gap. Use it for **user activity / web sessions / device bursts**.

> **Extra (syntax):** `from pyspark.sql.functions import session_window` then
> `df.groupBy("user", session_window("event_time", "10 minutes"))`. (Available in Spark 3.2+.)

### Three windows at a glance

| | Tumbling | Sliding | Session |
|---|---|---|---|
| Size | Fixed | Fixed | **Dynamic** |
| Overlap | No | **Yes** | No (gap-based) |
| Event belongs to | 1 window | Several windows | 1 session |
| Parameters | size | size + slide | gap duration |
| Typical use | Per-5-minute counts | Moving averages | User sessions |

---

## 6. Late data and watermarking

### 6.1 The late-arriving record

We processed data up to 11:22/11:23. Suddenly a record arrives whose **event time is 11:07** (it belonged to the earlier window but came late). What happens?

**Demo:** insert `red` with event time `11:07` *after* the earlier windows were already computed, and re-run the query.

**Result:** red is **correctly aggregated into the right (old) window** — red = 2 in window 11:00–11:10. Why? Because the **executors still hold the state** (colour + window → count) in memory (stateful transformation). So Spark updates the right window.

### 6.2 The problem: infinite state

But think about real life. You run every 10 minutes, and data may arrive **a month late**. If Spark kept state for **every window forever**, state would explode and exhaust executor memory. (This is exactly the "state must be cleaned" question from Part 1.)

### 6.3 Watermark = "how long to keep state"

> A **watermark** tells Spark: *"keep the state for windows only up to X time; data older than that is ignored."*

Example: watermark = **60 minutes**.

- We're now processing around 14:30. A red record arrives with event time 11:07 (more than 60 minutes behind). **It is not counted** — the state for that window has already been released, so there is nothing to aggregate it into. No row appears for it.
- Another example: watermark 1 hour, current processing ~11:20, record event time 8:30 → **dropped** (almost 3 hours old).

Result: bounded memory + a defined late-data tolerance. **You choose the tolerance** (60 minutes, 24 hours, 24 days…) but you must choose one.

### 6.4 Watermark and output modes (as explained)

- **Complete mode is not compatible with watermarking.** Complete mode always outputs the *entire* result table, so it must keep **all** state forever — there is nothing to expire.
- Watermarking fits modes where only changed data is emitted (**update**), because Spark can safely discard old state.

> **⚠️ Precision note (important for interviews):** the video states watermarking works with update mode. More completely: **watermarks work with update *and* append** modes; only complete is incompatible.
> - In **update**, windows are emitted as they change; state for windows older than the watermark is dropped.
> - In **append**, a window is emitted **once**, only after the watermark passes the window's end — that's how aggregations are allowed in append mode (Part 1 precision note).

### 6.5 The syntax (not shown live, but you need it)

```python
from pyspark.sql.functions import *

df = (spark.readStream.table("workspace.stream.windowtbl")
        .withWatermark("event_date", "60 minutes")                       # BEFORE the aggregation
        .groupBy("color", window("event_date", "10 minutes"))
        .agg(count(lit(1)).alias("color_count")))

(df.writeStream.format("delta")
    .outputMode("append")      # or "update" — not "complete"
    .trigger(availableNow=True)
    .option("checkpointLocation", ".../checkpoint")
    .option("path", ".../Data")
    .start())
```

Rules and gotchas:
1. The watermark column must be the **event-time column** (a timestamp) and the **same column** used in the window.
2. Call `withWatermark` **before** the aggregation.
3. The watermark is computed as **(latest event time seen so far) − (delay)**, **not** wall-clock time. So "60 minutes" means "up to 60 minutes behind the newest event in the data", not "60 minutes ago by the clock". The lecture's "currently processing 14:30" is a simplified picture of this.
4. Records older than the watermark are **dropped silently**, so choose the delay based on how late your real data can be.

### 6.6 Watermarking and state — the circle closes

| Concept (where we met it) | Connection |
|---|---|
| Stateful transformations (Part 1) | Need state in executors |
| State growth problem (Part 1) | State can't grow forever |
| Complete mode (Part 4) | Keeps all state → no watermark |
| Update mode (Part 4) | Only changed rows → works with watermark |
| Windows (this part) | State is keyed by (key, window) → watermark expires old windows |

---

## 7. ➕ Additional topics (not covered above, but important)

These weren't part of the course but you will meet them in projects and interviews.

1. **Real sources beyond files:** **Kafka** / Azure Event Hubs (Kafka API) are the usual streaming sources; offsets in the checkpoint track the read position. File sources detect new files by path (Part 3).
2. **Auto Loader (`cloudFiles`)** on Databricks — the scalable, production alternative to the plain file source, with schema inference/evolution and file notification mode. You already know Databricks, so treat it as the "plain JSON file stream, but better" option.
3. **Rate limiting:** `maxFilesPerTrigger`, `maxBytesPerTrigger` (and `maxOffsetsPerTrigger` for Kafka) to control micro-batch sizes.
4. **Query management:**
   ```python
   q = df.writeStream....start()
   q.status          # current state
   q.lastProgress    # metrics (input rows/sec, batch duration)
   q.awaitTermination()
   q.stop()
   spark.streams.active
   ```
5. **Deduplication:** `dropDuplicates(["order_id"])` — in streaming it keeps state forever unless combined with `withWatermark`; use `dropDuplicatesWithinWatermark` where available.
6. **Joins:** stream–static join (stateless on the streaming side; reference table like a dimension) and stream–stream join (stateful, needs watermarks + time-range conditions to bound state).
7. **State store backends:** default in-memory store vs **RocksDB** state store (recommended for large state on Databricks).
8. **Checkpoint and code changes:** you can't freely change the query (e.g., aggregations, number of shuffle partitions, source) and keep the same checkpoint; incompatible changes require a **new checkpoint** and a re-load.
9. **Monitoring:** the streaming dashboard (input vs processing rate, batch duration — Part 3), the Spark UI *Structured Streaming* tab, and `StreamingQueryListener` for custom metrics.
10. **Exactly-once recipe:** replayable source + checkpointing + idempotent sink (Delta, or `foreachBatch` with `MERGE`/`batch_id` dedupe).
11. **Production pattern:** run `availableNow` on a Databricks Job schedule (cheap, streaming semantics) vs a continuously running stream on a job cluster (low latency).
12. **Medallion pairing:** bronze = append ingestion (Auto Loader/file stream); silver = clean/flatten (exactly the JSON flattening we did); gold = aggregations (complete/update or `foreachBatch` merge).

---

## 8. Final master cheat-sheet (all 5 parts)

### 8.1 One-minute story

> A stream is an **unbounded table**. Spark processes it in **micro-batches** decided by a **trigger**. **Stateless** transformations just look at the new rows; **stateful** ones keep **state** (in executors, persisted in the **checkpoint**). The **output mode** decides what each batch writes (**append / complete / update**). **Checkpoints** give restart safety and **idempotency**. **Windows** group by event time; **watermarks** decide how long state/late data is kept. **`foreachBatch`** is the escape hatch for anything else (multi-sink, merge).

### 8.2 Syntax skeleton

```python
df = (spark.readStream.format("json")
        .option("multiLine", True)
        .schema(my_schema)
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", "<archive dir>")
        .load("<source dir>"))

df = (df.withWatermark("event_time", "1 hour")
        .groupBy("key", window("event_time", "10 minutes"))
        .agg(count("*").alias("cnt")))

(df.writeStream.format("delta")           # or .foreachBatch(func)
    .outputMode("append")                 # append | update | complete
    .trigger(availableNow=True)           # once | availableNow | processingTime | continuous
    .option("checkpointLocation", "<checkpoint dir>")
    .option("path", "<sink dir>")
    .start())
```

### 8.3 Key tables

| Topic | Remember |
|---|---|
| Batch vs stream | Bounded vs unbounded; same DataFrame code |
| Stateless vs stateful | Narrow vs wide + state across batches |
| Output modes | Append: new rows · Complete: whole result · Update: changed rows |
| Checkpoint folders | `metadata`, `sources`, `offsets`, `commits` |
| Triggers | default, `processingTime`, `once`, `availableNow`, `continuous` |
| Archiving | `cleanSource=archive`; files move when a new file is processed |
| Windows | Tumbling (fixed, no overlap) · Sliding (fixed, overlap) · Session (dynamic gap) |
| Time | Aggregate on **event time**, not processing time |
| Watermark | Bounds state and late data; not with complete mode |
| `foreachBatch` | Batch code per micro-batch; multi-sink and `MERGE` |

### 8.4 Coverage checklist (course topics → where to find them)

| Topic from the course intro | Part |
|---|---|
| Evolution of Structured Streaming | 1 |
| Handling JSON data | 2 (batch), 3 (streaming) |
| Stateless vs stateful transformations | 1 |
| Caching (state) with streaming data | 1, 5 |
| Master output modes | 1 (append), 4 (complete/update) |
| Archiving source files | 3 |
| Types of triggers | 3 |
| Tumbling, sliding, session windows | 5 |
| Watermarking for late-arriving data | 5 |
| Custom functions using `foreachBatch` | 4 |

---

## 9. Interview / client questions

**Q1. Explain tumbling, sliding and session windows.**
Tumbling: fixed-size non-overlapping buckets, each event in one window. Sliding: fixed-size but overlapping (size + slide), so an event can fall in several windows. Session: dynamic-size windows defined by an inactivity gap; each new event extends the session.

**Q2. Why use event time instead of processing time, and how do you handle late data?**
Event time is when the data actually occurred and is not distorted by network or system delays, so aggregations are correct. Late data is handled by keeping window state in executors and bounding it with a watermark; records older than the watermark are dropped.

**Q3. What does a watermark do, and why isn't it compatible with complete mode?**
A watermark (max event time seen − allowed delay) tells Spark when old window state can be discarded and late records ignored, bounding memory. Complete mode must output the whole result table every time, so it needs all state forever; watermarks work with update and append.

**Q4. A stream's state is growing and the job is slowing down. What do you check?**
Whether the aggregation/dedup/join has a watermark; the watermark delay; the window size; whether complete mode is being used; and consider the RocksDB state store.

---

### 🎉 That completes all 5 parts

You now have: concepts (unbounded table, state, output modes), hands-on (Databricks, JSON, streaming query), reliability (checkpoint, idempotency, triggers, archiving), power tools (`foreachBatch`), and time-based processing (windows, watermarks).

Revise by re-drawing from memory: the ball-counting example (Part 1), the checkpoint folders (Part 3), complete vs update (Part 4), and the tumbling-window timeline plus watermark (Part 5).
