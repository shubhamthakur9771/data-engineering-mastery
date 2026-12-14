# PySpark Structured Streaming — Revision Notes

## Part 4 of 5 — Output Modes in Action (Complete vs Update) and `foreachBatch`

> **Where we are:** In Part 1 we learned *append* (only new rows, no state). Now that we know **state**, **checkpoints** and **triggers**, we can properly understand the other two output modes, run them on a real table, and then learn the most flexible tool in streaming: **`foreachBatch`**.

---

## 1. Why we need more than append

Append mode only handles new rows and **does not allow stateful transformations** (in the simple mental model). But in the real world you will almost always perform **aggregations** (`groupBy`, counts, sums) — and those are stateful. There is **no difference in code** between modes (you only change the mode name), so the real task is to understand **what happens behind the scenes**.

---

## 2. Complete mode

**Suitable for stateful transformations.** Rule of thumb: *every time, the whole result table is written out.*

### 2.1 Walkthrough (colour counts)

Set up: a source, a destination, and four executors (we hold the running count of each colour as state in the executor that owns that colour).

**Batch 1:** pink, blue, green, green, yellow → aggregation `count` by colour.

| colour | count |
|---|---|
| pink | 1 |
| blue | 1 |
| green | 2 |
| yellow | 1 |

Output sent to destination = this whole table.

**Batch 2:** blue, green, yellow. Each colour goes to the executor that already holds its state:

- Executor with blue: 1 → **2**
- Executor with green: 2 → **3**
- Executor with yellow: 1 → **2**
- Executor with pink: **no new data, idle**

**Complete mode output for batch 2:**

| colour | count |
|---|---|
| pink | 1 *(unchanged but still sent)* |
| blue | 2 |
| green | 3 |
| yellow | 2 |

> **Key point:** even though pink's state did not change and its executor did nothing, **pink is still part of the output**. Complete mode behaves like an **overwrite of the destination** each time: it outputs the *entire* result table, and since unchanged values are in the executors' cached state, Spark simply reuses them.

---

## 3. Update mode

Same example, different output:

**Batch 1** output = everything (nothing was there before): pink 1, blue 1, green 2, yellow 1.

**Batch 2** (blue, green, yellow arrive): only the rows whose **state changed** are emitted:

| colour | count |
|---|---|
| blue | 2 |
| green | 3 |
| yellow | 2 |

**Pink is not in the output** because its executor's state was not updated.

> **Update mode = only output rows whose state changed in this micro-batch.** The final *destination table* looks the same as with complete mode (pink stays 1 there), but the **output of the batch** is smaller. The destination rows are **updated** only for those keys.

### 3.1 Complete vs Update

| | Complete | Update |
|---|---|---|
| What is emitted each batch | **Entire result table** | **Only rows changed** in this batch |
| Effect on destination | Acts like overwrite | Acts like upsert of changed keys |
| Requires state kept forever? | Yes (all keys, always) | No — can be combined with watermarks to expire state |
| Needs aggregation? | **Yes** (needs a streaming aggregation) | Works with aggregations (and also non-aggregating queries, where it behaves like append) |
| Cost | Grows with result size | Efficient, proportional to changes |
| Works with watermark? | No (see Part 5) | Yes |

> **Scenario to remember:** table has `orange = 2`; a new orange arrives. Update output is just `orange = 3` (one row), not the whole table.

---

## 4. Live demo on a Delta table

To see the modes clearly, use a **Delta table as the source** (easier than pushing files again and again). A new notebook ("Output Modes") is used.

### 4.1 Create the tables

```python
from delta.tables import DeltaTable

DeltaTable.createIfNotExists(spark) \
  .tableName("workspace.stream.sourcetable") \
  .addColumn("color", "STRING") \
  .execute()

DeltaTable.createIfNotExists(spark) \
  .tableName("workspace.stream.sinktable") \
  .addColumn("color", "STRING") \
  .execute()
```

Notes:
- There are many ways to create a Delta table: SQL `CREATE TABLE ... USING DELTA` (easiest), the older `DeltaTable.create(...)`, and this **newer Python API `createIfNotExists`**. Use new APIs, it's good for growth.
- No `.location(...)` → **managed table**. Adding a location would make it external.
- Insert data with plain SQL:

```sql
%sql
INSERT INTO workspace.stream.sourcetable VALUES ('red'),('green'),('blue'),('yellow'),('orange'),('orange');
```

(6 rows.)

### 4.2 Streaming read of a table

```python
df = spark.readStream.table("workspace.stream.sourcetable")
```

(The tip: reading a table as a stream is as simple as `readStream.table`.)

### 4.3 Aggregate and write in complete mode

```python
from pyspark.sql.functions import *

df = df.groupBy("color").agg(count("*").alias("count"))

(df.writeStream.format("delta")
    .outputMode("complete")
    .trigger(once=True)
    .option("checkpointLocation", "/Volumes/workspace/stream/streaming/output/check")
    .option("path", "/Volumes/workspace/stream/streaming/output/Data")
    .start())
```

Read the result:

```sql
SELECT * FROM delta.`/Volumes/workspace/stream/streaming/output/Data`
```

First run: `red 1, green 1, blue 1, yellow 1, orange 2`.

### 4.4 Errors hit during the demo (learn from them)

| Error | Reason | Fix |
|---|---|---|
| *processing time / trigger type not supported for this cluster type* | Serverless only supports finite triggers | Add `.trigger(once=True)` (or `availableNow=True`) — forgetting the trigger is the classic mistake with serverless |
| *Complete output mode not supported when there are no streaming aggregations* | We used complete mode without any aggregation | Add a `groupBy(...).agg(...)` (needs `from pyspark.sql.functions import *` for `count`) |
| Missing columns / stale state after re-defining `df` | Cells run out of order | Re-run cells top to bottom |

### 4.5 Adding more data and re-running

Insert **blue, red, green** into the source, re-run the same write cell (the checkpoint ensures only new rows are read):

- Result in the sink: blue 2, red 2, green 2, yellow 1, orange 2. The counts were **updated automatically** because the state (previous counts) was remembered.
- In complete mode **all rows are emitted every time**, including `yellow` which didn't change.

Now insert a brand new colour, **maroon**, and re-run:

- Sink table: all earlier rows + `maroon = 1`.
- **Complete mode output** for this batch = *all* rows plus maroon.

**What would update mode have output?**
- For the "blue, red, green" batch: only blue, red, green (their counts changed).
- For the maroon batch: **only `maroon = 1`**.

### 4.6 Update mode and Delta

When we try `outputMode("update")` with the **Delta sink**, it is **not supported**. So we can't *run* update mode on this Delta sink in the demo (the notebook still contains the `update` line as the reference version), but it is essential to know **what it would do**.

> **How do you get update/upsert behaviour with Delta then?** → **`foreachBatch`** with a `MERGE` (next section).

> **Precision note (extra):** the Delta sink supports **append** and **complete**; update-style behaviour is done with `foreachBatch` + `MERGE INTO`. Other sinks (e.g., console, memory, Kafka) can use update mode.

### 4.7 Output modes decision table

| Need | Mode |
|---|---|
| Insert-only, logs, bronze/raw layer, stateless transformations | **Append** |
| Aggregations where you want the *full* up-to-date result every time (small result tables, dashboards) | **Complete** |
| Aggregations where only changed keys should flow downstream | **Update** (or `foreachBatch` + merge for Delta) |

---

## 5. `foreachBatch`

### 5.1 The problem it solves

Sometimes you need logic that **cannot be expressed with the streaming writer** but is easy with **batch code**. Example: you want to write the same stream to **two (or ten) destinations**.

Option 1: define a separate `writeStream` for each destination → separate streaming queries, more resources, harder to read and maintain (and readability/maintainability is a developer's top priority).

Option 2: **`foreachBatch`** — wrap your logic in a Python function and let Spark call it **for each micro-batch**.

### 5.2 Concept

```
source ──► micro-batch 1 ──► myfunc(df, batch_id)
       ──► micro-batch 2 ──► myfunc(df, batch_id)
       ──► micro-batch 3 ──► myfunc(df, batch_id)
```

Inside the function you receive the **micro-batch as a normal (batch) DataFrame** plus the **`batch_id`** (passed automatically by Spark). You can then use any batch API on it: `df.write`, `MERGE`, JDBC writes, whatever.

### 5.3 Code (from the demo)

```python
from pyspark.sql.functions import *

df = spark.readStream.table("workspace.stream.sourcetable")

def myfunc(df, batch_id):
    df = df.groupBy("color").agg(count("*").alias("count"))

    # destination 1
    df.write.format("delta") \
        .mode("append") \
        .option("path", "/Volumes/workspace/stream/streaming/foreachsink/dest1") \
        .save()

    # destination 2
    df.write.format("delta") \
        .mode("append") \
        .option("path", "/Volumes/workspace/stream/streaming/foreachsink/dest2") \
        .save()

(df.writeStream.foreachBatch(myfunc)
    .outputMode("append")
    .trigger(once=True)
    .option("checkpointLocation", "/Volumes/workspace/stream/streaming/foreachsink/checkpoint")
    .start())
```

Check:

```sql
SELECT * FROM delta.`/Volumes/workspace/stream/streaming/foreachsink/dest2`
```

Both destinations hold the aggregated data from a **single streaming query**.

### 5.4 Points to remember

- Create the folders first (`foreachsink/dest1`, `dest2`, `checkpoint`) with `dbutils.fs.mkdirs`.
- Inside the function you use **`df.write`** (batch API), **not** `writeStream`. This avoids creating multiple write streams and saves resources.
- On `writeStream` you **don't define `.format(...)`** — the function takes care of formats.
- **The checkpoint is still required** — the stream itself still needs to track progress.
- **Output mode** on the outer stream doesn't matter much (use default `append`) — the real writing logic is inside the function. Same for the `path` option: if you pass one it is effectively ignored for the data written by the function.
- Remember the trigger (`once=True`) on serverless.
- The transformations (like `groupBy`) can also live inside the function.

### 5.5 Best use case: upsert / merge

By default there is **no merge/upsert output mode**. With `foreachBatch` you can write **`MERGE INTO`** (Delta `DeltaTable.merge`) code inside the function, applied to each micro-batch. This is the standard way to do upserts/CDC/SCD-style loads into Delta from a stream.

```python
def upsert(batch_df, batch_id):
    # example shape only — merge batch_df into a target Delta table
    batch_df.createOrReplaceTempView("updates")
    batch_df.sparkSession.sql("""
        MERGE INTO target t USING updates s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
```

> **Precision notes (extra, interview-level):**
> - Aggregations **inside** `foreachBatch` run **only on that micro-batch's rows**; there is **no state carried across batches** (unlike an aggregation defined on the stream before `writeStream`). Great for "per batch" logic, but not a replacement for stateful aggregation.
> - `foreachBatch` gives **at-least-once** guarantees; if a batch is retried your function may run twice for the same `batch_id`. Make writes idempotent (use `MERGE`, or use `batch_id` as a dedupe key / transaction id).

### 5.6 Comparison

| Task | Plain `writeStream` | `foreachBatch` |
|---|---|---|
| One sink, built-in format | ✔ simplest | Overkill |
| Multiple sinks from one stream | Needs one query per sink | ✔ one query, many writes |
| Upsert/merge into Delta | ✘ | ✔ |
| Sinks without a streaming writer (e.g., JDBC/SQL, APIs) | ✘ | ✔ use batch writers |
| Resource usage | One stream per sink | One stream |

> **Comparison with ADF/Databricks:** ADF's *Copy Activity with multiple sinks* or a *Data Flow with multiple sink transformations* is the analog of writing to 2+ destinations. In Databricks, `foreachBatch + MERGE` is the streaming equivalent of an upsert pipeline (and what Delta Live Tables' `APPLY CHANGES` does for you declaratively).

---

## 6. Quick revision box (Part 4)

- **Complete**: needs aggregation; emits the **whole result table** each batch (overwrite-like). All state kept → no watermark.
- **Update**: emits **only changed rows**; destination rows updated. Not supported by the Delta sink directly.
- **Append**: only new rows, stateless (or watermark-closed windows).
- Delta sink → append / complete; upsert → `foreachBatch` + `MERGE`.
- `foreachBatch(func)`: `func(df, batch_id)`, uses batch writers, one query → many sinks, still needs a checkpoint and trigger; no format needed on `writeStream`.
- Common errors: missing trigger on serverless; complete mode without aggregation.

## 7. Interview / client questions

**Q1. Difference between complete and update output modes?**
Complete writes the entire result table every micro-batch (overwrite-like) and requires keeping all state. Update writes only the rows whose values changed in that batch. Both are for stateful aggregations; update is cheaper and works with watermarks.

**Q2. You need to write one stream into two different tables and also do an upsert. How?**
Use `foreachBatch`. The function gets each micro-batch as a normal DataFrame, so you can write it to multiple targets with batch writers and run `MERGE INTO` for the upsert — all under one streaming query and one checkpoint.

**Q3. Why does Delta not allow update output mode, and what's the workaround?**
The Delta sink only supports append and complete; it has no built-in row-level update from the stream. The workaround is `foreachBatch` with a `MERGE` statement.

---

*Next: Part 5 — event time vs processing time, tumbling/sliding/session windows, watermarking, plus extra topics and a final cheat-sheet.*
