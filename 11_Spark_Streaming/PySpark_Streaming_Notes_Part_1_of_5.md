# PySpark Structured Streaming — Revision Notes

## Part 1 of 5 — Streaming Foundations, Unbounded Table, Stateless vs Stateful, Append Mode

> **Roadmap of all 5 parts**
> | Part | What it covers |
> |---|---|
> | **1 (this one)** | Why streaming, evolution (record-at-a-time → micro-batch → DStreams → Structured Streaming), unbounded-table idea, stateless vs stateful, output modes intro + append |
> | 2 | Databricks Free Edition setup, volumes, reading JSON in batch, flattening structs, arrays, `explode` vs `explode_outer` |
> | 3 | Converting to a streaming query, schema definition, `writeStream`, checkpoint (idempotency + internals), triggers, archiving source files |
> | 4 | Output modes in action (complete vs update), `foreachBatch` |
> | 5 | Event time vs processing time, tumbling / sliding / session windows, watermarking, extra topics, final cheat-sheet |

---

## 0. What we are going to master

This course is a complete guide to Spark Structured Streaming. Concepts, code, optimizations and interview angles are mixed together on purpose, because that is how you will meet them in real projects. The topics we will cover, in the order we will meet them:

- Evolution of Structured Streaming
- Handling (complex, nested) JSON data
- Stateless vs stateful transformations
- Caching / state with streaming data
- Output modes
- Archiving source files
- Types of triggers
- Tumbling, sliding and session windows
- Watermarking for late-arriving data
- Custom logic using `foreachBatch`

**Why it matters.** In a world where most people still think in batches, streaming used to be "good to have". Today it is **non-negotiable**. Data volumes keep growing, and every organization wants to process data as it arrives. Apache Spark is the engine of choice because the *same engine* handles batch and streaming. Streaming developers are in demand, competition is low, and the reason is simple: it is not mastered by many because it feels complex. It stops feeling complex once the concepts are clear.

**Prerequisites.** Not much. If you can write basic Spark code with the batch API (read, select, filter, groupBy, write) you are good to go. Streaming is almost an independent topic. If you have never touched streaming, we start from zero.

---

## 1. What is streaming?

**Definition:** Streaming is the **continuous processing of incoming data in real time or near real time.**

Think of any source that keeps sending you data continuously — that is streaming.

### Batch vs stream: bounded vs unbounded

| | Batch | Streaming |
|---|---|---|
| Source | A fixed dataset (a table) | A continuous flow |
| Nature of data | **Bounded** — has a start point and an end point | **Unbounded** — infinite, never "finished" |
| When you process | After all the data is there | While the data is flowing |

**Classic examples of unbounded data:** IoT sensors, thermostats, anything that keeps pushing readings to a destination. Your source table can never be "complete", so you cannot wait for the end to start processing.

### The water-pipe analogy

Water is flowing through a pipe. You do **not** say, "Once the water stops, I'll start doing my things." You keep filling your bucket, your tumbler, your bottle *as it flows*. That is streaming: act on the data while it flows.

### Why is streaming so in demand?

Today's sources add data so rapidly (near real time) that waiting for a nightly batch is too slow for many businesses. That is the whole reason for the popularity.

---

## 2. How did we get here? (Evolution of streaming)

### 2.1 Before Spark — record-at-a-time engines

Streaming existed before Apache Spark. One popular technology was **Apache Storm** (this was not that long ago — Spark itself is not very old). These engines worked like this:

- Data flows through a **graph of operators (nodes)**.
- **Each node processes one record at a time** and forwards the output to the next node.

```
Source:  1 2 3 4 5 6   ──►  [ Engine ]  ──►  Destination
          process record 1, send it; then record 2; then record 3 ...
```

**Problems with this approach**

| Problem | Why it hurt |
|---|---|
| **Fault tolerance** was hard | If a node failed, recovering the lost record was expensive and slow |
| **Stragglers** (slow nodes) | Handling slow nodes was not easy |
| **Debugging / maintenance** | Complex, with lots of manual work |

(Spark is famous for fault tolerance; before Spark it was genuinely hard.)

### 2.2 Spark's idea — micro-batching

Spark's thought: *"Why process one record at a time? Process data in batches — but make the batches tiny."*

- Spark **groups the incoming data into small time intervals** (1 second, 2 seconds, 3 seconds, even milliseconds — this depends on your **trigger frequency**).
- Each interval is treated as a **mini batch job**.

This is the origin of **micro-batches**. Everything in the course (triggers, checkpointing, state) is built on this concept, except the newer *continuous* trigger which we will meet in Part 3.

### 2.3 DStreams (the first Spark Streaming)

**DStreams** are the *previous* version of Spark Streaming — the first Spark streaming available in the industry. They are **not used now**, because Structured Streaming is better.

**What DStreams gave us**
- Used Spark's **batch engine under the hood** (the same engine you already know).
- Easy to implement and scale.
- Better fault tolerance because of Spark.

**Why that still wasn't enough**
- The API was **RDD-based**: low level and harder to work with. Today we work with **DataFrame APIs** in PySpark or Scala, not RDDs.
- **Not well integrated with SQL / DataFrame APIs.**
- **Not truly unified with batch code.** This was the biggest pain for developers: they had to use *one API for streaming and a different API for batch*, and had to rewrite and tune code whenever they moved from batch to streaming.

### 2.4 Spark Structured Streaming (what we use today)

The headline: **the same code for batch and for streaming.**

- If your notebook already processes data in batch, moving to a streaming architecture is "a piece of cake". All your **transformations stay exactly the same**.
- The little tweaks you need: define the **reader**, the **query (transformations)** and the **writer** for streaming.
- Same implementation, but **the concepts underneath are totally different**. If you do not understand the concepts, you cannot work with streaming (and you will be stuck in interviews). That is why we cover concepts first.

> **Why this matters even if you're not a "Spark person":** the batch skills you already have (DataFrame API, SQL) carry over directly.

### Evolution at a glance

| Generation | Unit of processing | Strength | Weakness |
|---|---|---|---|
| Record-at-a-time engines (e.g. Storm-style) | 1 record | Very low latency idea | Hard fault tolerance, stragglers, complex debugging |
| **DStreams** | Micro-batch | Spark engine, scalable, fault tolerant | RDD-based, no DataFrame/SQL integration, different API from batch |
| **Structured Streaming** | Micro-batch (or continuous) | DataFrame/SQL, **same code as batch** | Need to learn state, output modes, triggers, watermarks |

---

## 3. Structured Streaming philosophy — the unbounded table

### 3.1 The best one-line definition

> **Structured Streaming = imagine your streaming source as a structured, unbounded table that keeps growing.**

A stream is treated as a **table that is constantly growing**. New data = **new rows appended** to that table. The table never ends.

**Why this mental model is so powerful:** whether you are a data engineer, analyst, scientist, anyone — you already know how to think in tables and rows. Once the stream becomes "a table", you can use the code you already know. That is why batch code and streaming code are the same.

### 3.2 What Spark does with the growing table

1. It lets you **query the growing table as if it were a static table**.
2. It **keeps updating the results as new data arrives**.
3. **Internally it maintains state.** This is the backbone of Structured Streaming (we will master state shortly).
4. It **figures out what changed and updates only what is needed.** This goes hand in hand with **output modes**.

### 3.3 Walking through the picture

Say IoT data keeps arriving, and you capture it somewhere (blob storage, an OLTP DB, a NoSQL DB — anywhere). That store is your **source / input table**.

```
 INPUT TABLE (unbounded)            QUERY             RESULT / OUTPUT TABLE
 ────────────────────────                              ────────────────────
 t = 1 sec :  rows 1-3       ──►  apply query  ──►    rows 1-3 written
 t = 2 sec :  + rows 4-5     ──►  apply query  ──►    rows 4-5 appended
 t = 3 sec :  + rows 6-7     ──►  apply query  ──►    rows 6-7 appended
```

- First iteration: you apply the query (reading the data) and write the result to the destination — a data lake, JDBC/ODBC sink, an OLTP DB, anything.
- After a short time new records arrive; the query runs on the new records and they are **appended** to the destination.
- Repeat forever.

This behaviour is **Append mode** — we will see all the modes shortly.

### 3.4 Coding preview

Code is genuinely small: roughly **10 to 15 lines** for a basic streaming query. The real-world complexity comes from **JSON** (semi-structured, hierarchical, nested), which is why the demo uses complex JSON.

> **Mental model to remember:** *Reader → Transformations → Writer.* Reading and writing is the easy part. Transformations are where streaming gets interesting, because Spark has to decide what to remember between micro-batches.

---

## 4. Stateless vs Stateful transformations

Up to now we only talked about *reading and writing*. What about **transformations**? This is where the picture becomes a little more complex. You must understand these before looking at output modes — otherwise append / update / complete will not make sense.

### 4.1 Link to what you already know

| Batch world | Streaming world |
|---|---|
| Narrow transformations | **Stateless** transformations |
| Wide transformations (shuffle) | **Stateful** transformations |

If you know narrow vs wide, you can think of stateless ≈ narrow, stateful ≈ wide — **with one extra twist**: in streaming, data from *previous micro-batches* may matter.

### 4.2 Stateless transformations (the easy ones)

Setup: three executors. The latest micro-batch arrives and, as always in Spark, the data is split into logical partitions and chunks go to executor 1, 2, 3.

Apply a simple **`select`**:

- Does the chunk on executor 1 need anything from executor 2 or 3? **No.** Each executor can apply the `select` on its own chunk independently. **No data needs to be shared between executors.**
- The result is written to the destination.

Second micro-batch arrives:

- New data, partitioned again, goes to the executors again.
- Does any executor need to worry about what happened in the previous batch? **No.** The previous data is already written out, and a `select` doesn't need to refer back to it. They simply apply `select` and add rows to the destination.

> **Stateless = executors do not need to remember anything about previous batches.**
> Examples: `select`, `filter`, and other narrow-type operations. Nothing has to be stored, hence *stateless*.

### 4.3 Stateful transformations (aggregations across batches)

**The ball-counting example** (this one is worth redrawing from memory).

You have two executors and a first batch of 8 coloured balls. You apply **`groupBy` + count** to count balls of each colour.

**Batch 1 (8 balls):** blue ×2, pink ×1, green ×3, orange ×2

Because of Spark's rule, **the same key lands on the same executor** (same colour → same executor). Each executor aggregates its own colours.

**Result table after batch 1**

| colour | count |
|---|---|
| blue | 2 |
| green | 3 |
| pink | 1 |
| orange | 2 |

**Batch 2 arrives (5 balls):** blue ×1, pink ×2, orange ×1, green ×1

**What if we did NOT store state?** The executors would aggregate only the new batch:

| colour | count (wrong!) |
|---|---|
| orange | 1 |
| green | 1 |
| pink | 2 |
| blue | 1 |

Is this the result we want in the destination? **No.** We want to *use the old data every time we aggregate*. The executor should know: "You have a blue ball — good, but we already have two blue balls, so add this one and say **blue = 3**, not 1."

**The solution — state:**

- Each executor **saves the state of the aggregation** (it remembers "I processed blue ×2, green ×3, pink ×1, orange ×2") in the **executor's cached memory**.
- On the next batch, Spark **sends the same key to the same executor** (behind-the-scenes work by Spark). That executor adds the new count to the stored state.

**Correct result after batch 2**

| colour | calculation | final count |
|---|---|---|
| blue | 2 + 1 | **3** |
| green | 3 + 1 | **4** |
| pink | 1 + 2 | **3** |
| orange | 2 + 1 | **3** |

> **Stateful = executors persist the state of previous batches so that later batches can be combined correctly.** Typical stateful operation: aggregations (`groupBy`, counts, sums), windowed aggregations, etc.

### 4.4 The unanswered question: the state keeps growing

That cached memory cannot grow forever. We need a way to **free up state over time**. That mechanism is **watermarking** (Part 5). For now just imagine the executors have unlimited cache.

### 4.5 Comparison table

| | Stateless | Stateful |
|---|---|---|
| Needs previous batch data? | No | Yes |
| Similar to (batch) | Narrow transformations | Wide transformations (+ memory across batches) |
| Examples | `select`, `filter`, `withColumn` (simple), `explode` | `groupBy().agg(...)`, window aggregations |
| Data movement | None between executors | Same key routed to the same executor |
| Memory cost | None | State is stored and must be cleaned (watermark) |
| Works with **append** mode (basic) | Yes | See precision note below |

> **⚠️ Precision note (extra, useful for interviews):** the "cached memory in the executors" idea is the right mental model. Technically it is called the **state store**: it lives in executor memory *and* is persisted to the checkpoint location so it survives restarts. This is another reason the checkpoint folder is so important (Part 3).

> **Link to what you know:** In ADF Mapping Data Flows or Databricks batch jobs, a `groupBy` is computed once over a finished dataset and the intermediate result is discarded. In streaming, the "intermediate result" has to *live on* between micro-batches — that is state.

---

## 5. Output modes

### 5.1 What is an output mode?

> An output mode defines **how your destination table behaves for each micro-batch** — i.e., what gets written to the sink every time a micro-batch completes.

**Batch has four write modes:**
`append`, `overwrite`, `errorifexists`, `ignore`.

**Streaming has three major output modes:**
1. **Append**
2. **Update**
3. **Complete**

(Take notes of these three; Part 4 compares complete vs update with a real demo.)

### 5.2 Append mode

**Simplest and most handy mode.**

- It only processes and writes **new records**.
- It works with **stateless transformations** (filter, select, etc.).
- It **does not save any state**, does not use any "update" method, and never changes already-written rows. That is exactly why it cannot be used with stateful transformations: stateful transformations need to remember and *change* earlier results, and append mode has no mechanism for that.

```
 SOURCE (unbounded)                       DESTINATION
 ─────────────────                        ───────────
 batch 1 rows   ───────────────────────►  batch 1 rows
 batch 2 rows   ───────────────────────►  + batch 2 rows (only the new ones)
 batch 3 rows   ───────────────────────►  + batch 3 rows
```

**When to use it**
- **Logs**: logs should never be modified, only inserted/ingested.
- In **medallion architecture**, the **raw (bronze) layer**: you do not want to change raw data, only insert it.

So append is perfect for ingestion layers, and you will see it in the majority of simple streaming pipelines.

> **⚠️ Precision note (interview-level):** in current Spark versions, append mode *can* be used with an aggregation **only if** you use an event-time window **plus a watermark** — Spark then emits each window's final result once, after the window is closed. Without a watermark, aggregations in append mode are rejected. We will see the watermark side in Part 5. For the course mental model: *append = only new rows, no state updates.*

### 5.3 Quick comparison with ADF / Databricks batch writes

| Streaming output mode | Closest batch idea | Notes |
|---|---|---|
| Append | `mode("append")` | Same: only add rows |
| Complete | `mode("overwrite")` of the whole result each time | Covered in Part 4 |
| Update | No direct equivalent (closest: upsert/merge) | Covered in Part 4 |

---

## 6. Transition to the hands-on part

Next we implement everything on real data:

- We use **JSON** because in streaming (APIs, events, AI outputs) you will meet JSON constantly. It is semi-structured and hierarchical — with arrays and nested dictionaries — so it is harder than flat files, and mastering it is a big advantage.
- We do not install Spark locally. We use **Databricks Free Edition** so that you can learn even on a modest laptop. (Part 2 shows the full setup.)

---

## 7. Quick revision box (Part 1)

- **Streaming** = continuous processing of **unbounded** data in real/near-real time; **batch** = **bounded** data.
- **Record-at-a-time** engines → problems: fault tolerance, stragglers, complexity. **Micro-batching** = small time-interval batches processed as mini batch jobs (interval = trigger frequency).
- **DStreams** = old, RDD-based, not unified with batch. **Structured Streaming** = DataFrame/SQL, **same code for batch and streaming**.
- **Unbounded table** mental model: stream = table with new rows appended forever.
- **State** = what executors remember between micro-batches; backbone of Structured Streaming.
- **Stateless** (≈ narrow): `select`, `filter`; no memory needed. **Stateful** (≈ wide): aggregations; same key → same executor; state cached and must be cleaned (watermark).
- **Output modes:** append / update / complete. **Append** = only new rows, no state, ideal for logs and bronze layer.

## 8. Interview / client questions (with short model answers)

**Q1. Why did Spark use micro-batches, and how is Structured Streaming different from DStreams?**
Record-at-a-time engines made fault tolerance, stragglers and debugging hard. Spark processes small time-interval batches on its batch engine, which gives scalability and fault tolerance. DStreams were RDD-based and had a separate API from batch; Structured Streaming uses DataFrames/SQL and lets you reuse the same batch code for streams.

**Q2. Explain stateless vs stateful transformations with an example.**
Stateless transformations (`select`, `filter`) work on each micro-batch independently, so executors need no memory of earlier batches. Stateful ones (e.g. `groupBy().count()`) need earlier results: Spark routes the same key to the same executor and keeps the running aggregate as state. Without state, batch 2 would overwrite counts with only the new data.

**Q3. Why can't append mode work with stateful transformations (in the basic mental model), and where would you use it?**
Append mode only writes new rows and never revises written rows, and it doesn't keep state. Stateful results change as new data arrives, so you need complete or update mode (or a watermark-based append). Use append for log-style/raw-layer ingestion where data is inserted and never modified.

---

*Next: Part 2 — Databricks Free Edition setup and working with complex JSON (flatten structs, explode arrays).*
