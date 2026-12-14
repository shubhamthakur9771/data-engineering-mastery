# D2.5 — Change Data Feed (CDF)

> Continuation of the Delta Lake Deep Dive. Assumes D2.1–D2.4 are read.

---

## 1. What is Change Data Feed?

CDF lets you query **only the row-level changes** (inserts, updates, deletes) made to a Delta table between two versions or timestamps, instead of re-reading the entire table state. It's Delta's native, built-in **Change Data Capture (CDC)** mechanism.

### 1.1 Enabling it
```sql
-- At creation
CREATE TABLE sales.orders (...) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- On an existing table (only affects writes AFTER this point — no retroactive CDF for pre-existing history)
ALTER TABLE sales.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
```
```python
spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")  # cluster-wide default for new tables
```

### 1.2 Reading changes
```sql
SELECT * FROM table_changes('sales.orders', 5, 10);           -- version range 5 to 10 (inclusive)
SELECT * FROM table_changes('sales.orders', '2026-09-01', '2026-09-02');  -- timestamp range

-- Streaming
```
```python
# Batch
changes_df = (spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)
    .option("endingVersion", 10)
    .table("sales.orders"))

# or by timestamp
changes_df = (spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingTimestamp", "2026-09-01")
    .load("/tmp/delta/orders"))

# Streaming — continuously consume the change feed as new commits land
changes_stream = (spark.readStream.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 0)
    .table("sales.orders"))
```

### 1.3 The extra columns CDF adds
Every row returned by a CDF read has your normal table columns **plus**:

| Column | Meaning |
|---|---|
| `_change_type` | one of `insert`, `update_preimage`, `update_postimage`, `delete` |
| `_commit_version` | the Delta table version this change belongs to |
| `_commit_timestamp` | wall-clock time of that commit |

Note the two-row pattern for updates: **`update_preimage`** = the row's values BEFORE the change, **`update_postimage`** = the row's values AFTER the change. Both are emitted for every updated row — this is what lets downstream consumers compute deltas (e.g., "amount changed from $50 to $75") rather than just knowing "this row changed."

---

## 2. Why CDF exists

Without CDF, propagating changes downstream (e.g., bronze → silver) means either:
- Re-reading and re-processing the **entire table** every run (wasteful, doesn't scale), or
- Building your own custom "what changed" logic (comparing snapshots, watermark columns, manual diffing) — exactly the kind of bespoke logic ADF pipelines often hand-build with watermark tables and `LookupActivity`/`IfConditionActivity` patterns.

CDF gives you this **natively and incrementally**, integrated with Structured Streaming, so a downstream silver-layer job can cheaply consume "just what changed since I last checked" — including deletes and updates, not just new inserts (which is the main limitation of naive `readStream` append-only semantics on a plain Delta source).

### 2.1 Relationship to `APPLY CHANGES INTO` / DLT
DLT/Lakeflow's `APPLY CHANGES INTO` (your medallion architecture doc, D4) frequently consumes an **upstream** table's CDF as its source — e.g., silver layer emitting CDF, and a downstream gold SCD Type 2 dimension table consuming that feed via `APPLY CHANGES INTO ... SEQUENCE BY _commit_version`. CDF and `MERGE`/`APPLY CHANGES` are complementary: CDF is how you **read** what changed; `MERGE`/`APPLY CHANGES INTO` is how you **apply** those changes to a downstream target.

---

## 3. Streaming a Delta table normally vs. with CDF — the core distinction

### 3.1 Plain Delta streaming source (no CDF)
```python
spark.readStream.format("delta").table("sales.orders")
```
By default this is **append-only semantics**: it only picks up NEW rows added via `INSERT`/append-style writes. If the source table has `UPDATE`/`DELETE`/`MERGE` operations applied to it, a plain streaming read will **throw an error** by default:
```
UnsupportedOperationException: Detected a data update ... This is currently not supported.
```
You can suppress this two ways, each with very different semantics — a classic exam distinction:

| Option | Behavior |
|---|---|
| `.option("ignoreDeletes", "true")` | Ignores deletes that only remove whole partitions cleanly; still throws on updates/generic deletes |
| `.option("ignoreChanges", "true")` | Ignores ALL updates/deletes, but **re-emits the entire changed file as new "inserts"** — meaning downstream you may see duplicate/already-processed rows re-appear as if new, and you must handle dedup yourself |

Neither of these gives you a true "what exactly changed" view — they just prevent the stream from crashing.

### 3.2 CDF-based streaming (`readChangeFeed`)
```python
spark.readStream.format("delta").option("readChangeFeed", "true").table("sales.orders")
```
Correctly and cleanly streams inserts, updates (both pre/post image), AND deletes as distinct, labeled row-level events — no crashing, no silent full-file re-emission, no manual dedup needed. This is the **correct** way to build a downstream pipeline that needs to react to updates/deletes, not just append-only inserts.

---

## 4. Practical example — propagating changes bronze → silver with CDF

```python
# Enable once
spark.sql("ALTER TABLE bronze.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")

changes = (spark.readStream.format("delta")
    .option("readChangeFeed", "true")
    .table("bronze.orders"))

# Keep only the "current" image per change (drop preimages, dedupe inserts vs postimages)
current_state = changes.filter("_change_type != 'update_preimage'")

def upsert_to_silver(batch_df, batch_id):
    from delta.tables import DeltaTable
    target = DeltaTable.forName(spark, "silver.orders")
    (target.alias("t")
        .merge(batch_df.alias("s"), "t.order_id = s.order_id")
        .whenMatchedDelete(condition="s._change_type = 'delete'")
        .whenMatchedUpdate(condition="s._change_type = 'update_postimage'", set={
            "amount": "s.amount", "status": "s.status"
        })
        .whenNotMatchedInsert(condition="s._change_type IN ('insert','update_postimage')", values={
            "order_id": "s.order_id", "amount": "s.amount", "status": "s.status"
        })
        .execute())

(current_state.writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", "/tmp/checkpoints/bronze_to_silver_orders")
    .trigger(availableNow=True)     # or .trigger(processingTime="5 minutes") for continuous
    .start())
```

---

## 5. Edge cases — Change Data Feed

- **Not retroactive**: enabling CDF on an existing table only captures changes from that point forward — there's no way to reconstruct CDF-style change history for writes that happened BEFORE `enableChangeDataFeed` was set to `true`. If you need full history, enable it at table creation time.
- **Retention is tied to the SAME retention settings as time travel** (`delta.logRetentionDuration`, `delta.deletedFileRetentionDuration`) — CDF data isn't stored forever independently; if you `VACUUM`/log-clean past a version, that version's change data becomes unavailable too, same failure mode as time travel (D2.3 §1.5). Practical implication: **CDF is not a substitute for a durable event log / message queue** if you need very long retention of change history — it's bounded by the same table retention window.
- **`OPTIMIZE`/compaction commits do NOT appear as changes in CDF** — remember `dataChange=false` (D2.1 §4.6): CDF specifically reflects *logical* data changes (inserts/updates/deletes), not physical file reorganization, so compaction is correctly invisible to CDF consumers.
- **Storage overhead**: CDF stores additional small files (`_change_data` folder) recording pre/post images for updates — for extremely high-churn tables with massive row-level update volume, this is real additional storage and I/O cost; it's not "free" observability.
- **Schema evolution + CDF**: if the table's schema changes mid-stream, CDF consumers reading across that boundary need to handle the schema change the same way any Delta streaming consumer would (see D2.2 §2.6 streaming evolution caveats) — CDF doesn't magically shield you from upstream schema drift.
- **`update_preimage` is easy to forget to filter out**: a very common bug is treating raw CDF output as if every row were a "final" state and double-counting — e.g., summing `amount` across a CDF read without filtering out `update_preimage` rows will double-count changed rows (both the before and after image get summed). Always explicitly decide whether you want preimages, postimages, or both, per use case (audit trails often want BOTH; simple state-sync merges usually want to exclude `update_preimage`).
- **CDF vs. simply diffing two time-travel snapshots**: for small tables or rare/simple use cases, you technically *could* time-travel to two versions and manually `EXCEPT`/join-diff them instead of using CDF — but this doesn't scale (full-table scans both sides) and loses per-row change-type/ordering fidelity (can't tell insert vs. update vs. delete just from a diff in most cases) — CDF is the purpose-built, efficient, and unambiguous mechanism; know this trade-off for "why not just do X instead" style exam questions.

---

## 6. Free Edition / Local Parity

CDF is a fully open-source Delta Lake feature — works identically locally with `delta-spark` and on Databricks Free Edition; `table_changes()` SQL function and `readChangeFeed` option behave the same in both. Nothing here requires a paid-tier-only capability. The only local gotcha: make sure your local `delta-spark` version is recent enough to support `table_changes()` as a SQL table-valued function (older versions may require the DataFrame API path only) — verify with a quick smoke test rather than assuming.

---

## 7. Quick reference — full D2 recap across all five files

| Sub-file | Covers |
|---|---|
| D2.1 | ACID, transaction log internals, CREATE TABLE managed/external, DESCRIBE HISTORY, CONVERT TO DELTA |
| D2.2 | Schema enforcement, `mergeSchema` evolution, column mapping, generated columns, constraints, table properties |
| D2.3 | Time travel (`VERSION/TIMESTAMP AS OF`, `RESTORE`), `MERGE INTO` upsert patterns, `UPDATE`, `DELETE` |
| D2.4 | `OPTIMIZE`, `ZORDER BY`, liquid clustering, deletion vectors, `VACUUM` |
| D2.5 | Change Data Feed (this file) |

All five files together are the complete D2 Delta Lake Deep Dive as scoped.
