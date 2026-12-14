# D2.3 — Time Travel, MERGE / Upsert, UPDATE, DELETE

> Continuation of the Delta Lake Deep Dive. Assumes D2.1 and D2.2 are read.

---

## 1. Time Travel

### 1.1 What
Querying a Delta table **as it existed at a previous version or timestamp**, without any special backup/restore process — enabled purely by the fact that old data files aren't deleted immediately and old log entries let Delta reconstruct any historical file manifest.

```sql
-- By version number (exact version from DESCRIBE HISTORY)
SELECT * FROM sales.orders VERSION AS OF 12;

-- By timestamp (nearest version AT OR BEFORE this time)
SELECT * FROM sales.orders TIMESTAMP AS OF '2026-09-01 10:00:00';
SELECT * FROM sales.orders TIMESTAMP AS OF '2026-09-01';
```
```python
# DataFrame reader API
df_v12 = spark.read.format("delta").option("versionAsOf", 12).load("/tmp/delta/orders")
df_ts  = spark.read.format("delta").option("timestampAsOf", "2026-09-01 10:00:00").load("/tmp/delta/orders")

# @ syntax shorthand for tables
spark.table("sales.orders@v12")
spark.table("sales.orders@20260901000000000")   # timestamp-based, exact syntax varies
```

### 1.2 Why (use cases)
1. **Auditing** — "what did this row look like last Tuesday?"
2. **Debugging bad pipeline runs** — compare current vs. pre-bad-job version to see exactly what a buggy job changed.
3. **Reproducible ML training** — pin a training dataset to an exact version so experiments are reproducible even as the table keeps getting new data.
4. **Rollback / recovery** — undo an accidental bad `DELETE`/`UPDATE`/`MERGE` (see `RESTORE` below).
5. **Regulatory/compliance snapshots.**

### 1.3 `RESTORE` — undoing mistakes
```sql
RESTORE TABLE sales.orders TO VERSION AS OF 12;
RESTORE TABLE sales.orders TO TIMESTAMP AS OF '2026-09-01 09:00:00';
```
This doesn't just let you *read* an old version — it makes the table's **current** state equal to that old version, by writing a new commit (`add` actions for files needed but not currently present, `remove` for anything added since). Crucially, this is itself just another entry in the log — you can even `RESTORE` a table that has been `RESTORE`d, i.e., undo the undo.

### 1.4 ADF analogy
This is conceptually similar to point-in-time restore for Azure SQL / rerunning a pipeline against a snapshot, except Delta gives it to you natively on every table with **zero extra infrastructure** — no separate backup jobs, no snapshot storage account, it's inherent to how the log works.

### 1.5 Edge cases — time travel
- **Time travel range is bounded by log + file retention**, NOT infinite:
  - `delta.logRetentionDuration` (default 30 days) — controls how long old JSON commits (and checkpoints) survive. Past this, you may lose the ability to reconstruct old versions at all.
  - `delta.deletedFileRetentionDuration` (default 7 days) — controls how long physically "removed" data files survive before `VACUUM` can delete them. If `VACUUM` has run and pruned files that an old version needs, that version becomes **unreadable** even if the log entry describing it still exists — you'll get a `FileNotFoundException`, not a graceful "version too old" message. This is one of the most commonly tested edge cases: **`VACUUM` can silently break time travel** if run with too aggressive a retention window.
  - Practical rule of thumb tested on exams: default safe retention is 7 days for data files; going below that is only safe if you're certain no readers (batch or streaming) are relying on older snapshots.
- **`TIMESTAMP AS OF` uses the *commit* timestamp**, not any "event time" column in your data — it reflects *when the write happened*, not when the data logically occurred.
- **Time travel on a table where `VACUUM` already ran past a version** → error, not silent fallback to nearest available version.
- **Streaming reads CANNOT use time travel in the traditional sense** — a streaming source needs to track "what's new since last read," and jumping to an arbitrary historical version conflicts with that model; time travel is a **batch-read** feature.
- **Schema at old versions**: if you time-travel to before a schema evolution, you correctly see the OLD schema (fewer/different columns) — useful but can surprise people expecting the current schema applied retroactively.
- **Local practice tip**: because `delta-spark` locally uses the same log mechanics, you can fully practice time travel offline — write, mutate a few times, then query `VERSION AS OF 0`, `1`, `2`... to see exactly how it evolves, with zero cloud dependency.

---

## 2. `MERGE INTO` / UPSERT Patterns

### 2.1 What
`MERGE` is Delta's atomic **upsert** (and optionally delete) statement: match rows between a `source` and `target` on a condition, and conditionally `INSERT`, `UPDATE`, or `DELETE` based on whether/how they match — all in **one atomic transaction**.

```sql
MERGE INTO sales.orders AS target
USING staging.orders_incremental AS source
  ON target.order_id = source.order_id
WHEN MATCHED THEN
  UPDATE SET
    target.amount = source.amount,
    target.status = source.status,
    target.updated_at = current_timestamp()
WHEN NOT MATCHED THEN
  INSERT (order_id, customer_id, amount, status, created_at)
  VALUES (source.order_id, source.customer_id, source.amount, source.status, current_timestamp());
```

```python
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "sales.orders")   # or forPath(spark, "/path")
source_df = spark.table("staging.orders_incremental")

(target.alias("t")
    .merge(source_df.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdate(set={
        "amount": "s.amount",
        "status": "s.status",
        "updated_at": "current_timestamp()"
    })
    .whenNotMatchedInsert(values={
        "order_id": "s.order_id",
        "customer_id": "s.customer_id",
        "amount": "s.amount",
        "status": "s.status",
        "created_at": "current_timestamp()"
    })
    .execute())
```

### 2.2 Common upsert patterns

**Pattern A — classic upsert (insert new, update existing):**
```sql
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```
`UPDATE SET *` / `INSERT *` — shorthand meaning "map all matching source columns to target columns by name." Very common when source and target schemas align exactly.

**Pattern B — upsert + delete (full sync / CDC apply):**
```sql
MERGE INTO target t
USING source s
  ON t.id = s.id
WHEN MATCHED AND s.op_type = 'DELETE' THEN DELETE
WHEN MATCHED AND s.op_type != 'DELETE' THEN UPDATE SET *
WHEN NOT MATCHED AND s.op_type != 'DELETE' THEN INSERT *
```
This is the fundamental building block behind **SCD Type 1** and behind `APPLY CHANGES INTO` in DLT/Lakeflow (covered in your medallion architecture doc) — `APPLY CHANGES INTO` is essentially a managed wrapper around exactly this pattern plus sequencing logic.

**Pattern C — SCD Type 2 (history tracking) via MERGE:**
```sql
MERGE INTO dim_customer t
USING (
  SELECT customer_id, name, address, current_timestamp() AS effective_ts
  FROM staging_customer
) s
ON t.customer_id = s.customer_id AND t.is_current = true
WHEN MATCHED AND (t.name != s.name OR t.address != s.address) THEN
  UPDATE SET t.is_current = false, t.effective_end = s.effective_ts
WHEN NOT MATCHED THEN
  INSERT (customer_id, name, address, effective_start, effective_end, is_current)
  VALUES (s.customer_id, s.name, s.address, s.effective_ts, NULL, true)
```
(In practice this needs a follow-up `INSERT` for the new current row after closing the old one — a single `MERGE` can't both "close the old row" and "insert the new version row" for the same natural key in one pass, because a target row can only be touched once per `MERGE`. The common real-world solution is two statements, or using DLT's `APPLY CHANGES INTO ... STORED AS SCD TYPE 2`, which handles this natively.)

**Pattern D — deduplication on load:**
```sql
MERGE INTO target t
USING (SELECT * FROM source QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY event_ts DESC) = 1) s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT *
```
Dedupe the *source* before merging — a `MERGE` source with duplicate match keys against the SAME target row raises an error (`UnsupportedOperationException` — "cannot update/delete a row that matched multiple rows").

### 2.3 Why MERGE matters so much
Without it, "upsert" on a data lake historically meant: read the whole target, union with new data, dedupe, **rewrite the entire table/partition** — extremely expensive and non-atomic. `MERGE` does this efficiently by only rewriting the specific files containing matched rows (file-level copy-on-write), and it's a single atomic transaction (all-or-nothing).

### 2.4 Edge cases — MERGE
- **Multiple source rows matching one target row** → error (`MERGE` cannot apply two different updates to the same target row in one execution) — must dedupe source first (Pattern D above).
- **Multiple `WHEN MATCHED` / `WHEN NOT MATCHED` clauses** are evaluated **in order**, first matching condition wins — order your conditional clauses carefully (e.g., DELETE-intent clauses often need to come before generic UPDATE clauses, as in Pattern B).
- **`WHEN NOT MATCHED BY SOURCE`** (target row exists but has no corresponding source row) — a THIRD clause type, used to handle "this record disappeared from source," e.g., to soft-delete or flag rows no longer present upstream:
  ```sql
  WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.is_deleted = true
  ```
- **Schema evolution inside MERGE** requires explicit opt-in (`MERGE WITH SCHEMA EVOLUTION` or the auto-merge config) — plain `mergeSchema` write option does NOT apply to `MERGE` the same way it does to `.write` — a frequently tested distinction.
- **Performance**: `MERGE` is not "free" — it still has to (a) scan the target to find matching files (Delta uses data skipping/stats to prune this), and (b) rewrite entire files that contain even ONE matched/changed row (copy-on-write at the file level, not row level) — this is why `OPTIMIZE`/`ZORDER` on the merge key dramatically improves `MERGE` performance (fewer, better-pruned files to rewrite). Later Delta versions with **deletion vectors** change this cost model (see D2.4) by allowing "soft delete/update" markers instead of always rewriting full files.
- **Concurrent MERGEs on overlapping target rows** → one succeeds, the other throws a concurrency exception (see ACID section in D2.1) — application code must implement retry logic for production jobs.
- **NULL-safe joins**: `ON t.id = s.id` follows normal SQL null semantics — a `NULL` never matches another `NULL`. If your natural key can be `NULL` (it shouldn't, but sometimes happens with dirty source data), use `<=>` (null-safe equals) deliberately, understanding it changes match semantics.

---

## 3. `UPDATE`

### 3.1 What
Row-level update matching a predicate — no source table needed (unlike `MERGE`, which always needs two tables).

```sql
UPDATE sales.orders
SET status = 'CANCELLED', updated_at = current_timestamp()
WHERE order_id = 1042;

UPDATE sales.orders
SET amount = amount * 1.1
WHERE customer_id IN (SELECT customer_id FROM sales.vip_customers);
```
```python
from delta.tables import DeltaTable
dt = DeltaTable.forName(spark, "sales.orders")
dt.update(
    condition = "order_id = 1042",
    set = {"status": "'CANCELLED'", "updated_at": "current_timestamp()"}
)
```

### 3.2 Mechanics
Copy-on-write: Delta finds files containing rows matching the `WHERE` predicate (using stats-based pruning — skips files that can't possibly contain matches), reads those files, rewrites them with the update applied, and atomically commits `remove` (old files) + `add` (new rewritten files) actions. Files with **zero** matching rows are untouched entirely — this is why good data layout (partitioning/Z-Order on the filter column) matters enormously for `UPDATE` cost.

### 3.3 Edge cases — UPDATE
- **`UPDATE` with no `WHERE` clause updates every row** — rewrites the entire table. Always double-check the predicate, especially interactively.
- **Cost is proportional to files touched, not rows touched** — updating 1 row in a file with 1 million rows still rewrites that whole file (absent deletion vectors) — a classic reason why small, highly selective updates on poorly-clustered tables are expensive; this motivates `ZORDER`/liquid clustering on frequently-updated predicate columns.
- **Constraints and generated columns are still enforced** on `UPDATE` just like any write.
- **`delta.appendOnly = true` tables reject `UPDATE` outright.**

---

## 4. `DELETE`

### 4.1 What
```sql
DELETE FROM sales.orders WHERE status = 'CANCELLED' AND order_date < '2025-01-01';
```
```python
dt.delete("status = 'CANCELLED' AND order_date < '2025-01-01'")
```

### 4.2 Mechanics — this is the key exam concept
`DELETE` in Delta is a **logical delete at commit time** — but *physically*:
- **Without deletion vectors (classic behavior)**: Delta rewrites every file containing at least one row to delete, producing new files with those rows physically removed, then commits `remove` (whole old files) + `add` (new files with fewer rows). The deleted rows are gone from *new* files, but the *old* file (with rows still present) still sits on disk until `VACUUM` — which is exactly why time travel can still show deleted rows for older versions.
- **With deletion vectors enabled (modern default in recent DBR)**: instead of rewriting the whole file, Delta writes a small auxiliary **deletion vector** file that marks specific row positions as deleted, leaving the original data file untouched. Much cheaper for small/scattered deletes. (Full detail in D2.4.)

### 4.3 GDPR / "right to be forgotten" nuance
A **logical** `DELETE` does NOT immediately physically erase the bytes from ALL historical files (old versions still have them, that's the whole point of time travel). For true physical erasure across all history (compliance requirement), you must:
1. Run `DELETE`.
2. Run `VACUUM` with a short/zero retention (carefully — see D2.4 edge cases) to physically remove now-orphaned files.
3. Understand that even `VACUUM` doesn't remove references from OLD `_delta_log` JSON commit files — the log itself may still name the deleted file. For genuinely irreversible compliance deletes, Databricks provides more specific guidance/features (e.g., `DELETE` + log retention tuning, or in Unity Catalog contexts more formal data deletion workflows) — this is a well-known real-world gotcha and a good "edge case" to flag explicitly: **`DELETE` alone is not sufficient for compliance-grade erasure.**

### 4.4 Edge cases — DELETE
- Same file-rewrite cost model as `UPDATE` (absent deletion vectors) — predicate selectivity + data layout matters just as much.
- **Constraints don't block `DELETE`** (constraints only gate values being written, and deleting doesn't write new values) — but `delta.appendOnly=true` tables DO block `DELETE`.
- **`DELETE` inside a streaming pipeline reading the same table** (`readStream`) — by default, Structured Streaming from a Delta source treats `DELETE`s as **not appendable changes** and will throw an error ("Detected a data update... this is currently not supported") unless you explicitly enable `ignoreDeletes` or `ignoreChanges`, or use CDF-based streaming to properly propagate deletes downstream (see D2.5).

---

## 5. Free Edition / Local Parity

All of `VERSION AS OF`, `TIMESTAMP AS OF`, `RESTORE`, `MERGE INTO`, `UPDATE`, `DELETE` are core open-source Delta features — identical behavior locally (`delta-spark`) and on Free Edition. The one thing to verify locally: `MERGE WITH SCHEMA EVOLUTION` explicit syntax and deletion-vector-aware `UPDATE`/`DELETE` optimizations require a sufficiently recent Delta protocol/version — pin your local `delta-spark` version close to the DBR's underlying Delta version if you want behavior parity (check via `DESCRIBE DETAIL` → `minReaderVersion`/`minWriterVersion`/`tableFeatures` on both sides).

**Next file:** `D2_04_Optimization_Maintenance.md` — `OPTIMIZE`, `ZORDER BY`, liquid clustering, deletion vectors, `VACUUM`.
