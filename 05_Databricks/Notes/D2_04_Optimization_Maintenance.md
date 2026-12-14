# D2.4 — OPTIMIZE, ZORDER, Liquid Clustering, Deletion Vectors, VACUUM

> Continuation of the Delta Lake Deep Dive. Assumes D2.1–D2.3 are read.
> This is the highest-value section for the Professional exam's performance-tuning questions.

---

## 1. The small-file problem (why this whole section exists)

Streaming writes, frequent small batch jobs, and many concurrent writers all tend to produce **many small Parquet files** instead of a few well-sized ones. Small files hurt because:
- More files = more metadata to track in the log and more `LIST`/open/close overhead per query.
- Each file has fixed per-file overhead (footer reads, task scheduling) that dominates when files are small — a query touching 10,000 tiny files can be far slower than the same data in 100 well-sized files, even though total bytes read is identical.
- Poor **data layout** (no clustering) means queries can't skip files even with predicate filters, because relevant rows are scattered across many files instead of co-located.

`OPTIMIZE`, `ZORDER`, and liquid clustering all exist to solve variants of this problem. `VACUUM` exists to clean up the debris left behind by compaction and DML rewrites.

---

## 2. `OPTIMIZE` — file compaction (bin-packing)

### 2.1 What
```sql
OPTIMIZE sales.orders;
OPTIMIZE sales.orders WHERE order_date >= '2026-09-01';   -- restrict to recent partitions (much cheaper)
```
```python
from delta.tables import DeltaTable
dt = DeltaTable.forName(spark, "sales.orders")
dt.optimize().executeCompaction()
dt.optimize().where("order_date >= '2026-09-01'").executeCompaction()
```

Reads many small files and rewrites them as fewer, larger files (target ~1 GB per file by default on Databricks, tunable via `delta.targetFileSize` / `spark.databricks.delta.optimize.maxFileSize`), then commits `remove` (old small files) + `add` (new compacted files) — a `dataChange=false` operation (§4.6 in D2.1), meaning it's purely a physical reorganization, not a logical data change.

### 2.2 Why
- Fewer files → faster planning (less metadata to scan) and faster full-table scans.
- Often run on a schedule (e.g., nightly) against recently-written partitions in streaming/incremental pipelines — the classic "bronze ingestion writes lots of small files all day, `OPTIMIZE` compacts them each night" pattern.

### 2.3 Auto-compaction (avoiding manual scheduling)
```sql
ALTER TABLE sales.orders SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',  -- pre-emptive: combine small files during the write itself
  'delta.autoOptimize.autoCompact'   = 'true'   -- reactive: runs a lightweight OPTIMIZE pass right after a write if needed
);
```
`optimizeWrite` shuffles data before writing so output files are already well-sized (slightly more write-time cost, avoids ever creating tiny files). `autoCompact` runs a smaller/faster compaction pass automatically post-write if files are still below a size threshold — cheaper than a full manual `OPTIMIZE` but not a full replacement for periodic explicit `OPTIMIZE` + `ZORDER` on large tables.

### 2.4 Edge cases — OPTIMIZE
- **`OPTIMIZE` is NOT free** — it's a real compute job (reads + rewrites data); running it on your entire multi-terabyte table daily without a `WHERE` filter is wasteful — always scope to recently-changed partitions when possible.
- **Concurrent readers/writers during `OPTIMIZE`** are safe — readers keep seeing the pre-optimize snapshot until the commit lands (standard MVCC/snapshot isolation), and `OPTIMIZE` itself uses optimistic concurrency like any other write, so a concurrent `MERGE`/`UPDATE`/`DELETE` touching the same files can cause `OPTIMIZE` to retry or occasionally lose the race (in which case Delta simply skips already-modified files on retry).
- **`OPTIMIZE` alone does NOT improve data skipping for filters on non-clustered columns** — compaction only changes file *size*, not row *placement* within/across files; that's what `ZORDER` (§3) adds.
- **On Databricks, `OPTIMIZE` uses Photon acceleration when available** and, for tables with `bin-packing`, can also run with `ZORDER` in the same command (`OPTIMIZE table ZORDER BY (col)`), fusing compaction and clustering into one pass.

---

## 3. `ZORDER BY` — multi-dimensional data clustering

### 3.1 What
```sql
OPTIMIZE sales.orders ZORDER BY (customer_id, order_date);
```
Z-Ordering **co-locates related data in the same files** using a space-filling curve technique that interleaves the bits of multiple column values into a single sort key — so that filtering on ANY of the Z-Ordered columns (not just the first one, unlike simple multi-column sort) still benefits from good file-level min/max statistics, enabling **data skipping**.

### 3.2 Why it's different from partitioning
- **Partitioning** physically separates data into different directories by exact column value — great for low-cardinality columns with predictable equality filters (`order_date`), bad for high-cardinality columns (millions of tiny partition directories = small-file problem again) or for range/inequality filters.
- **Z-Order** works WITHIN files/partitions to cluster high-cardinality columns (`customer_id`, `email`) so that Delta's file-level min/max statistics become genuinely useful for pruning — without exploding into millions of physical directories.
- Rule of thumb (heavily tested): **partition by low-cardinality columns used in equality filters across most queries** (e.g., a coarse date), **Z-Order by higher-cardinality columns frequently used in filters/joins** (e.g., `customer_id`, `user_id`) within each partition.

### 3.3 How data skipping actually uses it
Every Parquet file has file-level statistics (min, max, null count) automatically collected by Delta for the first N columns (configurable via `delta.dataSkippingNumIndexedCols`, default 32) at write time — recorded in the log's `add` action. When a query filters `WHERE customer_id = 12345`, the engine checks each file's `min(customer_id)`/`max(customer_id)` and **skips entire files** where 12345 can't possibly be present, without opening them at all. Z-Order maximizes how often this skip actually happens by ensuring rows with similar `customer_id` values end up physically co-located in the same small set of files, rather than being scattered randomly across every file in the partition.

### 3.4 Edge cases — ZORDER
- **You can only meaningfully Z-Order by columns actually used in query filters** — Z-Ordering by a column nobody ever filters on wastes compute for zero benefit.
- **Too many Z-Order columns dilutes the benefit** — the interleaving technique loses effectiveness past roughly 3-4 columns; Databricks docs/exam guidance generally recommend 1-4 high-value columns, not "just Z-Order by everything."
- **Z-Order is NOT persistent/incremental in the classic sense** — every time you run `OPTIMIZE ... ZORDER BY`, it's a fresh full reclustering of the targeted files/partitions; it doesn't "maintain" clustering automatically as new data streams in (that's exactly the gap **liquid clustering**, §4, closes).
- **Z-Order and partitioning interact**: Z-Order operates within the scope of the `OPTIMIZE` command's targeted files, typically within partition boundaries if the table is partitioned — you generally should NOT Z-Order by the same column you already partition by (redundant, no benefit, since partition pruning already handles that column).
- **Cost**: like `OPTIMIZE`, Z-Ordering is a real (often expensive) shuffle+rewrite job — commonly scheduled during off-peak hours on large fact tables, not run ad hoc on every micro-batch.

---

## 4. Liquid Clustering (modern replacement for partitioning + Z-Order)

### 4.1 What
```sql
CREATE TABLE sales.orders (
  order_id BIGINT,
  customer_id BIGINT,
  order_date DATE,
  amount DECIMAL(10,2)
)
USING DELTA
CLUSTER BY (customer_id, order_date);

-- Change clustering keys later without rewriting the whole table immediately
ALTER TABLE sales.orders CLUSTER BY (customer_id, region);

-- Trigger clustering maintenance (incremental, NOT a full reorg)
OPTIMIZE sales.orders;   -- liquid-clustered tables just use plain OPTIMIZE, no ZORDER BY needed/allowed
```

### 4.2 Why it exists — problems it fixes vs. classic partitioning + Z-Order
1. **No fixed partition scheme** — you don't have to pre-decide low-vs-high cardinality split between "partition columns" and "Z-Order columns"; clustering keys can include higher-cardinality columns directly, and Databricks manages layout adaptively.
2. **Incremental, not full-table** — unlike Z-Order (which reclusters everything it touches from scratch each run), liquid clustering maintenance is **incremental**: `OPTIMIZE` only needs to work on newly-added/out-of-order data, not the whole table, making regular maintenance much cheaper on huge, continuously-growing tables.
3. **You can change clustering keys anytime** (`ALTER TABLE ... CLUSTER BY`) **without rewriting historical data immediately** — new data gets clustered by the new key going forward, with old data reclustered opportunistically/incrementally, rather than needing an expensive one-shot full-table Z-Order rerun.
4. **Avoids the classic partitioning trap** of over-partitioning creating a small-file explosion, since there's no hard physical directory-per-value structure.

### 4.3 When to use which (a very common exam-style comparison)

| Need | Recommended approach |
|---|---|
| Simple, stable, low-cardinality filter column (e.g., country, year) on a mature/simple table | Classic Hive-style partitioning may still be fine, especially for compatibility with external tools |
| High-cardinality frequent filter/join columns, want simplest ongoing maintenance | **Liquid clustering** (Databricks' current recommended default for new tables) |
| Legacy table already partitioned, want extra pruning on a secondary column | Add `ZORDER BY` on top of existing partitioning |
| Need clustering keys to evolve as query patterns change | **Liquid clustering** — this is its headline advantage |

### 4.4 Edge cases — liquid clustering
- **Cannot combine `CLUSTER BY` with traditional `PARTITIONED BY`** on the same table — they're mutually exclusive strategies; a liquid-clustered table has NO Hive-style partition directories at all.
- **`ZORDER BY` is not used/allowed together with liquid clustering** — plain `OPTIMIZE` (no `ZORDER BY` clause) is what triggers clustering maintenance on a `CLUSTER BY` table; specifying `ZORDER BY` on such a table is a command error.
- **Requires a sufficiently recent Delta protocol/DBR version** — this is a newer feature (table feature `clustering`), so a very old local `delta-spark` pip install may not support it at all; verify version support before assuming parity with a current Databricks Runtime.
- **Not automatically incremental "for free" — still requires running `OPTIMIZE` periodically** (or relying on Databricks' auto-maintenance features where available); it's cheaper per run than full Z-Order, not maintenance-free.

---

## 5. Deletion Vectors

### 5.1 What
An optimization for `DELETE`, `UPDATE`, and `MERGE` that avoids rewriting entire Parquet files for small/scattered row changes. Instead of rewriting a file to physically remove/modify a few rows, Delta writes a small **deletion vector file** (a compact bitmap referencing row positions to treat as deleted) alongside the original, untouched data file. Readers transparently apply the deletion vector when scanning — "skip these row positions" — without you doing anything different in your queries.

```sql
ALTER TABLE sales.orders SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
```
(Enabled by default for new tables on recent DBR versions; existing tables may need explicit opt-in depending on when they were created.)

### 5.2 Why
Dramatically reduces the cost of `DELETE`/`UPDATE`/`MERGE` operations that touch a small number of rows scattered across large files — instead of rewriting a 1 GB file to remove 3 rows, you write a tiny deletion vector referencing those 3 row positions. This is one of the single biggest recent performance wins for DML-heavy Delta workloads (e.g., GDPR-style targeted deletes, CDC-driven `MERGE` upserts with scattered updates).

### 5.3 Edge cases — deletion vectors
- **Deletion vectors are a "soft" delete at the physical layer** — the original rows are STILL physically present in the underlying Parquet file, just marked hidden by the vector. This has real implications:
  - `VACUUM` is what eventually **physically** rewrites/removes files to purge truly-deleted rows once deletion-vector-marked files are compacted away (interacts with `OPTIMIZE`, which will eventually rewrite files with high "dead row" percentage and drop the deletion vector in the process).
  - For strict compliance/GDPR "must be physically gone" requirements, deletion vectors alone are NOT sufficient — you need the eventual compaction/VACUUM cycle to complete, same caveat as classic DELETE (D2.3 §4.3), possibly requiring explicit `REORG TABLE ... APPLY (PURGE)` to force it.
- **`REORG TABLE ... APPLY (PURGE)`** — an explicit command to force-rewrite files with deletion vectors applied, physically purging soft-deleted rows immediately rather than waiting for natural compaction:
  ```sql
  REORG TABLE sales.orders APPLY (PURGE);
  ```
- **Readers must support deletion vectors (protocol-aware)** — an old/non-Databricks Delta reader that doesn't understand the deletion vector table feature could see "deleted" rows if it ignores the vector — this is why protocol/table-feature versioning (D2.1 §4.4) matters: readers are supposed to refuse to open a table using a feature they don't support, rather than silently returning wrong data.
- **Interacts with `MERGE`/`UPDATE` cost model** — with deletion vectors on, a `MERGE` matching scattered individual rows becomes much cheaper (mark-only) instead of always doing full-file copy-on-write rewrites; this changes prior performance guidance ("always Z-Order the merge key to minimize file rewrite cost") to be somewhat less critical, though still beneficial for read-side pruning.

---

## 6. `VACUUM`

### 6.1 What
Physically deletes data files that are **no longer referenced by the current table state AND older than the retention threshold** — i.e., cleans up the orphaned files left behind by `DELETE`, `UPDATE`, `MERGE`, `OPTIMIZE` (old pre-compaction files), and failed/crashed writes.

```sql
VACUUM sales.orders;                       -- uses default retention (168 hours = 7 days)
VACUUM sales.orders RETAIN 168 HOURS;      -- explicit
VACUUM sales.orders DRY RUN;               -- list what WOULD be deleted, without deleting anything
```
```python
dt = DeltaTable.forName(spark, "sales.orders")
dt.vacuum()              # default retention
dt.vacuum(168)           # hours
```

### 6.2 Why the 7-day (168 hour) default matters so much
This default exists specifically to protect:
1. **Time travel** — queries against recent old versions (§1 in D2.3).
2. **Long-running concurrent readers/streaming jobs** — a query or stream that started reading the table hours ago may still be actively scanning files that are logically "removed" as of a newer commit but still needed to complete that in-flight read consistently.

Reducing retention below 7 days risks **breaking both** of these — a classic, heavily-tested exam scenario: *"You ran `VACUUM ... RETAIN 0 HOURS` and now `SELECT * FROM table VERSION AS OF 5` fails — why?"* Answer: `VACUUM` physically deleted files that version 5 needed, because retention was set below the safety threshold.

### 6.3 The safety check
```python
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
VACUUM sales.orders RETAIN 0 HOURS;
```
Databricks **blocks** `VACUUM` calls with retention below 168 hours by default, specifically to prevent the above mistake — you must explicitly disable this safety check to go lower, which should be a deliberate, rare, reviewed action (e.g., cleaning up an accidental huge test write immediately after creating it, when you're certain nothing else depends on prior versions).

### 6.4 Mechanics
1. Compute the set of files referenced by the table's **current** state (from the log).
2. Compute the set of files **physically present** in the table directory (via a filesystem `LIST`).
3. Any file that is (a) NOT referenced by current state, AND (b) older than the retention window (by file modification time) → deleted.
4. Files newer than the retention window are left alone even if unreferenced (they might be in-flight from a currently-running concurrent transaction that hasn't committed yet — vacuuming them could corrupt an active write).

### 6.5 Edge cases — VACUUM
- **`VACUUM` does NOT rewrite/compact `_delta_log` JSON files themselves** — that's governed separately by `delta.logRetentionDuration` (log cleanup); data-file vacuum and log-entry cleanup are two related but distinct retention mechanisms, occasionally tested as a "trick" distinction.
- **`DRY RUN` is the recommended first step in production** — always preview what would be deleted before running for real, especially on shared/critical tables.
- **`VACUUM` can be very expensive on tables with huge numbers of small orphaned files** — it has to `LIST` the entire directory tree, which can be slow on some cloud storage systems for millions of objects.
- **Running `VACUUM` too rarely** lets orphaned files accumulate indefinitely, inflating storage costs and `LIST` times — it should be part of a regular maintenance job (commonly paired with `OPTIMIZE` in the same maintenance pipeline), not a one-off.
- **Interacts with deletion vectors** (§5.3) — files with attached deletion vectors are handled specially; vacuum won't remove a "live" file with an active deletion vector, only genuinely orphaned files past the retention window.
- **Local parity note**: `VACUUM` and its safety-check config work identically locally with `delta-spark` — a great hands-on exercise is deliberately writing several versions locally, then running `VACUUM RETAIN 0 HOURS` (with the safety check disabled) to intentionally observe `VERSION AS OF` breaking on an old version, then confirming the current version and `DESCRIBE HISTORY` are unaffected. This is the single best hands-on way to internalize the retention-vs-time-travel relationship for the exam.

---

## 7. Recommended maintenance job (tying it all together)

A realistic production maintenance notebook, run on a schedule (daily/weekly per table volatility):
```python
from delta.tables import DeltaTable

table_name = "sales.orders"
dt = DeltaTable.forName(spark, table_name)

# 1. Compact + cluster (liquid clustering table -> no ZORDER BY needed)
spark.sql(f"OPTIMIZE {table_name}")

# 2. (If NOT liquid-clustered) explicit Z-Order on hot filter columns
# spark.sql(f"OPTIMIZE {table_name} ZORDER BY (customer_id, order_date)")

# 3. Clean up orphaned files past safe retention
spark.sql(f"VACUUM {table_name} RETAIN 168 HOURS")

# 4. Audit
dt.history(5).show(truncate=False)
```

**Next file:** `D2_05_ChangeDataFeed.md` — Change Data Feed (CDF) deep dive.
