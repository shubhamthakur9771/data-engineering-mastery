# D2.1 — Delta Lake Fundamentals & the Transaction Log

> Target depth: 2-year Data Engineer + Databricks Certified Data Engineer Professional.
> Environments: Databricks Free Edition AND local PySpark + Jupyter (`local[*]`) side by side.
> Prior knowledge assumed: PySpark DataFrame API, Azure Data Factory (referenced for analogy where useful).

---

## 1. What is Delta Lake?

Delta Lake is an **open-source storage layer** (not a database, not a file format on its own — it's a *protocol* on top of Parquet) that adds a transaction log to a directory of Parquet files. That transaction log is what turns "a folder of Parquet files" into "a table with database-like guarantees."

Physically, a Delta table is:

```
/path/to/table/
├── _delta_log/                <- the transaction log (source of truth)
│   ├── 00000000000000000000.json
│   ├── 00000000000000000001.json
│   ├── 00000000000000000002.json
│   ├── ...
│   ├── 00000000000000000010.checkpoint.parquet
│   └── _last_checkpoint
├── part-00000-xxxx.snappy.parquet   <- actual data files (immutable)
├── part-00001-xxxx.snappy.parquet
└── ...
```

Key mental model: **Parquet files are immutable data blobs. The transaction log is the only thing that says which files are "logically part of the table right now."** Delta never rewrites a Parquet file in place — it always adds new files and marks old ones as removed in the log.

### ADF analogy
If you've used Azure Data Factory with a "Copy Activity into a SQL table with watermarking," think of Delta's transaction log as an automatic, built-in audit/watermark mechanism that ADF would otherwise require you to hand-build (control tables, watermark columns, etc.). Delta gives you that bookkeeping natively at the storage layer.

---

## 2. Why Delta Lake exists (the problem it solves)

Plain Parquet/CSV data lakes have four classic problems, and each Delta feature maps directly to one:

| Data Lake Problem | Delta Lake Fix |
|---|---|
| No atomicity — a failed Spark job can leave half-written files, corrupting reads | ACID transactions via the log |
| No schema safety — anyone can write a file with wrong types/columns | Schema enforcement |
| Can't "update" or "delete" rows — you must rewrite whole partitions | `MERGE`, `UPDATE`, `DELETE` DML |
| No history/versioning — can't see what the table looked like yesterday | Time travel via the log |
| Small-file problem from streaming/incremental writes | `OPTIMIZE`, compaction |
| Reading unrelated data for a query — no fine file-level pruning | `ZORDER`, liquid clustering, data skipping stats |

This is why Delta is described as bringing **"ACID transactions, scalable metadata handling, and unification of streaming/batch"** to data lakes — i.e., "warehouse-like" reliability on cheap object storage.

---

## 3. ACID Transactions in Delta

ACID = Atomicity, Consistency, Isolation, Durability. Delta implements this using **optimistic concurrency control (OCC)** over the transaction log, not locks.

### 3.1 How a write actually happens (step by step)

1. **Read** the current table state (which files are active) by replaying the log up to the latest version.
2. **Write new data files** to storage (Parquet), *without* touching the log yet. At this point the files exist on disk but are **not part of the table** — any reader ignores them because the log doesn't reference them.
3. **Attempt to commit**: create the *next* sequential log entry (e.g., `000...007.json`) that lists:
   - `add` actions (new files now part of the table)
   - `remove` actions (old files logically removed, but not physically deleted yet)
   - metadata (schema, partitioning) if changed
   - commit info (operation, timestamp, user, operation metrics)
4. **Atomic rename / put-if-absent**: the engine writes the log file using an atomic "create-if-not-exists" operation on the filesystem. If a concurrent writer already created `000...007.json`, this write fails.
5. On failure, Delta does a **conflict check**: it re-reads the newly committed version(s) and asks, "does my transaction still make sense given what changed?" If yes (no logical overlap), it retries with the next version number. If no (real conflict, e.g., two `MERGE`s touching the same rows), it throws `ConcurrentModificationException` (Databricks) / equivalent.

This is exactly why the log filenames are **zero-padded, strictly sequential integers** — the atomic "next version" claim *is* the concurrency control mechanism.

### 3.2 Isolation level
Delta on Databricks provides **Snapshot Isolation** by default for most operations, and **Serializable** isolation for many single-table write conflicts (write-write conflicts are detected at the file/row level of granularity depending on isolation level and command). Readers always see a **consistent snapshot** — you never see a partially-committed write, because the commit is a single atomic pointer flip (the new JSON file appearing).

### 3.3 Edge cases — ACID
- **Two concurrent `INSERT`s into disjoint partitions**: both usually succeed via optimistic retry — no real conflict, Delta just re-numbers the second commit.
- **Two concurrent `MERGE`s that touch overlapping target rows**: one wins, the other fails with a concurrency exception — Delta does NOT silently merge the two logical operations. Your job must catch this and retry.
- **A crashed Spark job that wrote data files but never committed a log entry**: those orphan Parquet files sit on disk forever (until `VACUUM`), but they're invisible to the table because no log entry references them. This is *why* orphan files accumulate and why `VACUUM` exists — it's cleaning up the aftermath of exactly this scenario, plus normal old-version cleanup.
- **Local mode nuance**: on `local[*]` with the local filesystem, "atomic put-if-absent" is emulated via Java `File.createNewFile` semantics through Hadoop's `LocalFileSystem`, which is technically **not** fully atomic on all OSes/filesystems (unlike S3 conditional writes or ADLS Gen2 with proper support). In practice, for single-JVM local dev this is fine because there's no real concurrent writer, but don't assume local-mode Delta gives you the same multi-writer safety guarantees as cloud object storage in production.
- **Multi-cluster writes to the same table (S3 specifically)**: historically S3 lacked atomic conditional PUT, so Databricks required a special "multi-cluster writes" configuration (or a coordination service) for safety. AWS S3 gained conditional writes support more recently, but you should still know this was a classic exam trap: "Does Delta support concurrent writers from *different* clusters on S3 out of the box?" — historically nuanced, always safe on ADLS Gen2 and GCS which have native atomic operations.

---

## 4. The Transaction Log (`_delta_log`) — deep internals

### 4.1 Structure

Each write produces one JSON file named as a zero-padded 20-digit version number: `00000000000000000000.json`, `00000000000000000001.json`, etc. This is **version 0, 1, 2...** — and this exact number is what `VERSION AS OF` refers to.

Each JSON file is a list of **actions**, one per line (newline-delimited JSON). Common action types:

| Action | Meaning |
|---|---|
| `commitInfo` | metadata about the operation (who, what, when, operation metrics like `numOutputRows`) |
| `add` | a new data file is now part of the table (path, size, partition values, stats, modification time) |
| `remove` | a data file is no longer part of the table logically (path, deletion timestamp, `dataChange` flag) |
| `metaData` | schema, partition columns, table properties (written when schema/config changes) |
| `protocol` | minimum reader/writer version required to read/write this table |
| `txn` | idempotency markers for streaming (used by `foreachBatch`/Structured Streaming to dedupe restarts) |

### 4.2 Reading a table = replaying the log
To know "what files make up this table right now," an engine:
1. Finds the latest checkpoint ≤ desired version (see below).
2. Replays every JSON commit after that checkpoint, in order.
3. Applies `add`/`remove` actions to build the **current file manifest** (a set of active Parquet file paths + their stats).
4. Reads only those files.

This is why Delta gives near-instant "time travel" — it's just replaying the log up to a different version number instead of the latest.

### 4.3 Checkpoints
Replaying 10,000 JSON files on every read would be slow. So every **10 commits** (default, configurable via `checkpointInterval`), Delta writes a **checkpoint**: a Parquet file (`00000000000000000010.checkpoint.parquet`) that is the *fully materialized* current state (equivalent to replaying all prior JSON files). Readers then only need: latest checkpoint + any JSON commits after it.

`_last_checkpoint` is a small JSON pointer file caching which checkpoint is latest, so readers don't have to `LIST` the whole directory.

### 4.4 Protocol versioning
The `protocol` action declares `minReaderVersion` and `minWriterVersion`. This is how Delta safely rolls out new features (e.g., deletion vectors, column mapping, liquid clustering) without breaking old readers — an old Delta client refuses to open a table if its protocol version is too low, rather than silently reading corrupt/incomplete data. This is checked via **table features** (`delta.feature.xxx` = `supported`) in modern Delta (Delta 2.x+/3.x+).

### 4.5 Inspecting the log yourself (local, hands-on)

```python
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder
    .appName("delta-log-exploration")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

spark = configure_spark_with_delta_pip(builder).getOrCreate()

df = spark.range(0, 5).withColumnRenamed("id", "user_id")
df.write.format("delta").mode("overwrite").save("/tmp/delta/users")

# Inspect the raw log
import os, json
log_dir = "/tmp/delta/users/_delta_log"
for f in sorted(os.listdir(log_dir)):
    print(f)

with open(f"{log_dir}/00000000000000000000.json") as fh:
    for line in fh:
        print(json.loads(line))
```
> **Local setup note**: this requires `delta-spark` (`pip install delta-spark --break-system-packages` or into your venv) matching your PySpark version. Check compatibility (e.g., PySpark 3.5.x ↔ delta-spark 3.x). This works identically on Free Edition (already bundled) and locally.

### 4.6 Edge cases — transaction log
- **Checkpoint files are Parquet, JSON commits are JSON** — mixed format is intentional (checkpoints optimized for bulk read, commits optimized for small atomic appends).
- **`remove` actions don't delete physical files** — the Parquet file stays on disk. This is what enables time travel and is exactly what `VACUUM` later cleans up.
- **Very old tables / manual file deletion**: if someone manually deletes files referenced by the log (bypassing Delta), you get `FileNotFoundException` on read — the log is the single source of truth and doesn't verify file existence on every read for performance reasons.
- **`dataChange` flag on `add`/`remove`**: operations like `OPTIMIZE` (compaction) set `dataChange=false` because the *logical* data hasn't changed, only its physical layout — this matters for Structured Streaming, which should NOT reprocess compaction-only commits as new data.
- **Log compaction / log retention**: old JSON commit files (beyond `logRetentionDuration`, default 30 days) are themselves eventually cleaned up by `VACUUM`-adjacent log cleanup, independent of data file retention — meaning very old time-travel versions can become unreadable even if the underlying data files still physically exist, because you can't replay a log you don't have.

---

## 5. CREATE TABLE — Managed vs. External

### 5.1 Managed tables
```sql
CREATE TABLE sales.orders (
  order_id BIGINT,
  customer_id BIGINT,
  order_ts TIMESTAMP,
  amount DECIMAL(10,2)
)
USING DELTA;
```
- Databricks (via Unity Catalog / Hive metastore) **owns the data location** — it lives under the catalog/schema's managed storage root.
- `DROP TABLE` deletes **both metadata AND underlying data files**.
- You don't (and shouldn't) specify `LOCATION`.

### 5.2 External tables
```sql
CREATE TABLE sales.orders_ext (
  order_id BIGINT,
  customer_id BIGINT,
  order_ts TIMESTAMP,
  amount DECIMAL(10,2)
)
USING DELTA
LOCATION 's3://my-bucket/raw/orders/';   -- or abfss://, or a local path in dev
```
- You specify `LOCATION` explicitly.
- `DROP TABLE` deletes **only the metastore entry** — the data files remain untouched at that location.
- Common pattern: bronze/raw zones as external tables (data owned by an upstream system / shared across workspaces), gold/curated marts as managed tables.

### 5.3 PySpark equivalents
```python
# Managed (no path) — writes to default warehouse location, registers in metastore
df.write.format("delta").saveAsTable("sales.orders")

# External — path-based write, then optionally register
df.write.format("delta").save("/mnt/data/orders")           # path-based, unmanaged/no metastore entry at all
spark.sql("""
  CREATE TABLE sales.orders_ext USING DELTA LOCATION '/mnt/data/orders'
""")  # now it's a registered external table pointing at existing data
```

### 5.4 Local PySpark nuance
Without Unity Catalog / a Hive metastore configured, `saveAsTable` in local mode still works — it uses Spark's embedded **Derby-based local metastore** (creates a `spark-warehouse/` and `metastore_db/` folder in your working directory). This is functionally "managed table" behavior but is *not* the same governance layer as Unity Catalog on Databricks. For most local learning, prefer **path-based reads/writes** (`.load(path)` / `.save(path)`) since that's format-agnostic and avoids metastore quirks; use `saveAsTable` when specifically practicing catalog semantics.

### 5.5 Edge cases — CREATE TABLE
- **`CREATE TABLE ... USING DELTA` with no location and no data** creates an *empty* table — schema is fixed at creation but can later evolve (see D2.2).
- **`CREATE TABLE IF NOT EXISTS` pointing at a LOCATION that already has Delta data but different declared schema** → Databricks will generally **use the existing data's schema** if the location already contains a valid `_delta_log` (it's registering, not creating) — mismatched explicit column definitions vs. existing log can raise an analysis exception. Always prefer `CREATE TABLE ... LOCATION ...` without redeclaring columns when the data already exists (let Delta infer from the log).
- **Dropping a managed table you meant to treat as external** is a classic costly mistake — always confirm managed vs. external before `DROP TABLE` in production.
- **CTAS (`CREATE TABLE ... AS SELECT`)** works with Delta and is fully atomic — either the whole table + log is created or nothing is (no partial table on failure).
- **Unity Catalog three-level namespace** (`catalog.schema.table`) vs. legacy two-level (`schema.table` / `hive_metastore.schema.table`) — Free Edition uses Unity Catalog by default, so `CREATE TABLE main.default.orders` style naming is the modern standard; always qualify with catalog in real projects even if `USE CATALOG` sets a default.

---

## 6. `DESCRIBE HISTORY`

```sql
DESCRIBE HISTORY sales.orders;
-- or
DESCRIBE HISTORY delta.`/tmp/delta/users`;
```
```python
from delta.tables import DeltaTable
dt = DeltaTable.forPath(spark, "/tmp/delta/users")
dt.history().show(truncate=False)
dt.history(5)   # last 5 operations only
```

Returns one row per commit (i.e., per log JSON file), with columns including:
`version`, `timestamp`, `userId`, `userName`, `operation` (e.g., `WRITE`, `MERGE`, `DELETE`, `OPTIMIZE`, `VACUUM START/END`), `operationParameters`, `job`, `notebook`, `clusterId`, `readVersion`, `isolationLevel`, `isBlindAppend`, `operationMetrics` (e.g., `numOutputRows`, `numTargetRowsUpdated` for MERGE).

This is your **audit trail** — directly maps to what you'd otherwise build manually with ADF pipeline run history / activity logs.

### Edge cases
- `operationMetrics` keys **differ per operation type** — a `MERGE`'s metrics (`numTargetRowsInserted`, `numTargetRowsUpdated`, `numTargetRowsDeleted`) look nothing like an `OPTIMIZE`'s (`numFilesAdded`, `numFilesRemoved`). Don't assume a fixed schema across rows — always inspect for the operation you care about.
- History is only as long as the retained log — after log cleanup (default 30-day retention, see §4.6), old `DESCRIBE HISTORY` rows disappear even though `VERSION AS OF` for very old versions may already be unreadable for the same reason.
- `isBlindAppend = true` means the write didn't read any existing data first (pure append) — relevant for understanding potential conflict behavior.

---

## 7. `CONVERT TO DELTA`

Converts an existing Parquet (or Iceberg, in newer Delta versions) table/directory into Delta **in place**, by scanning existing files and generating the initial `_delta_log` (version 0) that references them — no data is rewritten.

```sql
CONVERT TO DELTA parquet.`/tmp/raw/legacy_orders`;

-- with partitioning info (required if the directory is partitioned — Delta can't always infer Hive-style partitioning safely)
CONVERT TO DELTA parquet.`/tmp/raw/legacy_orders`
PARTITIONED BY (order_date DATE);

-- converting a registered Parquet table already in the metastore
CONVERT TO DELTA my_schema.legacy_orders_parquet;
```
```python
from delta.tables import DeltaTable
DeltaTable.convertToDelta(spark, "parquet.`/tmp/raw/legacy_orders`")
```

### Why it matters
Classic migration pattern: you inherit a legacy Parquet-based lake (or output from an ADF pipeline landing raw Parquet) and want Delta's ACID/time-travel/MERGE without a costly full rewrite.

### Edge cases
- **Must specify `PARTITIONED BY`** if the source is partitioned — Delta does not reliably auto-discover Hive partition columns during conversion in all cases; omitting this when partitions exist can produce a Delta table that doesn't know about its own partitioning.
- **Schema is inferred from the Parquet files themselves** at conversion time — if files have inconsistent schemas (schema drift across files, common in long-lived unmanaged Parquet lakes), conversion can fail or produce a wider/merged schema depending on settings; validate schema consistency first.
- **CSV/JSON cannot be directly converted** — only Parquet (and Iceberg) sources are supported; a CSV lake must first be rewritten as Parquet or read+rewritten as Delta directly (`spark.read.csv(...).write.format("delta").save(...)`, which is a full rewrite, not a lightweight conversion).
- **The operation is NOT free** — it still must `LIST` and read footer metadata for every file to build the initial commit's `add` actions and stats; on huge legacy tables this can be slow even though data isn't rewritten.
- **After conversion**, old Parquet-format jobs reading the same path directly (not through Delta) will now see extra `_delta_log` directory and behave fine (Parquet readers ignore unknown subdirectories), but they won't get ACID guarantees unless updated to read via `format("delta")`.

---

## 8. Summary — what to remember for the exam

- Delta = Parquet + `_delta_log`. The log is the single source of truth for "what files are the table right now."
- ACID achieved via **optimistic concurrency control**: write files first, then atomically claim the next version number in the log; conflicts trigger retry or failure.
- Checkpoints (every 10 commits by default) = materialized snapshots so readers don't replay the entire log.
- Managed tables: Databricks owns storage, `DROP` deletes data. External tables: you own storage via `LOCATION`, `DROP` only removes metadata.
- `DESCRIBE HISTORY` = audit log of every commit, with operation-specific metrics.
- `CONVERT TO DELTA` = in-place upgrade of Parquet → Delta by generating the initial log without rewriting data; partitioning must usually be declared explicitly.

**Next file:** `D2_02_Schema_Management.md` — schema enforcement, `mergeSchema` evolution, generated columns, constraints, table properties.
