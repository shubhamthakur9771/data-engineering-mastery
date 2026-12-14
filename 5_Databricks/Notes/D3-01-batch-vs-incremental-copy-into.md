# D3.1 — Batch vs Incremental Ingestion & `COPY INTO`

> Domain: **Data Ingestion and Loading** (21% of Databricks Certified Data Engineer Associate exam — the single biggest domain)
> Audience: PySpark + Azure Data Factory (ADF) background, targeting 2-yr Data Engineer depth + DE Associate/Professional exam readiness.

---

## 1. Batch vs Incremental Ingestion

### 1.1 What it is

| Concept | Definition |
|---|---|
| **Batch ingestion** | You load a *fixed, bounded* set of data in one shot — "process everything in this folder/table right now." Once it's done, it's done. Running it again re-reads/re-processes the same data unless you build your own bookkeeping. |
| **Incremental ingestion** | You load only the *new/changed* data since the last run. The system remembers "where it left off" (a checkpoint, a watermark, a high-water-mark column) so re-running the job only picks up the delta. |

Think of it like ADF:
- Batch = a **Copy Activity** with a static source query, run manually or on a schedule, no watermark logic.
- Incremental = a **Copy Activity with a watermark/tumbling window trigger**, or a **Mapping Data Flow with change tracking**.

In Databricks, this same duality maps to:

| Pattern | Batch tool | Incremental tool |
|---|---|---|
| File-based ingestion | `COPY INTO` (can also behave incrementally!) | **Auto Loader** (`cloudFiles`) |
| Table-to-table (CDC) | Full `INSERT OVERWRITE` / full read | **Delta Change Data Feed (CDF)**, MERGE |
| SaaS/DB source | One-off `pd.read_sql` / JDBC read | **Lakeflow Connect** managed connectors |

### 1.2 Why it matters

- **Cost**: Re-scanning a whole data lake every day (batch, naively) is expensive and slow as data grows. Incremental keeps job runtime roughly constant.
- **Idempotency**: Batch jobs re-run risk duplicate data unless you truncate-and-load or overwrite. Incremental systems are designed so re-running a failed run is *safe*.
- **Latency**: Incremental enables near-real-time / streaming-like pipelines without full reprocessing.
- **Exam angle**: You'll be given a scenario ("new files land daily in cloud storage, thousands of files, schema might change") and asked to pick the tool. 90% of the time the "right" answer for continuously arriving files is **Auto Loader**, and for a one-time or scheduled/known-file-list load it's **COPY INTO**.

### 1.3 Where else this concept shows up

- Structured Streaming (`readStream`) in plain PySpark — the general Spark mechanism incremental ingestion is built on.
- Delta Lake's transaction log (`_delta_log`) — enables Databricks to know exactly which files were already committed, which underpins both `COPY INTO` idempotency and Auto Loader.
- ADF equivalent: **Incremental copy pattern using watermark tables** — conceptually identical goal, different implementation.

### 1.4 Edge cases / gotchas

- Batch ingestion **without** dedup logic + a scheduled re-run = **duplicate rows**. This is the #1 real-world mistake juniors make.
- "Incremental" doesn't automatically mean "streaming." `COPY INTO` is incremental (it skips already-loaded files) but it is still a **batch/triggered** job, not a continuously running stream.
- Incremental ingestion needs a **reliable ordering/uniqueness signal** — file path, file modification time, or a source watermark column. If files get *overwritten in place* (same name, new content), file-based incremental tools (COPY INTO, Auto Loader) will **not** pick up the change by default — they track by file path, not content hash.

---

## 2. `COPY INTO` — Deep Dive

### 2.1 What it is

`COPY INTO` is a **SQL command** (also callable from PySpark via `spark.sql(...)`) that idempotently loads new files from a location (cloud storage path, Volume, or external location) into a Delta table. It is Databricks' recommended tool for:
- One-time bulk loads
- Scheduled batch loads where the number of new files per run is **moderate** (up to thousands, not millions)
- Simple ingestion where you don't need complex schema evolution automation or file-notification-based low latency

### 2.2 Full syntax breakdown

```sql
COPY INTO target_catalog.target_schema.target_table
FROM (
  SELECT *
  FROM 's3://my-bucket/landing/orders/'         -- or abfss://..., or a Volume path
)
FILEFORMAT = JSON                                -- CSV, JSON, AVRO, PARQUET, ORC, TEXT, BINARYFILE
PATTERN = 'orders_*.json'                        -- optional glob filter
FORMAT_OPTIONS (
  'mergeSchema' = 'true',
  'multiLine'   = 'true'
)
COPY_OPTIONS (
  'mergeSchema' = 'true',
  'force'       = 'false'                        -- default; keeps idempotency
);
```

PySpark equivalent (you always call it via SQL, even from PySpark):
```python
spark.sql("""
COPY INTO main.bronze.orders
FROM 's3://my-bucket/landing/orders/'
FILEFORMAT = JSON
FORMAT_OPTIONS ('mergeSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
""")
```

### 2.3 Key clauses explained (what/why)

| Clause | What | Why / when |
|---|---|---|
| `FROM (SELECT ... )` | Lets you do light transformation (column selection, casting, adding literal columns like `_source_file`) *during* the copy | Common bronze pattern: add `input_file_name()`, `current_timestamp()` as metadata columns |
| `FILEFORMAT` | Source file type | Must match actual files; CSV/JSON most common at bronze |
| `PATTERN` | Glob to restrict which files in the path are considered | Avoids scanning unrelated files in a shared landing folder |
| `FORMAT_OPTIONS` | Same options you'd pass to `spark.read.format(...).option(...)` (header, delimiter, multiLine, inferSchema, etc.) | Controls parsing behavior |
| `COPY_OPTIONS.mergeSchema` | Whether new columns in source files are allowed to be added to the target table automatically | Schema drift handling (batch-side version of Auto Loader's schema evolution) |
| `COPY_OPTIONS.force` | `true` = **re-load files even if already loaded before** (breaks idempotency intentionally) | Used for backfills/reprocessing after fixing a bug |

### 2.4 Idempotency — the core exam concept

**How it works internally:** Every table loaded via `COPY INTO` has its own ingestion metadata stored in the Delta transaction log (`_delta_log`), tracking which **source files** (by path + metadata) have already been successfully committed to that table. On each `COPY INTO` run:

1. Databricks lists files at the source path (optionally filtered by `PATTERN`).
2. It **diffs** that list against files already recorded as loaded.
3. Only **new** files are read, transformed, and appended.
4. Already-loaded files are silently skipped — **even if you run the exact same `COPY INTO` statement 100 times**, rows are not duplicated.

This is why `COPY INTO` is described as **idempotent and re-runnable**: safe to put in a retry loop, an Azure-Data-Factory-triggered notebook activity, or a Databricks Job with automatic retries — no dedup logic needed by you.

> **ADF parallel**: this is conceptually like an ADF watermark-based incremental copy, except Databricks manages the "watermark" (which files were seen) automatically via the Delta log — you don't maintain a separate watermark table yourself.

### 2.5 When to use `COPY INTO` vs Auto Loader (exam decision table)

| Scenario | Use |
|---|---|
| A few thousand files, arriving in **batches/bursts** on a **schedule** (e.g., hourly Databricks Job) | `COPY INTO` |
| Millions of files, or a **continuous trickle** of files, low-latency requirement | **Auto Loader** |
| You want **near-real-time file notification** (event-driven) rather than periodic listing | **Auto Loader** with file notification mode |
| Simple, ad hoc, one-time historical backfill of a known folder | `COPY INTO` (with `force=true` if you must re-load) |
| You need built-in, automatic, robust **schema evolution tracking** and a **rescued data column** | **Auto Loader** (COPY INTO has only basic `mergeSchema`, no rescued-data column) |
| You're listing a directory with **millions of files** repeatedly on every batch run | Avoid `COPY INTO` — directory listing cost balloons; Auto Loader's checkpoint-based incremental listing (or file notification) scales far better |

### 2.6 Edge cases (exam favorites)

- `COPY INTO` performs a **fresh file listing** of the source directory on every run by default. If the directory has **millions of objects**, this listing operation itself becomes slow/expensive over time — this is the classic sign to migrate to **Auto Loader**, which incrementally tracks new files instead of re-listing everything.
- If you need to **reprocess** a file (e.g., a corrupted load), the default idempotency will **block** it. You must use `COPY_OPTIONS ('force' = 'true')` — but this reprocesses **all matched files again**, not just the broken one, so scope it tightly with `PATTERN`.
- Schema evolution via `COPY_OPTIONS ('mergeSchema'='true')` **adds new columns** but does **not** handle type changes gracefully (e.g., a column that was INT and becomes STRING) — this can error out or require manual `ALTER TABLE`.
- `COPY INTO` does **not** have an equivalent to Auto Loader's `_rescued_data` column — malformed/mismatched rows depend on your chosen file format's own error handling (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST` for CSV/JSON via `FORMAT_OPTIONS`).
- If the **target table doesn't exist yet**, `COPY INTO` **can auto-create it** by inferring schema from the source files on first run — useful for quick bronze bootstrapping, but risky in production because it removes your control over column types/naming (best practice: pre-create the table with an explicit `CREATE TABLE` DDL).
- Running `COPY INTO` concurrently from two jobs against the same target table can hit **write conflicts** (Delta's optimistic concurrency control) — design your orchestration (Databricks Jobs / ADF) so only one instance targets a table at a time.

### 2.7 Free Edition note

`COPY INTO` works fully on Databricks Free Edition against Unity-Catalog-enabled Volumes or supported cloud storage. For 100% local practice (no cloud account), you can **simulate** the pattern in plain PySpark + Jupyter using a "poor-man's idempotency" check, since `COPY INTO` itself is a Databricks-runtime-only SQL command not available in open-source PySpark:

```python
# Local PySpark simulation of COPY INTO idempotency concept
import os, json

processed_log = "processed_files.json"
processed = set(json.load(open(processed_log))) if os.path.exists(processed_log) else set()

landing_dir = "data/landing/orders"
new_files = [f for f in os.listdir(landing_dir) if f not in processed]

if new_files:
    df = spark.read.json([os.path.join(landing_dir, f) for f in new_files])
    df.write.format("delta").mode("append").save("data/bronze/orders")
    processed.update(new_files)
    json.dump(list(processed), open(processed_log, "w"))
else:
    print("No new files — idempotent no-op, just like COPY INTO")
```

This won't be tested syntactically (local PySpark doesn't have `COPY INTO`), but understanding *why* it behaves this way is exactly what the exam tests conceptually.

---

**Next file:** `D3-02-autoloader-schema-evolution.md` — Auto Loader, `cloudFiles`, schema inference/evolution, file notification vs directory listing, checkpointing, rescued data column.
