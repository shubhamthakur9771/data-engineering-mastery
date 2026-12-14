# Delta Lake & Delta Live Tables: Revision Notes
## Part 3 of 4: Optimization, Schema Handling, MERGE, Change Data Feed, UniForm & Structured Streaming

> **Where we are:** Parts 1–2 gave you the foundations, table creation, the Delta log, deletion vectors, time travel, VACUUM and cloning. This part covers the topics interviewers love most: **performance tuning and schema handling**, plus the advanced features (MERGE, CDF, UniForm, streaming).

---

# A. OPTIMIZATION

## 1. The "small file problem"

Big-data frameworks (Delta Lake, Spark) are designed for **big files**. But when you ingest and process data **frequently** (say, a notebook that runs every 20–30 seconds), each run writes a **small** file. After a while your folder has *hundreds or thousands of tiny Parquet files*, and query performance drops.

This problem has two famous names, both likely to appear in interviews:
- **"Too many files"**
- **"Small file problem"**

**Rule of thumb:** it is always **faster to read fewer, bigger files** than many small ones.

## 2. `OPTIMIZE`: compaction (coalescing)

`OPTIMIZE` **coalesces** many small files into fewer, bigger, optimal-size files.

Picture four files, each holding two records:

```
File1: 1,3   File2: 5,4   File3: 2,6   File4: 8,7
        ↓  OPTIMIZE (coalesce)
FileA: 1,3,5,4        FileB: 2,6,8,7
```

- Delta decides the optimal size by itself (roughly **~1 GB** per file). In real life, four 1 MB files simply become **one** file. The two-file example above is just for illustration.
- It **tombstones** the old small files and writes the new compacted file; the log records *remove, remove, remove, add*.
- Old files are not physically deleted until `VACUUM`.

```sql
OPTIMIZE delta_catalog.raw.ext_table;
-- or on a path
OPTIMIZE delta.`/Volumes/delta_lake/default/delta_volume/optimization`;
```

**Lab observations:**
- Write the same data three times with **`mode("overwrite")`**: you still only get **3 files**, *and* OPTIMIZE seems to do nothing. Why? **Overwrite replaces the data, so there is nothing to coalesce.** Coalescing only matters when many files *accumulate* (e.g. **append** mode).
- Switch to **`append`**, write several times, run `OPTIMIZE`: you now see a new combined file (e.g. 4 old files + 1 new compacted file). `DESCRIBE HISTORY` shows the `OPTIMIZE` version.
- Benefit: the engine reads fewer files, so better query performance and readability. (Note: Delta with deletion vectors also runs this kind of compaction *automatically* after DML; Part 2 §7.4.)

## 3. Z-ORDER BY: data skipping

`OPTIMIZE` merges files; **Z-ordering** goes one step further: while creating those bigger files it **co-locates similar data** (it *sorts* data by the chosen column across the files) and **collects column statistics** (min and max of each column per file).

Example:

```
File A: ID range min=1  max=10      File B: ID range min=11 max=20
Query: SELECT * FROM t WHERE ID = 5
```

- **Without** Z-order/column stats: the engine must look inside *both* files to find ID=5.
- **With** Z-order: it checks the stats, sees ID 5 can only be in File A, and **skips File B entirely**. This is **data skipping**. *(Interview keyword!)*

Syntax (always together with OPTIMIZE):

```sql
OPTIMIZE delta_catalog.raw.ext_table ZORDER BY (id);
-- on a path:
OPTIMIZE delta.`<path>` ZORDER BY (customer_id);
```

- If you get an error about quotes: you used single quotes *and* backticks together. Use backticks around the path only.
- Delta **collects min/max stats automatically** when data is written and uses data skipping automatically; Z-order improves *how effective* it is by laying out the data well ("effectiveness depends on the layout of your data").
- On tiny demo data you will see almost no difference in timing. The benefit shows with millions of records and hundreds of files.
- You can restrict Z-ordering to a subset of the data (e.g. only recent partitions).

## 4. Liquid clustering (the modern replacement)

### 4.1 What was wrong with partitioning?
Traditionally engineers **partitioned** tables (folders by `year`, `month`, e.g. a folder for 2024 and another for 2025). Partitioning is hard to get right and can create the **small-file problem** itself, so you'd then combine it with OPTIMIZE and Z-order.

### 4.2 Liquid clustering
Delta/Databricks now say: **don't create partitions; use liquid clustering.** You choose the column(s); Delta takes care of the rest.

- It creates **clusters** of similar values (e.g. one cluster holds IDs 1–10, another 1,001–1,003…).
- Clusters are **dynamic/evolving**: they adapt to **query behaviour**. If you often filter on certain values/columns, it co-locates that data into clusters so those queries return faster.
- You never specify `PARTITIONED BY`, and (as per the lesson) **partitions are no longer needed**, which is why they aren't taught as part of modern Delta.
- Reported to be much faster than Z-order + OPTIMIZE (the lesson quotes ~50–60% faster, as claimed in the docs).
- Databricks recommends liquid clustering for **all new tables** (including streaming tables).

### 4.3 Syntax

```sql
-- On creation
CREATE TABLE delta_catalog.raw.liquid_table (
  id INT, amount DOUBLE, name STRING
)
USING DELTA
CLUSTER BY (id)
LOCATION 'abfss://raw@account.dfs.core.windows.net/liquid_table';

-- On an existing table (newer versions allow this; earlier you had to create a new table)
ALTER TABLE delta_lake.default.clone_table CLUSTER BY (customer_id);

-- Let Databricks choose the columns
ALTER TABLE delta_lake.default.clone_table CLUSTER BY AUTO;
```

(Common error in the lab: forgetting `abfss://` in the location path.)

### 4.4 Rules/tips for choosing clustering columns
- Pick **high-cardinality** columns (where partitioning wouldn't perform well).
- If you're not sure, use **`CLUSTER BY AUTO`**.
- Delta collects statistics on the **first 32 columns** by default, so keep your clustering columns **within the first 32 columns of the table** (in order).
- The lesson mentioned you can cluster on "around 8–10 columns" from memory. ⚠️ Treat that number with caution: the current Databricks docs allow only a **small number of clustering keys (about 4)**. Check the docs for your runtime.
- Once liquid clustering is enabled, writing data (via DataFrames etc.) **doesn't create partitions**; Databricks handles the dynamic clusters.

### 4.5 Quick comparison

| Technique | What it does | Notes |
|---|---|---|
| `OPTIMIZE` | Compacts small files into bigger ones | Fixes the small file problem |
| `OPTIMIZE … ZORDER BY` | Compaction + sorts/co-locates data + column stats | Enables **data skipping** |
| **Liquid clustering** (`CLUSTER BY`) | Dynamic clusters replacing partitions & Z-order | Adapts to query patterns; modern recommended way |

---

# B. SCHEMA HANDLING

In big data you can't assume "this is our source, this is our schema, and it stays the same forever": sources **change**. So you must know how to handle that.

## 5. Schema on write vs schema on read

- **Delta Lake = schema on write.** When writing, Delta checks the incoming data against the table's schema (stored in the Delta log). The schema is "fixed" in the log.
- **Plain data lake files = schema on read.** Data is written without checking and you get errors later when files with different schemas collide.

## 6. Schema enforcement

Scenario: your destination has columns `id, amount, product_id`. Tomorrow the source sends an extra column `customer_id`.

> Delta says **"get lost"**: *schema mismatch detected, I don't allow this data.* This is **schema enforcement**.

Why it's useful: your downstream pipelines (and the warehouse) expect an exact schema; a surprise column could break them.

Lab: DataFrame with 3 columns written to a Delta folder; then a DataFrame with a 4th ("suspicious") column written in append mode → **error: schema mismatch**.

## 7. Schema evolution (`mergeSchema`)

When the new column is **expected** and you want to allow it:

```python
(df_new.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save(path))
```

- The write now succeeds and the table schema is **updated** (the log records it).
- **Old rows get `NULL`** for the new column (it didn't exist then); new rows have values.
- If the source changes *again*, use `mergeSchema` again. The schema is "fixed" in each version until you evolve it.
- Without Delta this would be nearly impossible; with Delta it's one option.

## 8. Overwriting data with a different schema: `overwriteSchema`

Overwriting a folder with data of the **same schema** works instantly. But if the new data has **different columns** and you use `mode("overwrite")`, you get a **schema mismatch error**. Why? Your *data* is in the Parquet files but your *schema* is in the Delta log, so **you must explicitly tell Delta to overwrite the schema as well**:

```python
(df.write
   .format("delta")
   .mode("overwrite")
   .option("overwriteSchema", "true")
   .save(path))
```

Afterwards, querying the folder shows only the new data and new schema; the old data is gone from the current version.

## 9. Explicit schema updates (ALTER TABLE) are metadata-only

You can change schema deliberately with `ALTER TABLE`. Important insight: **these are DDL commands, not DML. They change the *Delta log (metadata)*, not the Parquet files.**

```sql
-- Add a column
ALTER TABLE delta_catalog.raw.ext_table_dml ADD COLUMN flag STRING;

-- Add a column in a specific position
ALTER TABLE delta_catalog.raw.ext_table_dml ADD COLUMN new_col STRING AFTER id;

-- Reorder an existing column
ALTER TABLE delta_catalog.raw.ext_table_dml ALTER COLUMN new_col AFTER flag;

-- Rename a column (needs column mapping, see below)
ALTER TABLE delta_catalog.raw.ext_table_dml RENAME COLUMN new_col TO new_flag;
```

Proof: after adding a column, **no new Parquet file is created** (the last file's timestamp is unchanged). If you download an old Parquet file and open it in a viewer, **the new column isn't there**. It lives only in the log's `metaData` action. Existing rows show `NULL` for the new column.

### 9.1 Renaming needs column mapping

Renaming first throws: *"column rename is not supported… please enable column mapping."* Fix:

```sql
ALTER TABLE <table> SET TBLPROPERTIES (
  'delta.minReaderVersion' = '2',
  'delta.minWriterVersion' = '5',
  'delta.columnMapping.mode' = 'name'
);
```

(Use the "Diagnose error" button to get this snippet.) **Why is it needed?** Since Parquet files aren't rewritten, the Delta log must **map** the new logical column name to the column's name inside the old files:

- Log's schema (logical name): `customer_name`
- File's **physical name**: `name`

Readers use that mapping, so `name` in the old Parquet files is seen as `customer_name`. Result: renaming doesn't rewrite any data → **saves cost, resources and boosts performance**. (You'll see the mapping in the latest JSON log: `delta.columnMapping.physicalName` etc.)

### 9.2 `REORG`: making file-level schema match the log

Since these changes are only in the log, the Parquet files and the log can disagree. If you want to **apply those changes to the files too** (so everything is aligned), run:

```sql
REORG TABLE delta_catalog.raw.ext_table_dml APPLY (PURGE);
```
- It rewrites the files to impose the changes at file level and **purges unwanted data** (e.g. tombstoned files/rows marked for removal).

---

# C. MERGE (UPSERT)

## 10. Why upsert?

Inserting new batches blindly creates **duplicates** for keys that already exist. In silver/gold layers and in **SCD Type 1** dimensions, you must not have duplicates. **Upsert = Update + Insert**, also known as the **MERGE** command:

> *If the key exists → update it. If it doesn't → insert it.*

PySpark's write modes are `append`, `overwrite`, `error`, `ignore`: **no upsert mode**, so we use `MERGE`.

Example: destination has IDs 1…8. New batch contains `1 (xyz)`, `9`, `10`.
- With **insert** → duplicate for ID 1.
- With **merge** → ID 1 is updated, 9 and 10 are inserted.

## 11. MERGE with the Delta API (preferred in the lesson)

```python
from delta.tables import DeltaTable

# Target (no table needed, can be a path)
dlt_obj = DeltaTable.forPath(spark, "/Volumes/.../dml_sync")

# New batch (source DataFrame)
df_src = spark.createDataFrame([(1,'xyz'),(9,'zz'),(10,'e')], ['customer_id','name'])

(dlt_obj.alias("trg")
    .merge(df_src.alias("src"), "trg.customer_id = src.customer_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())
```

- **Why the Delta API?** With the SQL `MERGE` you must create a **temporary view** on top of your DataFrame first. With the Delta API you pass the DataFrame directly, so it's more flexible.
- `alias` improves readability (`trg` = target, `src` = source).
- Merge condition: the join key(s).
- `whenMatchedUpdateAll`: update all columns if the key matches. `whenNotMatchedInsertAll`: insert if no match.
- Result: no duplicates for ID 1; its value is the updated one; 9 and 10 added.
- `DESCRIBE HISTORY` shows the **MERGE** operation as a version (and automatic OPTIMIZE versions when deletion vectors are on).
- **Undo a merge** with time travel: `RESTORE … TO VERSION AS OF <before merge>`; then IDs 9, 10 vanish and ID 1 has its old name back.

---

# D. CHANGE DATA FEED (CDF)

## 12. What and why

Normally we only worry about **incremental (new) data**. CDF lets you also track **what changed**: row-level changes: **inserts, updates, deletes**.

- It's the Delta Lake equivalent of **Change Data Capture (CDC)** / **Change Tracking** in SQL Server (change tracking = lightweight CDC).
- You can read changes in **batch** (`spark.read`) *and* **streaming** (`spark.readStream`).
- Use cases: **silver and gold tables** (process only changed rows after the initial merge/update/delete, ignoring unchanged "stale" data); **audit trail** tables for critical tables.

## 13. Enable it

On an existing table:

```sql
ALTER TABLE delta_lake.default.clone_table
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

On a new table: include the same property in `TBLPROPERTIES` in the `CREATE TABLE`.

## 14. Read the changes

```sql
SELECT * FROM table_changes('delta_lake.default.clone_table', 1);        -- from version 1 onwards
SELECT * FROM table_changes('delta_lake.default.clone_table', 1, 3);     -- version 1 to 3
```

Lab: enabled CDF at version 1, inserted a row (ID 10), updated it, deleted ID 3, then queried changes:

| Commit version | What you see |
|---|---|
| 2 | the insert |
| 3 (two rows) | the update → shown as **pre-image** (before update) and **post-image** (after update), your choice which to use |
| 4 | the delete |

Extra columns tell you the change type and commit version/timestamp (e.g. `insert`, `update_preimage`, `update_postimage`, `delete`).

**Key rules:**
- You can only get changes **from the version where CDF was enabled**. Asking from version 0 (before enabling) **throws an error**.
- Use `DESCRIBE HISTORY` to know the version where you enabled it.
- With an end version (e.g. 1 to 3) you won't see later changes (e.g. the delete in version 4).

---

# E. UNIFORM (UNIVERSAL FORMAT)

## 15. The problem

You write everything in Delta format, but your organisation also uses **Iceberg and/or Hudi clients/engines**. Normally you'd have to migrate or keep multiple copies of the data (one in Delta, one in Iceberg…).

## 16. The solution: UniForm

> **Delta Universal Format (UniForm) lets you read Delta tables with Iceberg and Hudi clients**, no migration, no duplicate data.

**How:** Delta, Iceberg and Hudi tables all consist of **Parquet data files**. The only difference is the **metadata/transaction log**. Delta creates `_delta_log`; Iceberg creates a `metadata` folder (manifest/metadata JSON); Hudi has its own log. UniForm **writes the same Parquet data once and generates the Iceberg (and Hudi) metadata *asynchronously*** (in parallel, not waiting for each other).

```
table_folder/
├── <Parquet data files>   ← single copy of the data
├── _delta_log/            ← Delta metadata
└── metadata/              ← Iceberg metadata (e.g. 00000-...metadata.json)
```

So now **any engine, Delta, Iceberg or Hudi, can query the same table.**

**Requirements/notes:**
- Needs **reader version 2 & writer version 7**.
- **Iceberg support: generally available. Hudi: preview** → start with Iceberg.
- Delta 3.3+ lets you enable/upgrade UniForm Iceberg (e.g. compat v2) on existing tables. (3.3 was followed directly by 4.0.)

**Enabling (example):**

```sql
CREATE TABLE delta_lake.default.uni_table (...)
TBLPROPERTIES (
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
);
```
(Run it as a SQL cell. After inserting data, the table folder holds Parquet + `_delta_log` + `metadata`.)

**Verify:** Catalog → table → *Details*: you'll see **Universal format enabled: iceberg** and the Iceberg metadata location (managed by Databricks in the Free Edition).

---

# F. STRUCTURED STREAMING WITH DELTA

## 17. Concept

**Streaming = continuous flow of data.** With Delta tables it's very simple because Delta automates the hard parts.

Picture: a **source** Delta table and a **destination** table. Instead of manually running the flow each time new data lands (after 5 minutes, after an hour…), you create a **stream** that triggers automatically whenever new data appears.

**How does it pick only the *new* data every time?** → the **checkpoint location**. When a stream writes to the destination, it also writes its **state** (what has been processed; which source version/files it has already read) into a checkpoint folder. On the next run it reads the checkpoint, sees what's already processed, and picks only the new data, then updates the checkpoint. (Managing this by hand used to be chaos; Delta/Spark automates it. You just provide the checkpoint location.)

## 18. Hands-on

```python
# Source = a normal Delta table (landing/stream_source); destination = stream_sync
df = spark.readStream.table("delta_catalog.raw.stream_source")     # readStream, not read

(df.writeStream
   .format("delta")
   .option("checkpointLocation",
           "abfss://raw@account.dfs.core.windows.net/stream_sync/checkpoint")
   .trigger(processingTime="10 seconds")
   .start("abfss://raw@account.dfs.core.windows.net/stream_sync/data"))
```

Pieces:
- **`readStream.table(...)`** instead of `read`: because it's a streaming read.
- **Lazy evaluation:** defining `df` does nothing until an *action*: either `display(df)` or writing the stream (`writeStream … start`).
- **`checkpointLocation`**: required; keep it in a folder like `.../checkpoint`.
- **`trigger(processingTime="10 seconds")`**: how often it checks the source: every 10 seconds, picks up new data if any; if none, does nothing.
- **`.start(path)`**: starts the query.
- When running, the notebook shows **live graphs** (processing rate fluctuating) and "stream initializing…".

**Verify the output** (no table on it, so query by path):

```sql
SELECT * FROM delta.`abfss://raw@account.dfs.core.windows.net/stream_sync/data`;
```

### 18.1 Exactly-once (idempotent): interview keyword

- First run: the source had 3 records → destination gets 3.
- Insert 3 *different* records (4, 5, 6) into the source: the stream picks only those → destination has **6** records. The earlier 1, 2, 3 are **not re-read**.
- Even though the stream keeps running and checking, **each record is processed exactly once**: "**exactly-once semantics / idempotency**." *Interview: "What do you mean by exactly once, and why is it important?"* → no duplicates and no lost data, whether you load in batches or streaming.

### 18.2 Stop your streams

A running streaming query keeps the cluster busy and **clusters are expensive**. When done, click **Interrupt/Cancel** on the cell (or stop the query). Once stopped, new source inserts (7, 8, 9) don't flow to the destination ("last updated 2 minutes ago, query stopped") until you restart it, at which point it picks up where the checkpoint left off.

---

## 19. Part 3 in one page

- **Small file problem** (too many files) → **OPTIMIZE** (coalesce; ~1 GB files; useless after overwrite, matters after many appends).
- **Z-ORDER BY** → co-locate/sort + column stats (min/max) → **data skipping**.
- **Liquid clustering** (`CLUSTER BY` / `CLUSTER BY AUTO`) → replaces partitioning and Z-order; dynamic; high-cardinality columns; keep keys in the first 32 columns; can be added to existing tables.
- **Schema on write.** Enforcement blocks mismatches; **`mergeSchema=true`** evolves (old rows → NULL); **`overwriteSchema=true`** needed when overwriting with a new schema.
- **ALTER TABLE** add/reorder/rename columns are **metadata-only** (log, not Parquet). Rename needs **column mapping** (reader 2, writer 5, mode `name`). **REORG … APPLY (PURGE)** pushes changes into files.
- **MERGE (upsert)** with `DeltaTable.forPath(...).alias(...).merge(...).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()`. Undo with RESTORE.
- **CDF**: `delta.enableChangeDataFeed = true`; `table_changes(table, start[, end])`; pre/post-image; only from the enabling version.
- **UniForm**: one Parquet copy + Delta, Iceberg (GA), Hudi (preview) metadata generated asynchronously; reader 2 / writer 7.
- **Structured streaming**: `readStream` → `writeStream` with `checkpointLocation` and `trigger`; **exactly-once**; stop streams to save cost.

### Likely interview questions from this part
1. What is the small file problem and how does Delta solve it?
2. Difference between OPTIMIZE, Z-order and liquid clustering? What is data skipping?
3. Why does OPTIMIZE seem to do nothing after an overwrite?
4. Why is liquid clustering preferred over partitioning?
5. Schema enforcement vs schema evolution: how do you enable evolution?
6. Why does overwriting with a new schema fail, and what's the fix?
7. Where is the schema stored: in the Parquet files or the log? How can a column rename avoid rewriting files? *(Column mapping: logical vs physical names.)*
8. How do you do an upsert in Delta? Why can't you use a write mode?
9. What is Change Data Feed, how is it different from time travel, and from which version can you read it?
10. What is UniForm and which formats does it support?
11. What is a checkpoint location in streaming and what does "exactly once" mean?

---

**➡️ Say "next" for Part 4, the final part:** Delta Live Tables end to end (streaming tables, views, materialized views, pipelines, append flow, parameters, SCD1/SCD2, expectations, Auto Loader) plus the interview cheat sheet.
