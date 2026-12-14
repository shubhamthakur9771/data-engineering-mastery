# D2.2 — Schema Enforcement, Evolution, Generated Columns, Constraints & Table Properties

> Continuation of the Delta Lake Deep Dive. Assumes D2.1 (transaction log fundamentals) is read.

---

## 1. Schema Enforcement ("Schema-on-Write")

### 1.1 What
By default, Delta **rejects writes** that don't match the target table's schema. This is the opposite of a raw Parquet/CSV lake, where anyone can drop a file with different columns/types and you only find out when a downstream job breaks.

Enforcement checks, on every write:
1. **Column existence** — extra columns in the incoming DataFrame not present in the table → rejected (unless evolution is enabled, see §2).
2. **Missing columns** — table columns absent from the incoming DataFrame → rejected, *unless* the missing column is nullable (then it's filled with `NULL`)... actually more precisely: Delta requires the DataFrame to contain **all** non-nullable columns; nullable columns can be omitted and Delta fills `NULL`. (Exact behavior can vary slightly by Delta version — always verify with a real write in your environment, which is the point of hands-on practice.)
3. **Type compatibility** — e.g., writing a `STRING` into a table column typed `INT` is rejected; **safe upcasts** (e.g., `INT` → `LONG`, `FLOAT` → `DOUBLE`) are allowed automatically.
4. **Column name case-sensitivity** — Delta is case-preserving but case-insensitive for matching by default (Spark SQL default) — `Amount` and `amount` are treated as the same column, which can silently merge what you thought were two different fields if you're not careful, especially coming from JSON sources with inconsistent casing.

### 1.2 Why
Prevents "garbage in" at the storage layer itself — a fundamental reliability guarantee. Think of it as an automatic contract test on every write, something you'd otherwise have to build as a custom validation activity in an ADF pipeline (e.g., schema validation before a Copy Activity, or Data Flow schema drift handling).

### 1.3 Example — enforcement triggering a failure

```python
data = [(1, "Alice", 29.99), (2, "Bob", 15.50)]
df = spark.createDataFrame(data, ["id", "name", "price"])
df.write.format("delta").mode("overwrite").save("/tmp/delta/products")

# Now try writing a DataFrame with an EXTRA column and a type mismatch
bad_data = [(3, "Charlie", "19.99", "electronics")]   # price is STRING not DOUBLE, extra "category" col
bad_df = spark.createDataFrame(bad_data, ["id", "name", "price", "category"])

bad_df.write.format("delta").mode("append").save("/tmp/delta/products")
# Raises: AnalysisException: A schema mismatch detected when writing to the Delta table...
```

The error message itself is a certification-relevant detail — it explicitly prints **table schema vs. data schema** side by side so you can diff them.

### 1.4 Edge cases — enforcement
- **`overwrite` mode by default still enforces schema** against the *existing* table schema (it's not automatically "replace schema too" — see `overwriteSchema` below).
- **Nullability mismatches**: writing a nullable-source column into a table column declared `NOT NULL` fails only if actual `NULL` values are present (nullability metadata mismatch alone isn't always fatal — actual data matters more than declared nullability flags for enforcement in many cases; always verify empirically).
- **Struct/nested schema enforcement** is stricter and less forgiving than flat schema — adding a field inside a nested `StructType` is treated as a schema change requiring evolution just like a top-level column.
- **Partition column type must match exactly** — partition columns are especially strict since they affect file layout, not just data.

---

## 2. Schema Evolution (`mergeSchema`)

### 2.1 What
Explicitly opting IN to allowing incompatible writes (specifically: new columns, and some safe type widenings) to alter the table's schema going forward.

```python
new_data = [(4, "Dana", 25.00, "home-goods")]
new_df = spark.createDataFrame(new_data, ["id", "name", "price", "category"])

new_df.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .save("/tmp/delta/products")
```
Result: the table schema now includes `category`; **all previously written rows get `NULL` for `category`** (existing Parquet files are NOT rewritten — the schema change is purely a metadata operation recorded in the log's `metaData` action; old files simply don't have that column physically, and reads backfill `NULL`).

```sql
-- Session-level or table-level auto-merge in SQL (Databricks)
SET spark.databricks.delta.schema.autoMerge.enabled = true;

ALTER TABLE sales.orders ADD COLUMNS (discount_pct DOUBLE);

ALTER TABLE sales.orders ALTER COLUMN amount TYPE DOUBLE;  -- widening, e.g. FLOAT -> DOUBLE
```

For `MERGE INTO` specifically, there's a dedicated clause:
```sql
MERGE WITH SCHEMA EVOLUTION INTO target ...   -- Delta 3.1+ / recent Databricks Runtime syntax
```
or the equivalent Spark config `spark.databricks.delta.schema.autoMerge.enabled=true` picked up automatically inside `MERGE` operations.

### 2.2 `overwriteSchema` — the other evolution path
`mergeSchema` **adds** to the schema. `overwriteSchema` **replaces** it entirely (used with `mode("overwrite")`):
```python
df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save("/tmp/delta/products")
```
Use this when you're intentionally changing/dropping columns, not just adding — e.g., a reprocessed bronze layer with a corrected schema. **This is destructive to schema history** (old columns disappear from the current schema, though old data files/log entries still exist for time travel to older versions).

### 2.3 Column mapping mode (renaming/dropping columns)
By default, Delta columns are physically identified by **name** in the Parquet files. To support true `RENAME COLUMN` / `DROP COLUMN` without rewriting all data, Delta has **column mapping** (`delta.columnMapping.mode = 'name'`), which assigns each column a stable internal ID independent of its display name.

```sql
ALTER TABLE sales.orders SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name');
ALTER TABLE sales.orders RENAME COLUMN amount TO order_amount;
ALTER TABLE sales.orders DROP COLUMN legacy_flag;
```
Without column mapping enabled, `RENAME COLUMN`/`DROP COLUMN` either fail or require a full table rewrite.

### 2.4 Type widening (newer Delta feature)
Modern Delta (`delta.enableTypeWidening = true`, DBR 15.2+) allows safe automatic widenings beyond the old fixed set — e.g., `INT → LONG`, `DATE → TIMESTAMP`, `FLOAT → DOUBLE` — **without rewriting existing files**, because Parquet readers can upcast on read.

### 2.5 Why
Real-world source systems change: a new field gets added upstream (new API field, new column in an OLTP table feeding your pipeline), and you don't want every pipeline to break the moment that happens — you want a controlled, explicit way to absorb it. This mirrors ADF's **"schema drift"** concept in Mapping Data Flows almost exactly — `mergeSchema` is Delta's equivalent of enabling schema drift + auto-mapping.

### 2.6 Edge cases — evolution
- **`mergeSchema` does NOT allow type narrowing or incompatible type changes** (e.g., `STRING` → `INT`) — that still fails even with evolution enabled; you'd need an explicit cast in your write logic or `overwriteSchema`.
- **Column order is NOT guaranteed to match insertion order after evolution** — new columns are typically appended at the end of the schema, but always reference by name, never rely on positional writes into an evolved table.
- **Evolution inside streaming (`.writeStream`)**: `mergeSchema` works differently for streaming sinks — Structured Streaming into Delta historically required restarting the stream on schema change (schema is captured at stream start); newer Databricks Runtimes support in-flight schema evolution for streaming Delta sinks under specific conditions — always check DBR version behavior rather than assuming.
- **`mergeSchema` + `MERGE INTO` together**: without the explicit `MERGE WITH SCHEMA EVOLUTION` clause (or the auto-merge config), a `MERGE` statement with a source containing new columns will fail even if plain `INSERT`/append with `mergeSchema=true` would succeed — evolution behavior is **not** uniformly triggered by the same flag across all DML operations; verify per-operation.
- **Nested struct evolution**: adding a field to a nested struct via `mergeSchema` works, but *removing* one does not (that always needs `overwriteSchema` or column mapping + explicit drop).

---

## 3. Generated Columns

### 3.1 What
Columns whose values are **computed automatically from other columns** at write time, using a deterministic expression, stored physically like any other column (not computed on read like a SQL view).

```sql
CREATE TABLE sales.orders (
  order_id BIGINT,
  order_ts TIMESTAMP,
  order_date DATE GENERATED ALWAYS AS (CAST(order_ts AS DATE)),
  amount DECIMAL(10,2)
)
USING DELTA
PARTITIONED BY (order_date);
```
```python
# Equivalent via DeltaTable builder API
from delta.tables import DeltaTable
(DeltaTable.createIfNotExists(spark)
    .tableName("sales.orders")
    .addColumn("order_id", "BIGINT")
    .addColumn("order_ts", "TIMESTAMP")
    .addColumn("order_date", "DATE", generatedAlwaysAs="CAST(order_ts AS DATE)")
    .addColumn("amount", "DECIMAL(10,2)")
    .partitionedBy("order_date")
    .execute())
```

### 3.2 Why
1. **Automatic partition derivation** — the #1 use case: derive a `DATE` partition column from a `TIMESTAMP` so downstream writers don't have to compute and pass it themselves, while still getting partition pruning.
2. **Consistency** — the expression is enforced; you can't insert a row where `order_date` doesn't match `order_ts` (Delta validates it on write and raises an error if a supplied value contradicts the generated expression — or, if you don't supply the column at all, Delta computes it for you).

### 3.3 Data skipping benefit
Even if you never explicitly filter on the generated column, Databricks can use it for **partition pruning automatically** if your query filters on the *source* column in a way that maps to it, in some cases — but the strongest guarantee is: **if you filter on the generated column directly (`WHERE order_date = '2026-09-01'`), you get full partition pruning**, same as any normal partition column.

### 3.4 Edge cases — generated columns
- **The expression must be deterministic** — `CURRENT_TIMESTAMP()`, `RAND()`, etc. are disallowed because they'd make the value depend on *when* it's computed, breaking reproducibility and idempotent replays.
- **If you explicitly provide a value for a generated column that doesn't match the expression's result**, the write **fails** (not silently overwritten) — this is a common "gotcha" in interviews/exams: generated columns are enforced constraints in disguise, not just convenient defaults.
- **You CAN omit the generated column entirely from your write DataFrame** — Delta computes it. This is the most common usage pattern for streaming ingestion.
- **Cannot reference another generated column** in a generated column's expression (no chained generation) in most Delta versions — check current DBR docs if attempting this, as it's a known limitation.
- **Schema evolution + generated columns**: adding a NEW generated column to an existing table with `ALTER TABLE ... ADD COLUMN ... GENERATED ALWAYS AS (...)` computes it only for future writes by default in some versions — existing rows may need a backfill `UPDATE` unless the version you're on supports automatic backfill; test explicitly.

---

## 4. Delta Constraints

### 4.1 `NOT NULL`
```sql
CREATE TABLE sales.customers (
  customer_id BIGINT NOT NULL,
  email STRING NOT NULL,
  signup_date DATE
) USING DELTA;

-- Or added later
ALTER TABLE sales.customers ALTER COLUMN email SET NOT NULL;
-- (requires no existing NULLs in that column, or the ALTER fails)
```
Any write containing a `NULL` in a `NOT NULL` column is rejected outright.

### 4.2 `CHECK` constraints
Arbitrary boolean SQL expressions evaluated per row on write:
```sql
ALTER TABLE sales.orders ADD CONSTRAINT valid_amount CHECK (amount >= 0);
ALTER TABLE sales.orders ADD CONSTRAINT valid_status CHECK (status IN ('PENDING','SHIPPED','CANCELLED'));

-- Inspect existing constraints
DESCRIBE DETAIL sales.orders;      -- shows in the 'properties' / table detail
SHOW TBLPROPERTIES sales.orders;   -- constraints stored as delta.constraints.<name>
```
Any row violating the expression causes the **entire write transaction to fail** (all-or-nothing — not "insert the good rows, skip the bad ones"). This is fundamentally different from a soft validation/quarantine pattern.

### 4.3 Why
This is Delta's equivalent of RDBMS-style row-level data quality gates, directly at the storage layer instead of needing separate validation frameworks. It complements (but doesn't replace) DLT/Lakeflow **expectations** (covered in the medallion architecture doc), which offer softer enforcement (drop/quarantine/warn instead of hard-fail).

### 4.4 Edge cases — constraints
- **Adding a `CHECK` or `NOT NULL` constraint to a table that ALREADY has violating rows fails immediately** at `ALTER TABLE` time — you must clean the data first.
- **Constraints apply to ALL future writes from ANY source** (batch, streaming, `MERGE`, `COPY INTO`) — they're table-level guarantees, not job-specific logic, so they're much harder to accidentally bypass than an in-notebook `assert`.
- **No native `UNIQUE` or `FOREIGN KEY` enforcement** historically — Delta added **informational primary key / foreign key constraints** in newer versions (for query optimizer hints and BI tool relationship metadata), but these are **NOT enforced** on write (no rejection on duplicate keys) unless explicitly using `RELY`/informational syntax that documents intent rather than gatekeeping — a very common exam trap: "Does Delta enforce foreign keys like a relational DB?" → No, not by default.
- **Performance cost**: every `CHECK` constraint adds per-row evaluation overhead on every write — don't over-constrain extremely high-throughput streaming tables without considering cost.

---

## 5. Table Properties

### 5.1 What
Key-value metadata configuring table behavior, stored in the log's `metaData` action.

```sql
ALTER TABLE sales.orders SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true',
  'delta.logRetentionDuration'       = 'interval 60 days',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.enableChangeDataFeed'       = 'true',
  'delta.columnMapping.mode'         = 'name'
);

SHOW TBLPROPERTIES sales.orders;
```

### 5.2 Frequently tested properties

| Property | Purpose |
|---|---|
| `delta.autoOptimize.optimizeWrite` | Coalesces small files *during* write (pre-emptive compaction) |
| `delta.autoOptimize.autoCompact` | Runs a lightweight `OPTIMIZE` automatically after writes if files are small |
| `delta.logRetentionDuration` | How long old JSON commits are kept (affects time travel range) — default 30 days |
| `delta.deletedFileRetentionDuration` | How long "removed" data files are protected from `VACUUM` — default 7 days, and **cannot safely go below this while streaming/concurrent readers exist** |
| `delta.enableChangeDataFeed` | Turns on CDF (§ in D2.5) |
| `delta.columnMapping.mode` | Enables rename/drop column support |
| `delta.minReaderVersion` / `minWriterVersion` | Protocol versions (usually managed automatically) |
| `delta.appendOnly` | If `true`, blocks `UPDATE`/`DELETE`/`MERGE` entirely — enforced immutability, useful for compliance/audit logs |

### 5.3 Set defaults at the SESSION or CLUSTER level too
```python
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```
These apply to all tables written in that session unless overridden per-table.

### 5.4 Edge cases — table properties
- **`delta.deletedFileRetentionDuration` vs `VACUUM RETAIN n HOURS`**: two different guardrails for the same concern — the table property sets the *default/floor* retention, `VACUUM ... RETAIN` (§ in D2.4) is the actual command that deletes, and Databricks blocks you from running `VACUUM` with a retention shorter than the safety default unless you explicitly disable the safety check (`spark.databricks.delta.retentionDurationCheck.enabled = false`) — a very common exam scenario about accidentally breaking time travel / concurrent readers.
- **Properties are per-table, versioned in the log** — changing a property is itself a commit, and old versions retain the property values that were in effect at that time (relevant if you time-travel to before a property change).
- **`delta.appendOnly=true`** is a common trap question: people assume `VACUUM`/`OPTIMIZE` are also blocked — they are NOT (those don't add/modify logical rows), only row-level DML (`UPDATE`/`DELETE`/`MERGE`) is blocked.

---

## 6. Free Edition / Local Parity Notes

- Everything in this file works identically on **Databricks Free Edition** and **local PySpark + `delta-spark`** — schema enforcement, evolution, generated columns, and constraints are all core open-source Delta Lake features (not Databricks-proprietary "Photon-only" or workspace-only capabilities).
- The ONE thing that differs: `delta.autoOptimize.*` auto-tuning heuristics and some default property values can differ slightly between the open-source `delta-spark` PyPI package and the Databricks Runtime's bundled Delta version — always check `DESCRIBE DETAIL` / `SHOW TBLPROPERTIES` in each environment rather than assuming identical defaults, and note the Delta version (`spark.range(1).select(expr("current_version()"))`-style checks or `import delta; print(delta.__version__)`) since newer features (type widening, `MERGE WITH SCHEMA EVOLUTION`) require a minimum Delta protocol version present in recent DBRs but possibly not yet in an older local `delta-spark` pip install.

**Next file:** `D2_03_TimeTravel_MERGE_DML.md` — time travel, `MERGE INTO`/upsert patterns, `UPDATE`, `DELETE`.
