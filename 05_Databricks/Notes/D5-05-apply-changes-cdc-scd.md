# D5 · Part 4 — APPLY CHANGES INTO: CDC, SCD Type 1, SCD Type 2

## 1. What Problem Does This Solve?

**WHAT**
`APPLY CHANGES INTO` (SQL) / `dlt.apply_changes()` (Python, `dlt` module)
/ `create_auto_cdc_flow()` (newer SDP Python) is a **declarative CDC
(Change Data Capture) merge** construct. Given a stream of change events
(inserts, updates, deletes — typically flagged with an operation type
column), it automatically keeps a target table correctly up to date,
handling:
- out-of-order events,
- deduplication of multiple changes to the same key within a batch,
- choosing SCD Type 1 (overwrite) or Type 2 (history-preserving) semantics
  — with **one declarative statement**, instead of you hand-writing a
  `MERGE INTO` with manual dedup/ordering logic.

**WHY**
Hand-writing CDC merge logic correctly is notoriously hard:
- You must dedup multiple changes to the same key arriving in the *same*
  micro-batch (e.g. an insert then an update to the same row in one
  batch — a naive `MERGE` processes the whole batch atomically and can
  apply them out of order).
- You must handle out-of-order delivery (an "update" event arriving after
  a later "delete" event, timestamp-wise).
- SCD Type 2 requires maintaining `__START_AT`/`__END_AT` (or equivalent)
  validity windows correctly, including closing out the *previous* current
  row when a new version arrives.

`APPLY CHANGES INTO` solves all of this declaratively — you specify the
key, the sequencing column, and the change-type column, and the engine
guarantees correct ordering and dedup **per key, per batch**.

**WHERE ELSE**: This is the Lakeflow equivalent of an ADF/Synapse
**"Upsert" Mapping Data Flow with an Alter Row transform** (Insert/Update/
Delete/Upsert policies), but with native, correct out-of-order handling
and native SCD2 history support that you'd otherwise have to hand-build
with a Surrogate Key + Exists transform combo in ADF.

---

## 2. Core Syntax

**SQL**
```sql
CREATE OR REFRESH STREAMING TABLE silver_customers;

APPLY CHANGES INTO silver_customers
FROM STREAM(bronze_customers_cdc)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY change_timestamp
COLUMNS * EXCEPT (operation, _rescued_data)
STORED AS SCD TYPE 1;      -- or TYPE 2
```

**Python (`dlt` module, exam-primary)**
```python
import dlt

dlt.create_streaming_table("silver_customers")

dlt.apply_changes(
    target="silver_customers",
    source="bronze_customers_cdc",
    keys=["customer_id"],
    sequence_by="change_timestamp",
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "_rescued_data"],
    stored_as_scd_type="1"          # or "2"
)
```

**Python (newer SDP naming)**
```python
from pyspark import pipelines as dp
dp.create_auto_cdc_flow(
    target="silver_customers",
    source="bronze_customers_cdc",
    keys=["customer_id"],
    sequence_by="change_timestamp",
    stored_as_scd_type=1
)
```

---

## 3. Clause-by-Clause Breakdown

| Clause | Purpose | Edge cases |
|---|---|---|
| `KEYS (...)` | Business/primary key(s) identifying "the same entity" across change events | Composite keys supported (`KEYS (customer_id, region)`); getting this wrong (too narrow a key) silently merges unrelated records |
| `SEQUENCE BY` | Column determining "which change is most recent" (an ordering/version column) | **Not necessarily a timestamp** — can be a monotonic version number; if two events for the same key have the *same* sequence value, tie-breaking is implementation-defined — always ensure sequence values are unique per key in source data when possible |
| `APPLY AS DELETE WHEN` | Marks which incoming rows represent deletes (soft/logical delete) rather than upserts | Without this clause, delete events would be inserted/upserted as regular data rows instead of removing the target row — a very common real bug when forgetting this clause |
| `COLUMNS * EXCEPT (...)` | Which columns to carry into the target (usually all except CDC-metadata columns like `operation`, `change_timestamp` bookkeeping columns you don't want persisted) | Alternative: explicitly list `COLUMNS (col1, col2, ...)` to include, instead of exclude |
| `STORED AS SCD TYPE 1 / 2` | Overwrite-in-place vs preserve-history | Default if omitted is **SCD Type 1** |

---

## 4. SCD Type 1 vs Type 2

**WHAT**
- **SCD Type 1**: Target table always shows the **latest** value per key —
  old values are overwritten, no history kept.
- **SCD Type 2**: Target table keeps **every historical version** per key,
  each row tagged with a validity window (`__START_AT`, `__END_AT`
  auto-generated columns), and a `__END_AT IS NULL` (or a current-flag)
  marks the currently-active row.

**WHY**
- Type 1 is simpler and sufficient when you only ever need "what is true
  now" (e.g. a customer's current email address for sending an email today
  — you don't care what it used to be).
- Type 2 is required when historical accuracy matters for **point-in-time
  reporting** — e.g. "what sales region was this customer assigned to at
  the time of each historical order" — overwriting that assignment (Type 1)
  would corrupt historical fact-table joins/attribution.

**WHERE ELSE**: Classic Kimball dimensional modeling terminology — if
you've touched Synapse/SQL DW dimension design, this is the exact same
SCD1/SCD2 concept, just automated instead of hand-coded via `MERGE` +
`__START_DATE`/`__END_DATE` columns you'd maintain yourself.

**HOW — SCD Type 2 resulting schema (auto-generated columns)**
```
customer_id | name | region | __START_AT           | __END_AT
1           | Ann  | East   | 2026-01-01T00:00:00   | 2026-03-15T00:00:00
1           | Ann  | West   | 2026-03-15T00:00:00   | NULL              <- current row
```

**HOW — Free Edition / local**: `APPLY CHANGES INTO` **only runs inside a
Lakeflow pipeline** (managed feature) — cannot be run in local PySpark.
Locally, you simulate SCD Type 2 conceptually with a manual `MERGE`:
```python
from delta.tables import DeltaTable
target = DeltaTable.forPath(spark, silver_path)
(target.alias("t")
 .merge(source_df.alias("s"), "t.customer_id = s.customer_id AND t.__END_AT IS NULL")
 .whenMatchedUpdate(set={"__END_AT": "s.change_timestamp"})
 .execute())
# then separately insert the new current row
```
This hand-rolled version is exactly the complexity `APPLY CHANGES INTO`
eliminates — useful to build **once** locally purely to *appreciate* why
the declarative construct exists, not as a production pattern.

**EDGE CASES**
1. **`SEQUENCE BY` is mandatory** and must be unique/monotonic per key for
   correctness — using a non-monotonic or frequently-tied column (e.g. a
   coarse daily-granularity date when multiple changes happen per day)
   causes incorrect "latest" resolution.
2. **Out-of-order arrival is handled automatically** — if an older-sequence
   event arrives *after* a newer one (due to network/processing delay),
   Lakeflow correctly ignores/reorders it rather than incorrectly
   overwriting the newer state. This is the #1 reason to prefer
   `APPLY CHANGES INTO` over hand-written `MERGE`, which processes strictly
   in arrival order by default.
3. **Switching SCD type after data already exists requires a full
   refresh** — you can't just flip `STORED AS SCD TYPE 1` to `TYPE 2` and
   expect history to retroactively appear; a full pipeline refresh
   recomputes from the beginning of retained history in the source.
4. **`APPLY AS DELETE WHEN` deletes are "soft" in Type 2** — rather than
   physically removing the row, a delete event closes out the current row's
   `__END_AT` (marking it no longer current) — full history is preserved
   even for deleted entities. In **Type 1**, a delete *does* remove the row
   from the target entirely.
5. **You cannot apply expectations directly on an `APPLY CHANGES INTO`
   statement** the same way you decorate a `@dlt.table` — validate data
   quality **upstream**, on the source streaming table feeding into
   `APPLY CHANGES INTO`, before the CDC merge happens.
6. **`APPLY CHANGES FROM SNAPSHOT`** (a related, less common variant, aka
   `create_auto_cdc_from_snapshot_flow`) handles the case where your source
   isn't a proper change-event stream but periodic **full snapshots** of a
   table — the engine diffs consecutive snapshots to infer inserts/
   updates/deletes. Know this exists for the Professional exam as the
   answer to "source system only provides full daily extracts, not a CDC
   feed."
7. **Target table for `APPLY CHANGES INTO` must be created via
   `CREATE OR REFRESH STREAMING TABLE <name>;`** (an empty declaration)
   *before* the `APPLY CHANGES INTO` statement — you don't write a `SELECT`
   in that `CREATE STREAMING TABLE` statement when it's a CDC merge target;
   the `APPLY CHANGES INTO` statement supplies the query logic separately.

---

### Progress tracker
- [x] Part 0 — Medallion Architecture
- [x] Part 1 — Concepts, Streaming Tables vs Materialized Views, syntax
- [x] Part 2 — Expectations & data quality
- [x] Part 3 — Pipeline modes, dev vs prod settings
- [x] Part 4 — APPLY CHANGES INTO / CDC / SCD1 / SCD2 (this file)
- [ ] Part 5 — DAG, lineage, testing, monitoring, event log

**Continue with Part 5 next.**
