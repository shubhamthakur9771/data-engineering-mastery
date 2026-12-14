# D3.4 — Multiplexed Bronze Ingestion, Landing Zone Design & Master Decision Guide

> Domain: Data Ingestion and Loading (21%) — ties D3.1–D3.3 together into the patterns the exam presents as scenarios.

---

## 1. Landing Zone Design

### 1.1 What it is

A **landing zone** is the raw, immutable storage area where files arrive **before** any Databricks ingestion job touches them — the "front door" of your lakehouse. Design decisions here directly affect how easy/hard ingestion (D3.1–D3.3) becomes.

Industry-standard structure (this naming convention shows up in real pipelines and is a good default to use in exam scenario answers):

```
/Volumes/main/landing/                         <- landing zone root (or cloud storage container)
    ├── source_system=salesforce/
    │     └── object=accounts/
    │           └── ingest_date=2026-09-23/
    │                 └── accounts_20260923_001.json
    ├── source_system=erp/
    │     └── object=orders/
    │           └── ingest_date=2026-09-23/
    │                 └── orders_20260923_batch01.csv
    └── source_system=iot/
          └── object=sensor_events/
                └── ingest_date=2026-09-23/
                      └── part-00000.parquet
```

### 1.2 Why this structure

- **`source_system=` / `object=` partition-style naming**: mirrors Hive-style partitioning, makes it trivial to build a **single multiplexed Auto Loader stream** (see §2) that ingests many sources/tables using path-based routing, and makes ad hoc `PATTERN` filtering in `COPY INTO` predictable.
- **`ingest_date=` partitioning**: enables **efficient file listing** — new tools/queries only need to look at recent date partitions rather than the entire historical landing zone, which directly reduces the cost issue discussed in D3.1 (COPY INTO re-listing) and improves Auto Loader's directory-listing-mode efficiency.
- **Immutability**: files in the landing zone are **never edited in place** — always write new files with unique names (timestamp/batch-id suffixes). This is critical because both `COPY INTO` and Auto Loader track ingestion by **file path**, not content — an in-place-overwritten file with the same name will **not** be re-ingested, silently losing the update (a top exam edge case).
- **Separation from Bronze Delta tables**: the landing zone holds raw files; Bronze tables (Delta format) are a *separate*, queryable, ACID-compliant copy created *by* your ingestion job. Never treat the landing zone itself as query-able production data — always land through Auto Loader/COPY INTO into Delta first.

### 1.3 Retention & edge cases

- Landing zones grow forever unless you have a **lifecycle/retention policy** (e.g., cloud storage lifecycle rules to auto-archive/delete files older than N days) — once files are safely committed into Bronze Delta tables (and you've verified checkpoints are healthy), the raw files are often redundant with Delta's own transaction-logged history.
- **Do not** delete landing zone files immediately after ingestion if you rely on `COPY_OPTIONS('force'=true)` reprocessing or Auto Loader backfills for disaster recovery — keep a retention buffer.
- Mixed file formats or malformed filenames in the same landing path (e.g., accidentally dropping a `.tmp` or `.crc` file alongside real data files) can break format-specific readers — use `PATTERN` (COPY INTO) or format-specific glob filters, and ensure upstream systems write files atomically (write to temp name, then rename/move — this avoids partial-file reads).

---

## 2. Multiplexed Bronze Ingestion Pattern

### 2.1 What it is

**Multiplexing** = ingesting data from **many different source tables/topics/systems that land in a shared/common area** (often a single cloud storage container, or a single Kafka topic carrying multiple event types) using **one ingestion mechanism**, then **fanning out** into separate Bronze Delta tables per source/object — instead of writing (and maintaining) one Auto Loader stream per individual source table.

Two common flavors:

**A) File-path-based multiplexing** (most common with Auto Loader over a landing zone like §1):
```python
from pyspark.sql.functions import col

raw = (spark.readStream
       .format("cloudFiles")
       .option("cloudFiles.format", "json")
       .option("cloudFiles.schemaLocation", "/Volumes/main/bronze/_schemas/_multiplex")
       .option("cloudFiles.inferColumnTypes", "true")
       .load("/Volumes/main/landing/"))   # <- points at the ROOT, covering ALL source systems/objects

# Extract routing info from the file path itself
enriched = (raw
    .withColumn("source_system", col("_metadata.file_path").rlike("source_system=([^/]+)"))
    .withColumn("object_name",   col("_metadata.file_path").rlike("object=([^/]+)"))
    .withColumn("_ingested_at",  col("_metadata.file_modification_time")))

# foreachBatch fans out into per-object Bronze Delta tables
def route_and_write(batch_df, batch_id):
    for obj in [r.object_name for r in batch_df.select("object_name").distinct().collect()]:
        (batch_df.filter(col("object_name") == obj)
         .write.format("delta").mode("append")
         .saveAsTable(f"main.bronze.{obj}"))

(enriched.writeStream
 .foreachBatch(route_and_write)
 .option("checkpointLocation", "/Volumes/main/bronze/_checkpoints/_multiplex")
 .trigger(availableNow=True)
 .start())
```

**B) Message-payload-based multiplexing** (common with Kafka/event-hub-style sources carrying an "event type" field in every message): one stream reads the topic, then `foreachBatch` (or a `CASE`/filter-based fan-out) writes different event types to different Bronze tables based on a field inside the JSON payload rather than the file path.

### 2.2 Why this pattern is used

- **Operational simplicity**: one stream/checkpoint/schema-location to monitor and restart instead of dozens — critical at scale when you have 50+ source tables landing from an upstream ERP/CDC feed.
- **Consistent metadata handling**: `_metadata.file_path`, `_metadata.file_modification_time`, `_rescued_data` handling, and schema evolution behavior are applied **uniformly** across all multiplexed sources instead of being re-implemented per table.
- **Cost efficiency**: a single cluster/job processes many small sources together instead of spinning up separate job clusters per source (each with idle/startup overhead).

**ADF parallel**: this resembles an ADF **metadata-driven pipeline** (a single parameterized Copy Activity/pipeline driven by a control table listing all source objects) — same underlying motivation: don't hand-build N nearly-identical pipelines.

### 2.3 Edge cases

- **Schema evolution gets trickier**: since one stream covers many logically-different objects, a schema change in *any one* source object can trigger the stream-level schema evolution behavior (`addNewColumns` stopping the whole multiplexed stream) — affecting *all* other objects' ingestion latency too, not just the one that changed. Some teams mitigate this by using `rescue` mode at the multiplex layer and handling true schema changes downstream per-object.
- **`foreachBatch` is not exactly-once by default** for arbitrary sink writes — since you're manually writing per-object inside `foreachBatch`, you must ensure your writes are **idempotent** (e.g., using `MERGE` with a natural key, or relying on Delta's idempotent write features via `txnAppId`/`txnVersion`) especially if the job is retried after a partial failure mid-batch.
- **Data skew across sources**: if one source object dominates file volume (e.g., IoT sensor data next to small daily Salesforce exports in the same landing root), a single multiplexed stream's micro-batch sizing (`maxFilesPerTrigger`) may need tuning so the small/high-priority sources aren't starved behind the huge one.
- **Routing logic fragility**: path-based routing (parsing `source_system=`/`object=` out of `_metadata.file_path`) is only as reliable as the upstream landing zone naming convention being enforced consistently — a badly-named file breaks routing silently unless you add validation/quarantine logic.

---

## 3. Master Decision Guide — "Which ingestion tool do I use?"

Use this exact reasoning sequence for exam scenario questions:

```
Is the data already/going to be files in cloud storage or a Volume?
│
├── NO → data lives in a SaaS app, DB, or external system with no files
│         └── USE: Lakeflow Connect (managed connector)
│
└── YES → files are landing in cloud storage / Volumes
          │
          ├── Is it a ONE-TIME or SCHEDULED, BOUNDED batch of files
          │   (moderate file count, doesn't need automatic schema-evolution
          │    tracking / rescued-data lossless capture)?
          │       └── USE: COPY INTO
          │
          └── Is it CONTINUOUSLY ARRIVING files, potentially HIGH VOLUME,
              needs robust schema drift handling and/or low-latency and/or
              a lossless rescued-data safety net?
                  └── USE: Auto Loader (cloudFiles)
                       │
                       ├── Moderate file counts, simplicity fine
                       │       └── directory listing mode (default)
                       │
                       └── Very high file counts / high arrival rate /
                           low-latency requirement, cloud IAM permissions available
                               └── file notification mode
```

## 4. Consolidated Edge-Case Checklist (exam cram list)

- File **overwritten in place with the same name** → not re-ingested by COPY INTO or Auto Loader (both track by path). Design landing zones to always write new, uniquely-named files.
- `COPY INTO` re-lists the **entire** source directory every run → cost grows with file count over time; migrate to Auto Loader when this becomes a bottleneck.
- Auto Loader's `addNewColumns` (default evolution mode) **stops the stream once** on a new column, then requires a restart to pick up the updated schema — it is not a silent, zero-interruption evolution.
- `_rescued_data` captures type mismatches and unexpected extra columns **per record**, not per file — a single file can have both clean and rescued rows.
- Schema/checkpoint locations are **1:1 with a single stream** — never share a checkpoint across two different streaming queries, and don't share a schema location across unrelated streams.
- File notification mode requires **cloud-provider event infrastructure** (SQS/Event Grid) and specific IAM/RBAC permissions — generally out of reach on Free Edition; know it conceptually for the exam.
- Volumes are for **files**, not directly for governed structured querying — you still need an ingestion step (COPY INTO/Auto Loader/`spark.read`) to land Volume files into a Delta table.
- **Managed Volumes**: dropping deletes underlying files. **External Volumes**: dropping does not (storage isn't Databricks-owned).
- Multiplexed streams centralize operational simplicity but also centralize **failure blast radius** — one misbehaving source can stall ingestion for all sources sharing that stream/checkpoint.
- `foreachBatch` sinks (common in multiplexed fan-out) are **not automatically idempotent** — you must design for safe retries yourself (MERGE on natural key, or Delta's `txnAppId`/`txnVersion` idempotent-write options).
- `COPY_OPTIONS('force'=true)` reprocesses **all matched files**, not a targeted subset — scope with `PATTERN` before forcing a reload to avoid unintended duplicate ingestion of unrelated files.

---

## Summary Map of This Domain

| File | Covers |
|---|---|
| `D3-01-batch-vs-incremental-copy-into.md` | Batch vs incremental concepts; `COPY INTO` syntax, idempotency, decision criteria |
| `D3-02-autoloader-schema-evolution.md` | Auto Loader/`cloudFiles`; schema inference & evolution modes; `_rescued_data`; file notification vs directory listing; checkpointing; trigger modes |
| `D3-03-lakeflow-connect-storage-volumes.md` | Lakeflow Connect managed connectors; External Locations & Storage Credentials; Unity Catalog Volumes |
| `D3-04-bronze-patterns-landing-zone-decision-guide.md` (this file) | Landing zone design; multiplexed bronze pattern; master tool-selection decision guide; consolidated edge cases |

All four files together give you: **what** each tool/concept is, **why** it exists, **where else** the underlying concept shows up (Structured Streaming, ADF parallels), **edge cases**, and **Free-Edition-safe hands-on paths** (Volumes) plus **local PySpark/Jupyter approximations** where a feature is Databricks-Runtime-only.
