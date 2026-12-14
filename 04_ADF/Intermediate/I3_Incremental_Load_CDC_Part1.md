# Module I3 — Incremental Load & Change Data Capture Patterns (Part 1 of 2)

> **Heads-up before we start:** I don't have live web-search access in this session, so I can't verify today's exact ADF Studio menu labels against Microsoft's live docs. The concepts, activity names, and configuration fields below are stable (ADF has not renamed these core objects in years), but a few blade layouts or preview-feature toggles may have shifted since my training data. Where a step is likely to drift, I've flagged it with **⚠ VERIFY IN PORTAL**. If you have web search available to you, cross-check those specific flagged steps against `learn.microsoft.com/azure/data-factory` before building.

**Purpose of this module:** Load only what changed, not the whole table every run.

**What you must be able to do by the end:** Build a watermark-based incremental pipeline, build an SCD2 load, and explain how to make a rerun safe (idempotent).

**Practice Target:** 20–25 incremental-load exercises + 1 CDC-based mini pipeline.

---

## 0. Module Setup

### 0.1 Git — branch + restore

Create the module branch off `main`:

```bash
git checkout main
git pull origin main
git checkout -b feature/I3-incremental-cdc
```

If you deleted Azure resources after finishing module I2 (recommended for cost control), restore what I3 needs from what's already committed in GitHub before writing new code:

```bash
# From repo root, confirm last module's artifacts exist
ls modules/I2-*/arm/
ls modules/I2-*/pipelines/

# Re-deploy the ARM template exported at the end of I2 (adjust names/paths as needed)
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/I2-*/arm/arm_template.json \
  --parameters modules/I2-*/arm/arm_template_parameters.json
```

If I2 didn't touch anything I3 depends on, skip restoration and just confirm your base Data Factory (`adf-learning-dev`) and storage account (`stadflearningdev`) still exist:

```bash
az datafactory show --resource-group rg-adf-learning --name adf-learning-dev
az storage account show --resource-group rg-adf-learning --name stadflearningdev
```

### 0.2 New Azure resources needed for I3

| Resource | Needed for | Tier / SKU | When to create |
|---|---|---|---|
| Azure SQL Database (single DB, serverless) | Watermark table, source table for CDC, SCD dimension target | **Serverless tier, Gen5, 1 vCore min, auto-pause after 60 min** (cheapest option that supports native CDC/change tracking) | Now, at start of I3 — this is the first module that needs a relational source |
| (Reuse) ADLS Gen2 container in `stadflearningdev` | Raw landing zone for incremental extracts | Existing storage account, new container | Now |

**⚠ Cost warning:** Azure SQL DB, even serverless, is billable per vCore-second while running and has a small storage floor cost. It is **not** covered by the ADF free tier. It auto-pauses after your configured idle delay (set it to 60 minutes, the minimum) so it won't bill while idle, but it is not literally free. If your subscription still has trial credit, this is a good module to spend it on. Confirm your subscription type before provisioning.

**Portal steps — create the Azure SQL DB:**
1. Azure Portal → **Create a resource** → search "SQL Database" → **Create**.
2. **Basics** tab:
   - Resource group: `rg-adf-learning`
   - Database name: `sqldb-adf-learning`
   - Server: **Create new** → server name `sql-adf-learning-dev` → set admin login/password → location: same region as your ADF instance.
   - Want to use SQL elastic pool: **No**.
   - Compute + storage → **Configure database** → **Serverless** → vCores: **1 (min) / 2 (max)** → Auto-pause delay: **60 minutes**.
3. **Networking** tab: Connectivity method: **Public endpoint** → Allow Azure services and resources to access this server: **Yes** → Add current client IP: **Yes**.
4. **Security** tab: leave Microsoft Defender for SQL off (it's billable) unless you want to test it separately.
5. Review + create.

CLI equivalent:
```bash
az sql server create \
  --name sql-adf-learning-dev \
  --resource-group rg-adf-learning \
  --location <your-region> \
  --admin-user adfadmin \
  --admin-password '<StrongPassword!123>'

az sql db create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name sqldb-adf-learning \
  --edition GeneralPurpose \
  --compute-model Serverless \
  --family Gen5 \
  --capacity 1 \
  --auto-pause-delay 60

az sql server firewall-rule create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name AllowMyIP \
  --start-ip-address <your-ip> \
  --end-ip-address <your-ip>

az sql server firewall-rule create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name AllowAzureServices \
  --start-ip-address 0.0.0.0 \
  --end-ip-address 0.0.0.0
```

### 0.3 Dataset for this module

**Option (b) — a specific real public dataset**, because incremental-load patterns only make sense against a table that plausibly gets new/updated rows over time, and a hand-rolled 5-row CSV won't let you demonstrate watermark drift or CDC net changes convincingly.

- **Dataset:** NYC TLC Yellow Taxi Trip data (a monthly slice), or, more practically for this module, we'll use the well-known **"Northwind"** sample schema loaded into your new Azure SQL DB — it has an `Orders` table with an `OrderDate`/`ModifiedDate`-style column, which is exactly what a watermark pattern needs, and it's small enough to insert synthetic "new" and "updated" rows into by hand during practice.
- **Direct source:** Microsoft's Northwind sample scripts: `https://github.com/microsoft/sql-server-samples/tree/master/samples/databases/northwind-pubs`
- **Size:** ~1 MB script, ~830 Orders rows once loaded.

**Load steps:**
1. Download `instnwnd.sql` from the link above.
2. Open Azure SQL DB in the portal → **Query editor (preview)** → sign in with your admin credentials.
3. Paste and run the Northwind creation script (it creates `Orders`, `Customers`, `Order Details`, etc.).
4. Add the two columns this module needs, since stock Northwind doesn't ship a clean audit column:
   ```sql
   ALTER TABLE Orders ADD LastModifiedUTC DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME();
   UPDATE Orders SET LastModifiedUTC = OrderDate; -- backfill so history isn't all "now"
   ```
5. We will land incremental extracts into ADLS at `raw/I3-incremental-cdc/orders/` — create that path convention now (it will be created automatically on first successful Copy activity run; no manual folder creation needed in ADLS Gen2).

---

## Subtopic 1 — High-Watermark Column Pattern

### 1. WHAT
A high-watermark pattern is the simplest form of incremental extraction: you pick a column on the source table that monotonically increases as rows are inserted or updated (an `OrderDate`, a `ModifiedDate`, an `IDENTITY` column, a `rowversion`/`timestamp` column), and on every pipeline run you only pull rows where that column's value is **greater than** the highest value you pulled last time. You then save the new maximum as the watermark for the next run.

### 2. WHY
Pulling the entire source table every run is expensive and slow, and it gets worse every day the table grows — a full load of a 500M-row fact table every night is not something any production system tolerates. The watermark pattern turns an O(table size) extraction into an O(rows changed since last run) extraction, which is the entire point of "incremental load." It's also the cheapest CDC-adjacent pattern to implement because it requires no special source-side feature (no CDC, no change tracking, no CT tables) — just one well-behaved column and somewhere to persist state.

### 3. WHERE ELSE it applies
- Any JDBC/ODBC source without native CDC support (many SaaS REST APIs use the same idea with an `updated_since` query parameter — Salesforce, HubSpot, Stripe's `created[gte]` filters).
- Log/event ingestion where the watermark is an event timestamp or Kafka offset.
- Databricks Auto Loader's file-arrival-time watermarking follows the same conceptual pattern applied to files instead of rows.
- Data warehouse ELT tools (Fivetran, Airbyte) implement essentially this pattern under the hood for sources that lack native CDC.

### 4. HOW — build it in ADF Studio
We'll build this as: **Lookup (get old watermark) → Lookup (get new max value from source) → Copy Data (filtered by watermark) → Stored Procedure (write new watermark)**. This subtopic covers the watermark **column** concept and the source-side query; subtopic 2 covers the watermark **table** read/write mechanics in detail, so here we focus on the source query and Copy activity filter.

1. In your Azure SQL DB, decide the watermark column: `LastModifiedUTC` on `Orders`.
2. In ADF Studio (`adf-learning-dev` → **Author**), create a linked service to the SQL DB if you haven't:
   - **Manage** → **Linked services** → **+ New** → **Azure SQL Database** → name `LS_AzureSQL_AdfLearning` → select subscription/server/database → Authentication: **SQL authentication** → enter credentials (or better, store them in Key Vault via a Key Vault-backed linked service — worth doing now since you'll reuse it every module) → **Test connection** → **Create**.
3. Create a source dataset: **Author** → **Datasets** → **+ New** → **Azure SQL Database** → name `DS_SQL_Orders` → linked service `LS_AzureSQL_AdfLearning` → table: leave blank (we'll override with a query) or point at `dbo.Orders` → **OK**.
4. Create pipeline `PL_I3_WatermarkIncrementalLoad`.
5. Add a **Copy data** activity named `CP_CopyIncrementalOrders`. Source tab:
   - Source dataset: `DS_SQL_Orders`
   - Use query: **Query**
   - Query:
     ```sql
     SELECT * FROM dbo.Orders
     WHERE LastModifiedUTC > '@{activity('LK_GetOldWatermark').output.firstRow.WatermarkValue}'
       AND LastModifiedUTC <= '@{activity('LK_GetNewWatermark').output.firstRow.NewWatermarkValue}'
     ```
   (The upper bound matters — see edge cases below on why an open-ended `>` alone is dangerous.)

### 5. EDGE CASES & gotchas
- **No upper bound = moving-target bug.** If your query is only `WHERE col > @oldWatermark` and the pipeline takes 10 minutes to run while new rows keep arriving, you might miss rows that land between when the query starts and when you write the new watermark — or double-count rows that arrive mid-run. Capping the upper bound to a value fetched *before* the Copy activity starts (a "new max" Lookup taken at pipeline start) makes the window deterministic and re-runnable.
- **Column must be reliably monotonic and never backdated.** If any process does `UPDATE Orders SET OrderDate = OrderDate` type "no-op" updates without bumping the modified column, or if a downstream system does backfills with old timestamps, you will silently miss those rows forever. This is the single most common production incident with this pattern — always ask your source team "can this column ever be updated to an earlier value than a previous watermark?"
- **Clock skew and timezone.** Store and compare in UTC always. Comparing a UTC watermark against a source column that's actually local time (and shifts with DST) will cause an off-by-one-hour miss or duplicate twice a year.
- **`rowversion`/`timestamp` columns (SQL Server) are actually safer than datetime columns** because they're guaranteed monotonically increasing per-database and not subject to clock issues — prefer them when available, at the cost of them being an opaque binary value you must convert (`CONVERT(BIGINT, RowVersionCol)`).
- **Interview angle:** "How do you handle a source table where updates don't bump the watermark column?" — the answer they're looking for is either (a) push for a trigger/audit column on the source, or (b) fall back to native CDC/Change Tracking, which is exactly why subtopics 4–5 exist in this module.
- **Quota/limit:** none specific to ADF here — the limit you'll hit is Azure SQL DTU/vCore throttling if your `WHERE` clause isn't sargable (e.g., wrapping the column in a function breaks index usage) — always keep the watermark column unwrapped and indexed.

---

## Subtopic 2 — Watermark Table: Read/Update via Lookup + Stored Procedure

### 1. WHAT
Since ADF pipelines don't have their own persistent variable store across runs, you need an external place to keep "the last watermark value I successfully loaded." The standard pattern is a small control table (commonly named `WatermarkTable` or `ETL_Control`) in your database, read at pipeline start with a **Lookup** activity and updated at pipeline end with a **Stored Procedure** activity (or another Lookup calling a proc that does the UPDATE).

### 2. WHY
This externalizes state so that (a) the pipeline is stateless and can be re-run/restarted from any point without ADF itself needing to "remember" anything, (b) multiple pipelines or environments can each track their own watermark row, and (c) you get an auditable history of exactly what watermark was in effect for every run if you also log run history into the same or an adjacent table. This is the backbone of nearly every incremental pattern in ADF that doesn't use native CDC.

### 3. WHERE ELSE it applies
- Databricks/Spark pipelines use the identical idea with a Delta table storing checkpoint/high-watermark metadata.
- SSIS packages historically used a similar "control table" pattern with Execute SQL Tasks.
- Airflow DAGs often keep watermark state in Airflow Variables or an external metadata table for the same reason.

### 4. HOW — build it in ADF Studio
1. Create the control table in Azure SQL DB:
   ```sql
   CREATE TABLE dbo.WatermarkTable (
       TableName        NVARCHAR(128) PRIMARY KEY,
       WatermarkValue    DATETIME2 NOT NULL
   );
   INSERT INTO dbo.WatermarkTable VALUES ('Orders', '2015-01-01T00:00:00');
   ```
2. Create the update stored procedure:
   ```sql
   CREATE PROCEDURE dbo.usp_UpdateWatermark
       @TableName NVARCHAR(128),
       @NewWatermarkValue DATETIME2
   AS
   BEGIN
       UPDATE dbo.WatermarkTable
       SET WatermarkValue = @NewWatermarkValue
       WHERE TableName = @TableName;
   END
   ```
3. In `PL_I3_WatermarkIncrementalLoad`, add a **Lookup** activity `LK_GetOldWatermark` before the Copy activity:
   - Source dataset: `DS_SQL_Orders` linked service, but pointed at the control table — easiest is a separate dataset `DS_SQL_WatermarkTable`.
   - Use query: **Query** → `SELECT WatermarkValue FROM dbo.WatermarkTable WHERE TableName = 'Orders'`
   - **First row only**: checked.
4. Add a second Lookup `LK_GetNewWatermark` to snapshot "now" as the upper bound, run in parallel or right after:
   - Query: `SELECT MAX(LastModifiedUTC) AS NewWatermarkValue FROM dbo.Orders WHERE LastModifiedUTC <= SYSUTCDATETIME()`
   - First row only: checked.
5. Wire `LK_GetOldWatermark` → `LK_GetNewWatermark` → `CP_CopyIncrementalOrders` (On Success arrows), referencing both Lookups' outputs in the Copy activity's source query as shown in subtopic 1.
6. After the Copy activity succeeds, add a **Stored Procedure** activity `SP_UpdateWatermark`:
   - Linked service: `LS_AzureSQL_AdfLearning`
   - Stored procedure name: `dbo.usp_UpdateWatermark`
   - Import parameter → set `@TableName` = `Orders`, `@NewWatermarkValue` = `@{activity('LK_GetNewWatermark').output.firstRow.NewWatermarkValue}`
   - Connect Copy → On Success → this Stored Procedure activity.

### 5. EDGE CASES & gotchas
- **Updating the watermark before confirming the load actually landed safely is the #1 bug.** Only wire the Stored Procedure activity off the Copy activity's **Success** path, never in parallel — if you update the watermark and then the Copy fails or partially loads, your next run will silently skip the missed rows forever.
- **Non-idempotent watermark updates on retry.** If a pipeline run fails after the Copy succeeds but before the Stored Procedure runs, and you manually rerun the whole pipeline, `LK_GetNewWatermark` will recompute a new (later) `MAX`, and you'll safely just extend the window — this is fine and is *why* recomputing the upper bound live (rather than hardcoding it) is safer than it looks.
- **Lookup activity has a 5,000-row / 4 MB response size limit** by default — never use Lookup to pull the actual data rows, only ever to pull small control values or a handful of config rows. This trips people up when they try to "Lookup" a large staging table instead of using Copy.
- **Parameterize `TableName`** from day one even though this module only has one table — every real ADF estate has 20+ incremental tables sharing this exact same control-table pattern, driven by a metadata-driven pipeline (this is exactly the "ForEach over a control table" pattern you'll want for the capstone).
- **Interview angle:** "What happens if the pipeline fails between the Copy and the watermark update?" — correct answer: nothing bad, because the next run's `WHERE > oldWatermark` will simply re-pull the same window; this is why the Copy activity's write step (subtopic 10, idempotency) must itself be safe to repeat (upsert, not blind insert) — otherwise you'd get duplicate rows on that retry.

---

## Subtopic 3 — Delta/Incremental Copy Activity Design

### 1. WHAT
This is the pattern-level design of the whole Copy activity around incremental extraction: source query shape, sink write behavior (append vs upsert), staging strategy, and how to structure the ADLS landing path so each incremental run doesn't overwrite the last one.

### 2. WHY
Getting the *filter* right (subtopics 1–2) is only half the job. If your sink blindly appends every incremental Copy's output into the same file/table with no dedup strategy, and a row gets updated twice between runs, you now have three copies of "the same" logical row sitting in your raw zone with no way to know which is current without additional logic downstream. Delta/incremental copy *design* is about making the end-to-end shape of the pipeline (source filter + sink write mode + partitioning of landed files) coherent, not just the SQL filter.

### 3. WHERE ELSE it applies
- Data lake "raw/bronze" zone design in a medallion architecture — the same append-only-with-timestamped-folder pattern is standard in Databricks bronze layers.
- Streaming ingestion (Event Hubs → ADLS) uses the same "one folder per time-window batch" idea, just triggered continuously instead of on a schedule.

### 4. HOW — build it in ADF Studio
1. Sink dataset for the raw landing zone: **Author** → **Datasets** → **+ New** → **Azure Data Lake Storage Gen2** → **DelimitedText** (or Parquet — prefer Parquet for anything beyond a learning exercise) → name `DS_ADLS_OrdersIncremental`.
2. Set the file path to be **dynamic per run** so each run's extract lands in its own folder, which makes debugging and reprocessing trivial:
   - Linked service: your ADLS Gen2 linked service.
   - File path: click the dataset → **Parameters** tab → add parameter `RunDate` (String).
   - **Connection** tab → Directory: `raw/I3-incremental-cdc/orders/@{dataset().RunDate}` → File name: leave blank for auto-generated part files, or set `orders_@{dataset().RunDate}.parquet`.
3. Back in the Copy activity `CP_CopyIncrementalOrders` → **Sink** tab → dataset properties → set `RunDate` = `@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd-HHmmss')`.
4. **Copy behavior:** for a landing zone that's purely additive history, leave default (no merge). If instead you're copying straight into another SQL table as a staging step for upsert (subtopics 6–8), set Sink type to **Azure SQL Database** and Copy behavior isn't relevant — you'd instead use **Upsert** write behavior directly in the Sink tab (available for SQL sinks): Write behavior → **Upsert** → specify key column(s) (e.g. `OrderID`).
5. Enable **staging** if copying between two cloud stores with different formats to speed up and reduce compute on the self-hosted IR (Settings tab → Enable staging → point at a Blob/ADLS staging container) — not strictly required at your data volume but worth knowing where the toggle lives.

### 5. EDGE CASES & gotchas
- **Small-file problem.** If your incremental window is tiny (a handful of rows every 15 minutes), a "one folder per run" landing strategy creates thousands of tiny files over a year, which kills downstream Spark/SQL read performance. Production mitigation: land incrementally, then run a periodic compaction/OPTIMIZE job — mention this is exactly why Databricks Delta Lake's `OPTIMIZE` command exists.
- **Upsert write behavior for SQL sinks requires the sink table to have a defined key** — ADF actually creates a staging table and does a `MERGE` under the hood, which requires the service principal/SQL user to have `CREATE TABLE` rights in the target schema; a common failure is a locked-down production DB user lacking this and the pipeline failing with a permissions error that looks unrelated to "upsert."
- **Schema drift between runs.** If the source table gets a new column mid-project and your dataset schema is "imported"/fixed rather than using schema drift, new columns silently get dropped on copy. Enable **Allow schema drift** in Mapping Data Flows if you're using them downstream of the raw copy, or keep Copy activity schema mapping loose (auto-mapping) for the raw/bronze layer.
- **Interview angle:** "Append-only landing vs upsert-on-write — when would you choose each?" — Append-only/immutable raw history is preferred for auditability and reprocessing (you can always replay); upsert-on-write is preferred when the sink is a serving/curated table that consumers query directly and can't tolerate duplicates.

---

## Subtopic 4 — ADF Native Change Data Capture (CDC) Resource

### 1. WHAT
Since 2023, ADF Studio has a first-class **Change Data Capture** resource (a distinct object type in the Author blade — not a Copy activity, not a Data Flow — its own top-level artifact) that continuously monitors a source for inserts/updates/deletes and lands the *net changes* into a sink, without you hand-writing watermark logic at all.

### 2. WHY
Hand-rolled watermark patterns (subtopics 1–2) can't detect **deletes** (a deleted row simply vanishes — there's no "modified date" to filter on) and require a well-behaved audit column that not every source has. The native CDC resource solves both: it captures inserts, updates, *and* deletes as an explicit changefeed, and for supported connectors it can use the database's own native change-tracking mechanism instead of relying on application-level columns.

### 3. WHERE ELSE it applies
- This is conceptually the same idea as Debezium/Kafka Connect CDC connectors in the broader data engineering world, Databricks' `cdc_flow`/`APPLY CHANGES INTO` in Delta Live Tables, and Fivetran's log-based CDC connectors — "native CDC resource" is ADF's managed version of a pattern every modern ELT tool now offers.

### 4. HOW — build it in ADF Studio
**⚠ VERIFY IN PORTAL** — this is the feature most likely to have moved menu location or gained new connector support since training-data time; the object type itself (a top-level "Change Data Capture" artifact) has existed since 2023 GA, so the concept is stable even if a submenu label shifted.

1. ADF Studio → **Author** blade → look for a **"Change Data Capture"** entry alongside Pipelines/Datasets/Data flows in the left factory resources tree (sometimes grouped under a "+" → "Change Data Capture" menu rather than its own top-level icon).
2. **+ New Change Data Capture (Preview/GA)**.
3. **Source(s):** pick your source linked service/table(s) — for our module, `LS_AzureSQL_AdfLearning` → `dbo.Orders`. You can add multiple source tables to one CDC resource if they share a linked service.
4. **Targets:** pick sink — e.g., a Delta table in ADLS, or another Azure SQL table — map source columns to target columns (auto-mapping by name is default).
5. **Column mapping / key columns:** confirm `OrderID` as the key so updates/deletes resolve against the right target row.
6. **Latency / trigger:** choose either a **real-time** continuous mode or a scheduled minimum-latency window (e.g., every 15 minutes) — this determines the underlying compute cost, since CDC resources run on a managed Integration Runtime continuously or on a schedule, similar to a mapping data flow's cluster.
7. **Publish** the CDC resource — it then runs independently of your pipelines (it is *not* invoked as a pipeline activity; it's its own scheduled/continuous object), landing net-changed rows with `__$operation`-style metadata columns (insert/update/delete flags) into the target.

### 5. EDGE CASES & gotchas
- **This is a billable, continuously-running (or scheduled) compute resource**, not a free metadata feature — treat it like a mapping data flow cluster for cost purposes. **Cost control: pause or delete the CDC resource the moment you're done practicing this subtopic** (Author → Change Data Capture → select it → Delete, or Stop if a stop/pause action is exposed for your ADF version).
- **Source connector support is a specific, limited list** (Azure SQL DB, SQL MI, Cosmos DB, Snowflake as source at various points) — it is **not** universally available for every connector ADF otherwise supports for Copy activity. Always check the current supported-source list before assuming you can CDC-enable an arbitrary source.
- **This is a separate mechanism from SQL Server's own "Change Data Capture" database feature** (the `sys.sp_cdc_enable_table` T-SQL feature) — confusingly similar name, different layer. ADF's CDC *resource* can, depending on connector, either use the database's native CDC/Change Tracking under the hood, or implement its own delta detection — this distinction is exactly what subtopic 5 covers.
- **Interview angle:** "Why would you use the ADF CDC resource instead of a watermark pipeline?" — correct answer: when you need delete-detection, when the source has no reliable audit column, or when you want continuous/near-real-time propagation instead of batch-scheduled pipeline runs.

---

## Subtopic 5 — CDC Connectors (SQL, Cosmos DB)

### 1. WHAT
The specific mechanics of how the native CDC resource (subtopic 4) actually detects changes differ by source connector: for **Azure SQL DB/SQL MI**, ADF can leverage the database's native **Change Tracking** or **Change Data Capture** feature (two different SQL Server features with overlapping names — Change Tracking gives you "what rows changed" without before/after values; native SQL CDC gives you full before/after row history via capture tables). For **Cosmos DB**, ADF uses Cosmos's built-in **Change Feed**, which is an append-only log of document changes per container.

### 2. WHY
Each source database exposes change information differently because their internal storage engines differ — SQL Server can tail its transaction log or maintain shadow "CT"/capture tables; Cosmos DB, being a distributed document store, exposes changes as a partition-ordered feed instead. ADF's CDC connector layer exists so you don't have to hand-write log-tailing or change-feed-consumption code yourself — you just point ADF at the source and it speaks each engine's native change protocol.

### 3. WHERE ELSE it applies
- SQL Server's Change Tracking/CDC features are also consumed directly by SSIS, Debezium, and Qlik Replicate outside of ADF.
- Cosmos DB Change Feed is a general-purpose primitive also consumed directly via the Cosmos SDK, Azure Functions Cosmos DB triggers, and Spark's Cosmos DB connector — it is not an ADF-specific concept.

### 4. HOW — build it in ADF Studio
**For SQL sources:**
1. Enable Change Tracking at the database level (cheaper/simpler than full CDC, sufficient if you don't need before/after values):
   ```sql
   ALTER DATABASE sqldb-adf-learning SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);
   ALTER TABLE dbo.Orders ENABLE CHANGE_TRACKING;
   ```
   Or, for full native CDC with before/after row images (requires SQL Agent, so **not available on Azure SQL DB serverless single-database** without Elastic Jobs/alternative scheduling — this is a real limitation worth knowing):
   ```sql
   EXEC sys.sp_cdc_enable_db;
   EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='Orders', @role_name=NULL;
   ```
2. In the ADF CDC resource (subtopic 4), when you select `LS_AzureSQL_AdfLearning` → `dbo.Orders` as a source, ADF Studio auto-detects that Change Tracking/CDC is enabled and offers it as the change-detection mechanism; if neither is enabled, ADF's CDC resource falls back to its own internal delta-detection (still functional, but loses guaranteed delete-detection quality compared to native CT/CDC).

**For Cosmos DB sources:**
1. No explicit "enable" step needed — every Cosmos DB container has Change Feed on by default.
2. In the CDC resource's source picker, choose your Cosmos DB linked service/container; ADF reads from the container's Change Feed starting either from "now" or "beginning" depending on the configuration you pick at CDC-resource creation time.

### 5. EDGE CASES & gotchas
- **Change Tracking has a retention window (`CHANGE_RETENTION`)** — if your pipeline/CDC resource is paused longer than that window, you permanently lose the ability to know what changed in the gap, and must fall back to a full reload. This is a real production incident pattern: "pipeline was broken for 10 days, retention was 7 days, we had to full-reload."
- **Native SQL CDC's dependency on SQL Agent is a genuine Azure SQL DB limitation** — Agent-based capture jobs don't run the same way on single databases as they do on a full VM/Managed Instance; this is a common "why doesn't CDC work the way the docs say" support question, and the practical workaround on Azure SQL DB is usually Change Tracking (no Agent dependency) rather than full CDC.
- **Cosmos DB Change Feed does not capture deletes by default** (a deleted document simply stops appearing in the feed) — if you need delete-detection on Cosmos, you must implement a soft-delete pattern (a `isDeleted` flag document update) upstream, since the feed itself can't tell you "this document was removed."
- **Interview angle:** "Why might Change Tracking be preferred over full CDC on Azure SQL DB?" — correct answer: no SQL Agent dependency, lower storage overhead (no capture tables holding full row images), simpler retention model — traded off against not getting full before/after column-level history, which full CDC does give you.

---

## Module I3 Progress Tracker — Part 1

**Done (Part 1):**
- [x] Module setup (Azure SQL DB provisioning, cost warnings, git branch, dataset load)
- [x] Subtopic 1 — High-watermark column pattern
- [x] Subtopic 2 — Watermark table read/update via Lookup + Stored Procedure
- [x] Subtopic 3 — Delta/incremental Copy activity design
- [x] Subtopic 4 — ADF native Change Data Capture (CDC) resource
- [x] Subtopic 5 — CDC connectors (SQL, Cosmos DB)

**Remaining (Part 2):**
- [ ] Subtopic 6 — Merge/upsert loading via Data Flow Alter Row
- [ ] Subtopic 7 — Slowly Changing Dimension Type 1 orchestration
- [ ] Subtopic 8 — Slowly Changing Dimension Type 2 orchestration
- [ ] Subtopic 9 — Full-load vs incremental-load pipeline switch pattern
- [ ] Subtopic 10 — Idempotent reruns for incremental pipelines
- [ ] Mastery check: recap, 20–25 practice questions, CDC mini-pipeline build target, "ready for next module" checklist
- [ ] End-of-module git export + cleanup/pause steps

**Continuation instruction to paste back to me:**
> Continue Module I3, Part 2. Cover remaining subtopics 6–10 (Merge/upsert via Alter Row, SCD1, SCD2, full-vs-incremental switch pattern, idempotent reruns), then close the module with the mastery check, git export steps, and cleanup/cost-pause steps.
