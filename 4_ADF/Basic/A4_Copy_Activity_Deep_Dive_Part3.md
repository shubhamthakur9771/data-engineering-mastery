# Module A4: Copy Activity Deep Dive — Part 3 of 3 (Final Part)

> Continuing from Part 2 (subtopics 5–9). This part covers **subtopics 10–14** and closes out the module:
> 10. Compression codec settings
> 11. Sink write behavior (insert/upsert/overwrite)
> 12. Pre-copy script
> 13. Column mapping expressions
> 14. Copy activity monitoring metrics (throughput, rows copied)
> — plus cleanup, git export, full recap, practice questions, practice target, and readiness checklist.

For subtopics 11–12 you'll need the optional Azure SQL DB from Part 1's setup. If you skipped it, do it now (Part 1, Section 0.1) — it's needed to demonstrate upsert/overwrite/pre-copy script properly, since these are database-sink-specific concepts that Blob/ADLS sinks don't fully support.

---

## 10. Compression Codec Settings

### 10.1 WHAT
Compression settings let the Copy activity **compress data on write** and/or **decompress data on read**, using a codec you choose per dataset (source and/or sink independently): common options are **GZip, Deflate, BZip2, ZipDeflate,** and (for Binary format specifically) simply passing through an already-compressed file untouched. You configure this on the **dataset's** Connection/Format settings (not on the Copy activity itself) — each side (source dataset, sink dataset) has its own independent compression type + compression level (Optimal / Fastest) setting.

### 10.2 WHY
Compression is a direct trade of **CPU time** for **storage cost and network transfer time** — smaller files mean cheaper storage, faster transfer across network hops (especially relevant with staged copy, subtopic 8, or any cross-region movement), but cost CPU cycles to compress/decompress. In production, this matters enormously at scale: compressing a nightly multi-GB export before it lands in cold/archive storage, or decompressing a partner's `.gz`-delivered daily file automatically as part of ingestion instead of requiring a separate manual unzip step, are both everyday real patterns.

### 10.3 WHERE ELSE
- **Parquet and ORC** (columnar formats you'll meet properly in later Intermediate modules) have compression **built into the format itself** (usually Snappy or GZip by default) — this is a different, format-native layer of compression distinct from the codec setting discussed here, which applies to the file *container* (relevant mainly for DelimitedText/JSON/Binary formats).
- **S3/Redshift pipelines** commonly compress files with GZip before upload for the same storage-cost and transfer-speed reasons — this is a universal cloud data engineering habit, not ADF-specific.
- Interview-relevant: understanding *why* Parquet is often preferred over compressed CSV (columnar compression is far more effective than row-based text compression because columns of similar data compress better together) is a strong, common data-engineering interview topic that connects directly back to this subtopic.

### 10.4 HOW — Step by Step in ADF Studio

1. Duplicate `PL_A4_BasicCopy_CustomersCsv` as `PL_A4_Compression_Demo`.
2. Select the Copy activity → **Sink** tab → click **Open** on the sink dataset (or edit it directly).
3. In the dataset's **Connection** tab, find **Compression type** dropdown (near the file path settings) → select **GZip**. A **Compression level** dropdown appears — choose **Optimal** (better compression ratio, more CPU) vs **Fastest** (less compression, less CPU) — pick **Optimal** for this exercise.
4. Save, go back to the pipeline, run (Debug).
5. Open the sink folder in Storage Browser — the output file should now have a `.gz` extension appended automatically (e.g., `customers_copy.csv.gz`) and be visibly smaller in byte size than the uncompressed Part 1 version.
6. Now build the **reverse** direction: create a new pipeline `PL_A4_Decompress_Demo` with a **source** dataset pointing at that same `.gz` file with **Compression type = GZip** set on the source side, and a **sink** dataset with **no compression** (plain DelimitedText). Run it — confirm the output is decompressed, readable plain CSV, proving ADF transparently decompresses on read when you tell it the source is compressed.
7. Try **BZip2** on a duplicate run and compare resulting file sizes and run durations between GZip and BZip2 for your tiny sample file — at this data size the difference will be negligible, but note the mechanic (BZip2 generally compresses tighter but slower than GZip; document this as a fact to remember rather than something you'll visibly observe on a KB-sized file).

### 10.5 EDGE CASES & Gotchas
- **Compression is a dataset-level setting, easy to forget exists**: because it's not on the Copy activity's own Source/Sink/Mapping/Settings tabs but buried inside the *dataset's* connection settings, it's commonly overlooked — if you're troubleshooting "why is my output file `.gz` when I didn't ask for that," check the dataset, not the activity.
- **Compression + Binary format**: if your source file is *already* compressed (e.g., a `.zip` a partner delivered) and you copy it via **Binary** format (subtopic 9) with **no** compression codec set on the dataset, ADF moves the compressed file byte-for-byte untouched — it does NOT unzip it. To have ADF actually decompress during copy, you must set the source dataset's compression type explicitly to match (e.g., ZipDeflate for a `.zip`), which only works for formats ADF recognizes; some archive/compression combinations (e.g., multi-file `.zip` archives containing several unrelated files) are not always cleanly "copy activity decompressible" and may require a different approach (custom activity, Azure Function) — know this limitation exists rather than assuming ADF handles every compression flavor.
- **Compression ratio depends heavily on data shape**: highly repetitive/text-heavy data (like this module's CSVs) compresses extremely well; already-compressed or high-entropy binary data (images, encrypted files) barely compresses at all and you'll waste CPU cycles for near-zero size reduction — don't blindly compress everything by default; check whether it's actually helping for your specific data.
- **Staged copy (subtopic 8) interaction**: compressing the *staged* intermediate file (separate compression setting available specifically within staging configuration) reduces the storage/transfer cost of that intermediate hop specifically — a subtlety worth remembering: staging compression and source/sink dataset compression are configured in different places and can be used independently or together.
- **Downstream tool compatibility**: a `.gz` file lands correctly for tools that auto-detect compression (Databricks, most modern readers), but if a downstream legacy process expects a plain `.csv` and isn't compression-aware, blindly enabling compression breaks their ingestion — always confirm the consuming system's expectations before adding compression to a sink dataset in a real pipeline.

---

## 11. Sink Write Behavior (Insert / Upsert / Overwrite)

### 11.1 WHAT
**Write behavior** is a sink-side setting, available specifically for **database-family sinks** (SQL Server, Azure SQL DB, Azure SQL MI, Synapse dedicated pools/Fabric Warehouse, PostgreSQL, Salesforce, and similar) that controls how incoming rows interact with rows that may already exist in the destination table:
- **Insert / Bulk insert** (the default for most connectors): every source row is appended as a new row, with no attempt to check for existing matches — fastest option, but will violate a primary key constraint (and trigger fault tolerance skip behavior, subtopic 5) if duplicates collide with existing keys.
- **Upsert**: (cite index="15-1">used when your source data contains both inserts and updates</cite> — rows matching an existing key get updated in place, rows with no match get inserted as new; ADF implements this by (cite index="15-1">natively loading data into a database temporary table and then updating the sink table if the key exists, otherwise inserting new data</cite>.
- **Overwrite**: reload an entire table/dimension fresh each run (cite index="15-1">used when you want to reload an entire dimension table each time</cite> — typically implemented in practice via a **pre-copy script** (subtopic 12) that truncates the table immediately before the copy writes fresh rows, since "Overwrite" isn't always a single dedicated dropdown value on every connector — it's often achieved by combining plain Insert write behavior with a `TRUNCATE TABLE` pre-copy script.

### 11.2 WHY
This is the single most consequential setting for correctness in any database-sink pipeline — get it wrong and you either duplicate every row on every rerun (Insert used where Upsert was needed), silently fail on every rerun after the first (Insert into a table with a primary key, no fault tolerance), or accidentally wipe and reload a table that should have been incrementally appended (Overwrite used where Upsert or Insert was correct). Choosing the right write behavior is directly tied to your **load pattern** decision (full load vs. incremental load vs. slowly-changing-dimension load) — a foundational data warehousing concept that recurs throughout the rest of your Intermediate roadmap (especially incremental load / watermarking modules).

### 11.3 WHERE ELSE
- **dbt's `incremental` materialization** (`unique_key` + merge strategy) is conceptually identical to ADF's Upsert — same problem, different tool's vocabulary.
- **Snowflake's `MERGE INTO`** and standard SQL `MERGE` statements are literally what ADF's upsert mechanism is implementing under the hood via its temp-table-then-merge pattern.
- **Slowly Changing Dimension (SCD) patterns** in classic data warehousing (Type 1 = overwrite/update in place, Type 2 = insert new versioned rows, never update) map directly onto these write-behavior choices — SCD Type 1 ≈ Upsert, and understanding this connection is a strong signal in a data engineering interview about warehousing fundamentals.

### 11.4 HOW — Step by Step in ADF Studio

*(Requires the optional Azure SQL DB from Part 1. If you skipped it, set it up now before continuing.)*

1. In your `sqldb-adf-learning-dev` database, use the **Query editor** (Portal → your SQL DB → Query editor (preview), sign in with SQL auth) to create a target table:
```sql
CREATE TABLE dbo.Customers (
    CustomerID INT PRIMARY KEY,
    FirstName NVARCHAR(100),
    LastName NVARCHAR(100),
    Email NVARCHAR(200),
    SignupDate DATE,
    Country NVARCHAR(100)
);
```
2. Back in ADF Studio, create pipeline `PL_A4_WriteBehavior_Insert`.
3. Copy activity → **Source**: reuse `DS_ADLS_A4_Customers_Src` (the clean `customers.csv` from Part 1).
4. **Sink**: new dataset → Azure SQL Database → create new Linked Service `LS_AzureSQL_adflearningdev` (server name, database name, SQL auth login/password from Part 1 setup) → Table: `dbo.Customers`. Name dataset `DS_AzureSQL_A4_Customers_Sink`.
5. **Mapping** → Import schemas → confirm columns align.
6. **Settings** tab → **Write behavior**: leave as default **Insert**. Run (Debug) — 5 rows should insert successfully.
7. **Run it again immediately, unchanged.** It should now **fail** on the primary key violation for all 5 rows (since `CustomerID` is a primary key and Insert doesn't check for existing rows) — this is the exact failure mode described in subtopic 5's fault tolerance discussion; if you'd enabled "Skip incompatible rows," this second run would instead silently skip all 5 duplicate rows rather than failing outright. Try that variation too if you want to see it firsthand.
8. Truncate the table (`TRUNCATE TABLE dbo.Customers;` in Query editor) to reset, then build a second pipeline `PL_A4_WriteBehavior_Upsert`:
   - Same source/sink datasets.
   - **Settings** tab → **Write behavior: Upsert**.
   - A new field appears: **Key columns** — select `CustomerID` (the field(s) ADF uses to detect "does this row already exist").
   - Run once (5 rows inserted, since table is empty). Then **edit** `customers.csv` locally to change one existing customer's `Country` value and add one brand-new row (CustomerID 11), re-upload, and rerun — confirm the changed row was **updated in place** (not duplicated) and the new row was **inserted** — this is the upsert behavior working correctly.
9. Build a third pipeline `PL_A4_WriteBehavior_Overwrite` demonstrating the common "Overwrite" pattern via pre-copy script — this naturally leads into subtopic 12 below, since Overwrite for most connectors is implemented *as* a pre-copy script rather than its own dropdown value.

### 11.5 EDGE CASES & Gotchas
- **"Overwrite" is not universally a single dropdown option** — it's connector-dependent. Some connectors expose an explicit "Overwrite" write behavior; many (including standard Azure SQL DB) achieve the same effect via plain Insert + a `TRUNCATE`/`DELETE` pre-copy script instead. Don't assume every sink type has an identical menu — always check what the specific connector you're using actually offers.
- **Upsert requires a genuinely unique key** — if your chosen key column(s) aren't actually unique in the source (duplicate CustomerIDs within the *same* source file), upsert behavior against those duplicates becomes ambiguous/unpredictable (typically last-row-wins within that batch, but don't rely on this without testing your specific connector's documented behavior).
- **Upsert performance cost**: (cite index="15-1">ADF implements upsert by loading into a temporary table first, then merging into the real sink table</cite> — meaning upsert is inherently more expensive (extra temp table I/O, an extra MERGE-style operation) than a plain bulk Insert. Don't default to Upsert "just to be safe" on a pipeline you know is doing a pure first-time full load — that's needless overhead; use Insert (or Overwrite pattern) for genuine full/fresh loads and reserve Upsert specifically for genuinely incremental change-capture scenarios.
- **Connector-specific write behavior naming varies**: Salesforce's sink property is literally called (cite index="12-1">writeBehavior, defaulting to Insert, with a separate externalIdFieldName property specifying which field acts as the upsert key (defaulting to the standard 'Id' column)</cite> — different field names/defaults per connector; always check the specific connector's docs rather than assuming Azure SQL's exact UI/field names transfer identically everywhere.
- **Pre-copy script + Overwrite pattern risk**: a `TRUNCATE`-based "overwrite" pipeline that fails **after** truncating but **before** the copy write completes leaves the destination table **empty** until the next successful run — a real production risk for any dashboard/report reading that table live. Production-grade overwrite patterns typically write to a **staging table** first, then swap/rename or do the truncate-and-load inside a single transaction — a pattern you'll build properly in a later Intermediate module on incremental/full-load patterns; for now, just know this raw truncate-then-copy approach has that specific window-of-emptiness risk.

---

## 12. Pre-Copy Script

### 12.1 WHAT
The **pre-copy script** is a SQL statement (cite index="19-1,16-1">that runs on the sink database before the copy activity writes any data</cite> — (cite index="16-1">a common use case is truncating the destination table to get a clean full load, for example running `TRUNCATE TABLE dbo.sales_staging` before writing today's snapshot</cite>. It's configured directly on the Copy activity's **Sink** tab (only visible/available for database-family sinks) as a free-text SQL field.

### 12.2 WHY
This is the standard mechanism for implementing **clean full-reload patterns** (truncate-then-load, as discussed in subtopic 11), **staging-table cleanup** before a batch lands, or any other sink-side SQL prep step (dropping/disabling indexes before a bulk load for speed, then re-enabling after — an advanced but real production performance pattern) that needs to happen *exactly once, immediately before* the actual data write, orchestrated automatically as part of the same activity rather than requiring a separate upstream "Script" or "Stored Procedure" activity.

### 12.3 WHERE ELSE
- **dbt's `pre-hook`/`post-hook` configs** on a model are the direct SQL-first-tool equivalent of this same "run SQL immediately before/after the main operation" pattern.
- **SSIS's "Execute SQL Task" placed immediately before a Data Flow Task** achieves the identical outcome in the older on-prem tool — same production need, same shape of solution, different UI.
- Index management (drop-before-load, rebuild-after-load) for bulk-loading performance is a classic DBA/data-warehousing technique that long predates cloud ETL tools entirely — pre-copy script is just where that technique plugs into ADF specifically.

### 12.4 HOW — Step by Step in ADF Studio

1. Build `PL_A4_WriteBehavior_Overwrite` (referenced at the end of subtopic 11).
2. Copy activity → **Source**: `DS_ADLS_A4_Customers_Src`. **Sink**: `DS_AzureSQL_A4_Customers_Sink`, **Write behavior: Insert** (plain insert — the truncate is what makes this behave like "overwrite").
3. **Sink** tab → find **Pre-copy script** field → enter:
```sql
TRUNCATE TABLE dbo.Customers;
```
4. Run (Debug). Confirm via Query editor that the table was emptied then repopulated with exactly the 5 fresh rows from `customers.csv` — rerun the same pipeline multiple times in a row and confirm the row count **never grows** (proving true overwrite semantics, unlike plain Insert from subtopic 11 which failed on rerun, or Upsert which merges rather than replaces).
5. Try a slightly more advanced pre-copy script to see it's genuinely arbitrary SQL, not a special restricted mini-language:
```sql
IF OBJECT_ID('dbo.Customers_Audit', 'U') IS NULL
CREATE TABLE dbo.Customers_Audit (LoadTime DATETIME DEFAULT GETDATE(), RowsBefore INT);
INSERT INTO dbo.Customers_Audit (RowsBefore) SELECT COUNT(*) FROM dbo.Customers;
TRUNCATE TABLE dbo.Customers;
```
Run it, then query `dbo.Customers_Audit` to confirm your pre-copy script logic executed exactly as written — this demonstrates the field accepts multi-statement, genuinely production-useful SQL (audit logging alongside the truncate), not just a single canned command.

### 12.5 EDGE CASES & Gotchas
- **Pre-copy script runs once per activity run, not once per file/row/partition** — even with a multi-file source and high parallelism, the pre-copy script fires exactly once at the start of the sink write phase, not once per parallel writer thread; don't write pre-copy SQL that assumes it might run multiple times concurrently.
- **Performance impact is real and monitorable**: (cite index="18-1">if a pre-copy script takes a long time to run on the sink database, that shows up as its own distinct duration in the troubleshooting/monitoring output</cite>, and Microsoft's own guidance is to tune the script logic itself or involve your database team if it's slow — meaning a slow pre-copy script (e.g., a poorly-indexed `DELETE` instead of `TRUNCATE`, or an expensive audit-log join) can dominate your total pipeline duration even though "the copy" itself is fast; subtopic 14's monitoring will show you this breakdown explicitly.
- **No built-in rollback if the pre-copy script succeeds but the subsequent copy fails**: if your script truncates the table and the copy write then fails (network blip, bad data, whatever), the table is left empty — same window-of-emptiness risk flagged in subtopic 11, worth re-emphasizing here since this is literally where that risk originates mechanically.
- **SQL injection-style risk if the script is built dynamically from pipeline parameters**: if you ever parameterize the pre-copy script text using pipeline parameters/expressions (e.g., a dynamic table name), treat that with the same care as any dynamic SQL construction in application code — validate/whitelist inputs rather than directly concatenating unchecked parameter values into the script string, especially if any parameter value could originate from an external or user-controlled trigger.
- **Not every connector supports pre-copy script**: it's a **database-sink-specific** feature; file-based sinks (Blob, ADLS DelimitedText/JSON/Parquet/Binary) simply don't have this field at all — if you don't see it, you're likely looking at a file sink rather than a database sink.

---

## 13. Column Mapping Expressions

### 13.1 WHAT
Beyond simple name-to-name schema mapping (subtopic 3), the Copy activity's Mapping tab (via **"Add dynamic content"** on a mapping row, or the **Advanced editor**/JSON view) supports **expressions** — meaning a sink column's value doesn't have to come from exactly one matching source column; it can be a **static value**, a **system variable** (pipeline name, pipeline run ID, execution timestamp), a **duplicated source column** (same source field written to two different sink columns), or — for file-based sources specifically — (cite index="19-1,20-1">the relative file path stored as an additional string column, useful for tracing which physical file each row originated from</cite>.

### 13.2 WHY
Raw source data almost never arrives with every column you actually need downstream — you frequently need **lineage/audit columns** (which pipeline run loaded this row, when, from which source file) baked directly into the sink table for traceability, debugging, and data governance, without building a separate transformation step just for that. This is also how you handle "the source doesn't have a column my sink requires" (e.g., a sink table with a mandatory `LoadDate` column that no source file will ever naturally contain) without resorting to a full Mapping Data Flow when a simple expression is all you need.

### 13.3 WHERE ELSE
- **dbt's `{{ this.name }}` / `{{ run_started_at }}` macros** used to stamp load metadata into a model's output table are the SQL-first-tool version of exactly this pattern.
- **Spark's `input_file_name()` function** does precisely what ADF's "store the relative file path as an additional column" feature does — same lineage-tracking need, same solution shape, different tool.
- Any real data platform with an audit/lineage requirement (increasingly the norm under data governance regulations) needs *some* mechanism for "which run/file/timestamp produced this row" — column mapping expressions are ADF's lightweight answer to that need without requiring a full transformation layer.

### 13.4 HOW — Step by Step in ADF Studio

1. Duplicate `PL_A4_BasicCopy_CustomersCsv` as `PL_A4_ColumnExpressions_Demo`.
2. First, extend the sink SQL table (if using the SQL sink from subtopics 11–12) to accept two new audit columns:
```sql
ALTER TABLE dbo.Customers ADD LoadedByPipeline NVARCHAR(200), LoadTimestamp DATETIME;
```
(If you're staying Blob-to-Blob only, you can achieve the same demo with a DelimitedText sink — the new mapped columns will simply appear as extra CSV columns instead.)
3. Copy activity → **Source** tab → look for **"Additional columns"** section (near the bottom of the Source tab, separate from Mapping) → click **+ New**:
   - **Name**: `SourceFilePath`, **Value**: from the dropdown choose **"$$FILEPATH"** (ADF's reserved token for the relative source file path) — this is exactly the (cite index="19-1">relative file path as an additional data column</cite> pattern described in Microsoft's own docs.
   - **Name**: `LoadedByPipeline`, **Value**: click the expression/dynamic-content icon, enter `@pipeline().Pipeline` (a system variable returning the current pipeline's name).
   - **Name**: `LoadTimestamp`, **Value**: expression `@utcnow()`.
4. Go to **Mapping** tab → **Import schemas** again — the three additional columns you just defined now appear as extra "source" fields available to map, exactly like real source columns. Map `SourceFilePath` → a sink column (or a new CSV column), `LoadedByPipeline` → `LoadedByPipeline`, `LoadTimestamp` → `LoadTimestamp`.
5. Run (Debug). Confirm the sink now contains your 5 real data columns plus 3 populated audit columns — every row correctly stamped with the actual source file's relative path, the literal pipeline name, and the UTC run timestamp.
6. As a variant, try **duplicating** an existing source column into two different sink columns (e.g., map `Email` to both a sink `Email` column and a sink `ContactInfo` column) — confirm both sink columns end up with identical values, demonstrating that one source field can legally feed multiple sink destinations simultaneously.

### 13.5 EDGE CASES & Gotchas
- **"Additional columns" (subtopic-13 mechanism) live on the Source tab, not the Mapping tab** — a common point of confusion; you *define* the extra values on Source, then *map* them like any other field on the Mapping tab afterward. Forgetting the second step means the additional column is defined but never actually lands in the sink.
- **$$FILEPATH only makes sense for file-based sources** — it will be irrelevant/unavailable if your source is a database table or API rather than a file store, since there's no "file path" concept for those sources.
- **Expressions here are the same ADF expression language used everywhere else in the platform** (pipeline expressions, dynamic content in any activity field) — system variables like `@pipeline().RunId`, `@pipeline().TriggerTime`, functions like `@utcnow()`, `@concat()` all work identically here as they do in any other dynamic-content field across ADF, so what you learn here transfers directly to Control Flow modules later in your roadmap.
- **This feature requires the newer dataset model** — (cite index="19-1,20-1">if the Additional columns option isn't visible in the UI, Microsoft's own guidance is to try creating a new dataset</cite>, since older/legacy dataset objects created before this feature shipped may not expose it; if you built your datasets very early in A1 and don't see this option, recreate the dataset rather than assuming the feature doesn't exist.
- **Not a substitute for real transformation logic**: column mapping expressions are deliberately lightweight (static values, system variables, file path, column duplication) — anything requiring actual computation (string parsing, conditional logic, joins, aggregation) is out of scope for plain Copy activity and requires a Mapping Data Flow or a Databricks notebook instead (both covered later in your roadmap). Don't try to force complex business logic into this mechanism.

---

## 14. Copy Activity Monitoring Metrics (Throughput, Rows Copied)

### 14.1 WHAT
Every Copy activity run produces a rich set of monitoring data, accessible via **Monitor hub → Pipeline runs → [click a run] → [click the Copy activity]**, showing at minimum: **duration, data read/written (volume), rows read/written/skipped, throughput (MB/s or rows/s), used DIUs, used parallel copy degree**, and a **duration breakdown** across phases (queuing time, time to first byte from source, transfer time, and — as seen in subtopic 12 — pre-copy script time if applicable). Clicking the small "eyeglasses"/details icon on a completed activity opens this full visual breakdown; the same data is also available as raw JSON via the activity's output.

### 14.2 WHY
This is the **entire diagnostic toolkit** for everything covered in subtopics 6–9 and 12 — you cannot responsibly tune DIU, parallel copy, staging, or diagnose a slow pre-copy script without reading these metrics first. In a real job, "the nightly load pipeline is taking 4 hours instead of 45 minutes, go find out why" is a question you answer by opening this exact monitoring view, not by guessing. It's also your primary evidence source for any capacity-planning or cost conversation ("we need higher DIU for this specific pipeline because monitoring shows X").

### 14.3 WHERE ELSE
- **Spark UI's stage/task breakdown** (DAG visualization, shuffle read/write metrics, task duration histograms) is the direct equivalent in the Databricks/Spark world — same diagnostic philosophy (break total time into phases, find the actual bottleneck phase), different tool's UI.
- **Snowflake Query Profile** and **SQL Server's Execution Plan** serve the same "don't guess, look at the actual breakdown" purpose for query-level tuning — this "always check the monitoring/profiling output before tuning" discipline is a universal data engineering habit, not an ADF quirk.
- Nearly every "tell me about a time you improved pipeline performance" behavioral interview question expects you to describe *reading monitoring data first*, then tuning based on evidence — exactly the workflow this subtopic teaches.

### 14.4 HOW — Step by Step in ADF Studio

1. Go to **Monitor** hub (clock icon, left nav) → **Pipeline runs** tab.
2. Find any of your A4 pipeline runs from Parts 1–3 (use the date filter/search if the list is long) → click the pipeline run name to drill in.
3. You'll see a Gantt-style view of every activity in that run. Click on your **Copy activity's** row.
4. A panel/icon (magnifying glass or "Details" link) opens the **Copy activity monitoring view** — this shows:
   - **Summary numbers**: data read, data written, rows read, rows written, rows skipped (ties directly back to subtopic 5's fault tolerance runs — go re-open one of those specific runs now and confirm the skipped-row count matches what you observed earlier), duration, throughput.
   - **Duration breakdown chart**: visually shows how total time split across queuing, source read, sink write, and (if applicable) pre-copy script phases — go re-open your subtopic 12 pre-copy script run and confirm you can see that phase's time called out distinctly, exactly as Microsoft's own troubleshooting guidance describes: (cite index="18-1">a long "Pre-copy script" duration specifically means the precopy script running on the sink database is what's taking the time, distinct from a long "Transfer - Time to first byte" duration, which instead points at the source query itself being slow to return data.</cite>
5. Go back through **every** run you produced across Parts 1–3 of this module and, for at least 5 of them, write down (in your own README/notes) the actual: rows copied, duration, throughput, DIU used, parallel copy degree used. This retrospective pass is deliberately part of the exercise — it's how you build the habit of *always* checking monitoring output rather than only trusting a green checkmark.
6. Explore **Monitor → Alerts & metrics** (separate from per-run monitoring) briefly — this is where you'd set up **factory-level alerting** (e.g., "alert me if any pipeline run fails" or "alert if DIU consumption spikes") for production use; not required hands-on for this module, but know it exists as the next layer beyond per-run inspection.

### 14.5 EDGE CASES & Gotchas
- **Throughput numbers are noisy for tiny files**: your sample datasets in this module are KB-sized — real DIU/parallelism tuning signal only becomes meaningful at GB+ scale; don't over-interpret small differences in these numbers for your practice files. This is exactly why the "How" section above asked you to also test with your multi-file `orders/` folder, which is closer (though still small) to a real differentiated pattern.
- **"Succeeded" status can still hide a problem**: a run showing green with **rows skipped > 0** (fault tolerance) or an unexpectedly low **rows written** count compared to your known source row count is a "succeeded but wrong" scenario — always cross-check the actual row counts against your expectation, never just the status color, a direct callback to the subtopic 5 gotcha about silent data loss.
- **Time to first byte vs. transfer time distinction matters for diagnosis**: (cite index="18-1">a long time-to-first-byte specifically indicates the source-side query/read itself is slow — potentially due to source contention, a non-optimal query, or how the data is physically stored — and the fix lives on the source side (or with whoever manages that source), not in ADF's DIU/parallelism settings</cite>. Don't waste time tuning DIU/parallel copy if the monitoring output shows the bottleneck is actually source-side query latency — that's a different fix entirely (query optimization, source indexing, contacting the source system's owning team).
- **Historical run retention**: pipeline run monitoring data isn't kept forever by default (retention is a factory-level setting, typically 45 days by default) — for genuine long-term trend analysis in a real production factory, metrics need to be exported to **Azure Monitor / Log Analytics** for durable storage and dashboarding; the in-Studio Monitor view is great for recent/ad hoc diagnosis but isn't a permanent historical record on its own.
- **`disableMetricsCollection`**: some connector sink definitions expose a property to explicitly turn off detailed data-store metrics collection for that sink (cite index="11-1">as documented for connectors like Azure Database for PostgreSQL</cite> — worth knowing this exists so you don't get confused in a real project if a colleague's pipeline is *missing* granular metrics that should otherwise be there; check whether this flag was set before assuming a monitoring bug.

---

## MODULE END

### Cleanup / Pause Steps

Run through this before stepping away so you're not billed for anything sitting idle:

1. **Azure SQL Database (if you provisioned one for this module):**
   - If on **serverless** with auto-pause: it should already auto-pause after your configured idle window (compute cost drops to ~$0), but confirm: Portal → your SQL DB → check status shows **Paused**. If not paused and you're done experimenting, manually pause via **Overview → Pause** (serverless tier) or, if not on serverless, scale down to the lowest DTU/vCore tier, or delete the database entirely if you don't plan to reuse it in a later module (`DROP DATABASE` via Query editor, or delete via Portal — note this is destructive, so only do this if you've exported your schema/notes to git first, see below).
   - Storage cost still accrues even when compute is paused — if you're fully done with SQL for the foreseeable roadmap, delete the SQL server + database entirely via Portal → resource → **Delete**.
2. **Storage account (`stadflearningdev`)**: no action needed — Blob/ADLS storage itself doesn't have an "idle compute" cost the way SQL DB does; you're only billed for actual bytes stored (tiny for this module) and transactions (already incurred, trivial). No cleanup required unless you want to delete the `A4-copy-activity/sink/` test outputs to tidy up — optional, not a cost concern.
3. **Data Factory itself (`adf-learning-dev`)**: no idle compute cost exists for the factory object itself when pipelines aren't actively running — nothing to pause here. Just make sure you haven't left any **triggers** active/started on any A4 pipeline (you shouldn't have created any triggered runs in this module, but double-check **Manage → Triggers** shows nothing in "Started" state that could fire and rerun unexpectedly).
4. **Pipelines/activities themselves**: no cost while sitting idle/published, unpublished, or in Debug-only state — only actual runs cost money (DIU-hours + storage transactions), and those were all small in this module.

### Git / GitHub — End of Module

**Export from ADF Studio:**
1. If you're using **Git mode** (repository-connected factory): your work has already been auto-committed to `feature/A4-copy-activity-deep-dive` as you clicked **Save** throughout the module (Git mode saves directly to your feature branch instead of "Publish"). Skip to step 3.
2. If you're in **Live mode** (no Git repo connected) and used **Publish all** instead: export manually — **Manage** hub → **ARM Template** → **Export ARM Template** — download the zip, extract it into your local repo clone.

**Files to place in your repo folder structure:**
```
/modules/A4-copy-activity-deep-dive/
    /pipelines/
        PL_A4_BasicCopy_CustomersCsv.json
        PL_A4_CopyBehavior_Orders.json
        PL_A4_FaultTolerance_DirtyCustomers.json
        PL_A4_DIU_Tuning.json
        PL_A4_ParallelCopy_Tuning.json
        PL_A4_StagedCopy_Demo.json
        PL_A4_BinaryCopy_Demo.json
        PL_A4_Compression_Demo.json
        PL_A4_Decompress_Demo.json
        PL_A4_WriteBehavior_Insert.json
        PL_A4_WriteBehavior_Upsert.json
        PL_A4_WriteBehavior_Overwrite.json
        PL_A4_ColumnExpressions_Demo.json
    /datasets/
        (all DS_ definitions used above)
    /linked-services/
        (LS_ADLS_stadflearningdev.json, LS_AzureSQL_adflearningdev.json if created)
    /sql/
        create_customers_table.sql
        write_behavior_test_scripts.sql
    /sample-data/
        customers.csv, customers_dirty.csv, orders/2023/*.csv, orders/2024/*.csv
    README.md   (your monitoring-metrics notes from subtopic 14, plus a short module summary)
```

**Git commands:**
```bash
git add modules/A4-copy-activity-deep-dive/
git commit -m "A4: Copy Activity Deep Dive - all 14 subtopics complete with hands-on exercises"
git push origin feature/A4-copy-activity-deep-dive
```

**PR / merge into main:**
1. Open a Pull Request on GitHub: base `main` ← compare `feature/A4-copy-activity-deep-dive`.
2. Title: `A4: Copy Activity Deep Dive`. Description: paste in the recap checklist below as your PR description so it's a durable record of what this module covered.
3. Merge (squash or regular merge, your preference) into `main` once you're satisfied everything's captured.
4. Locally: `git checkout main && git pull origin main` to sync, then delete the local feature branch if you want: `git branch -d feature/A4-copy-activity-deep-dive`.

---

## Full Recap — All 14 Subtopics Covered

1. ✅ Copy activity source/sink configuration — the universal 3-part shape (Source, Sink, Mapping/Settings) every Copy activity follows.
2. ✅ Supported connectors overview — 90+ connectors across file/relational/NoSQL/SaaS/big-data families; self-hosted IR for private-network sources.
3. ✅ Schema mapping (auto vs explicit) — name-based auto mapping, ordinal fallback, and manual override for renames/drops/reordering.
4. ✅ Copy behavior: preserve/flatten/merge hierarchy — controlling how multi-file/folder sources land in file-based sinks.
5. ✅ Fault tolerance & skip incompatible rows — surviving bad rows/files without killing the whole run, plus reject logging.
6. ✅ Performance: Data Integration Units (DIU) — the compute budget lever, 4–256 range, Auto vs manual, per-scenario ceilings.
7. ✅ Performance: parallel copies & degree of copy parallelism — the concurrency lever that exploits the DIU/node budget.
8. ✅ Staged copy via Blob — intermediate hop for connectivity gaps and sink-side bulk-load optimization (e.g., PolyBase).
9. ✅ Binary copy — byte-for-byte file relocation with no schema/parsing overhead.
10. ✅ Compression codec settings — GZip/Deflate/BZip2/ZipDeflate, dataset-level, compress-on-write and decompress-on-read.
11. ✅ Sink write behavior (insert/upsert/overwrite) — the most consequential correctness setting for any database sink.
12. ✅ Pre-copy script — arbitrary SQL run once before the sink write, the mechanism behind most "overwrite" patterns.
13. ✅ Column mapping expressions — additional columns (file path, system variables, static values, duplicated columns) beyond simple name mapping.
14. ✅ Copy activity monitoring metrics — throughput, rows read/written/skipped, duration breakdown; the diagnostic toolkit tying subtopics 6–9 and 12 together.

---

## 10–15 Unseen Scenario-Based Practice Questions

*(No answers provided — self-test, then verify against what you built in this module.)*

1. A copy activity into a SQL table with a primary key succeeds on its first run but fails on every subsequent identical rerun. What's happening, and what are two different ways to fix it depending on the intended semantics?
2. You set DIU to 256 on a copy from a single 500MB CSV file and see no speed improvement over DIU=8. Why, precisely?
3. A colleague's pipeline shows "Succeeded" every night, but a stakeholder reports the destination table has fewer rows than the source file. What are the two most likely settings-related causes, and how would you confirm which one it is?
4. You need to copy a folder of 50 partitioned Parquet files into a single merged file for a data science team. Which copy behavior setting do you use, and what's the main performance tradeoff of that choice versus preserving hierarchy?
5. Your source is an on-prem SQL Server behind a corporate firewall. What Integration Runtime type is required, and what's the operational tradeoff of that choice compared to using the default Azure IR?
6. Explain the difference between "Time to first byte" being long versus "Transfer" duration being long in the monitoring breakdown, and what each implies about where to focus tuning effort.
7. You want every row landed in a sink table to record which physical source file it came from. Which feature do you use, and on which tab of the Copy activity do you configure it?
8. A pipeline using Upsert write behavior is running noticeably slower than an equivalent pipeline using plain Insert on the same data volume. Is this expected, and why?
9. You enable "Skip incompatible rows" but see an empty reject-log file created even when zero rows were actually skipped. Is this a bug in your configuration?
10. Design a truncate-and-reload ("Overwrite") pattern for a dimension table using pre-copy script. What's the specific risk window this pattern introduces, and how might you eventually mitigate it (conceptually, even if you haven't built the full solution yet)?
11. Why might a compression codec setting drastically shrink a CSV file but do almost nothing for a `.jpg` image copied via Binary format?
12. Explain why "Additional columns" (like $$FILEPATH or @utcnow()) are configured on the Source tab, while the actual mapping of those extra fields to the sink happens on the Mapping tab — why isn't it all in one place?
13. You're asked to bulk-load a large fact table into a Synapse dedicated pool as fast as possible. Which two Copy activity features from this module would you specifically reach for together, and why does combining them make sense here?
14. A Copy activity's Mapping tab shows all columns auto-mapped and green, but after running, a downstream report shows a column full of unexpected NULLs. What are two distinct root causes covered in this module that could each explain this independently?
15. You're troubleshooting a slow nightly load and the monitoring view shows a large "Pre-copy script" duration segment. Whose problem is this most likely to be — the ADF pipeline design, or something else — and who would you loop in to fix it?

## Practice Target — Mini-Pipelines to Build

Per your roadmap's Practice Target (35–40 Copy activity exercises + 3 mini file-transfer pipelines), you've already built roughly 13 discrete Copy activities across Parts 1–3 covering every subtopic. To reach the full target, build these **3 mini file-transfer pipelines**, each combining multiple subtopics end-to-end (not single-concept demos like above):

1. **"Full Ingestion Pipeline"**: source = multi-file `orders/` folder (wildcard + recursive) → fault tolerance enabled with logging → GZip compression on sink → preserve hierarchy → tuned DIU/parallel copy based on values you observed in subtopic 14 monitoring → additional columns for `$$FILEPATH` and `@utcnow()` load-timestamp.
2. **"SQL Warehouse Load Pipeline"**: source = `customers.csv` → staged copy via Blob → pre-copy script (truncate + audit insert) → Upsert write behavior with `CustomerID` key → column mapping expression stamping `LoadedByPipeline`.
3. **"Binary Archive Pipeline"**: source = all sample files (CSV and any other file type you want to add) copied via Binary format → flatten hierarchy → BZip2 compression → fault tolerance for file-level errors enabled — simulating a raw-archive/cold-storage landing pattern.

Then expand your 13 existing single-concept Copy activities into the remaining 35–40 range by rerunning each with at least one varied parameter (different DIU value, different write behavior, different compression codec) and noting the resulting monitoring metrics each time — this "same activity, varied setting, observed effect" repetition is itself the fastest way to internalize subtopics 6, 7, 10, and 11 specifically.

## "You Are Ready for the Next Module If..." Checklist

- [ ] You can explain, without looking anything up, the difference between DIU and degree of parallel copy, and which one to check first when diagnosing a slow copy.
- [ ] You can correctly predict, for a given source/sink pair, whether "Copy behavior" (preserve/flatten/merge) will even appear as an option.
- [ ] You've personally seen a Copy activity **fail** due to fault tolerance being off, and **succeed with skipped rows** due to it being on — not just read about the difference.
- [ ] You can explain why Upsert is slower than plain Insert, in terms of what ADF actually does under the hood.
- [ ] You know where pre-copy script fits in a truncate-and-reload pattern, and can name the specific risk window it introduces.
- [ ] You can open the Monitor hub for any of your own runs and correctly read rows read/written/skipped, throughput, and the duration phase breakdown without guidance.
- [ ] You understand why binary copy disables Mapping, and can name at least two features it consequently makes unavailable.
- [ ] You've completed and pushed all 3 mini file-transfer pipelines from the Practice Target, each combining at least 4 different A4 subtopics in one pipeline.
- [ ] Your `/modules/A4-copy-activity-deep-dive/` folder is merged into `main` with pipeline JSON, sample data, SQL scripts, and a README.

If all boxes are checked, you're ready for **A5** — paste your next module's content whenever you're ready, and I'll begin the same structured teaching pattern (WHAT/WHY/WHERE/HOW/EDGE CASES per subtopic, resource/git/dataset setup at the start, cleanup/export/mastery-check at the end).

---

*File 3 of 3 for Module A4. Save this as `A4_Copy_Activity_Deep_Dive_Part3.md` in `/modules/A4-copy-activity-deep-dive/`. This completes Module A4.*
