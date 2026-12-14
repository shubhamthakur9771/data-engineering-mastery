# Module A8 — Reading, Writing & File Format Handling
### PART 2 of 2

> Continues directly from Part 1. Same conventions: RG `rg-adf-learning`, ADF `adf-learning-dev`, Storage `stadflearningdev`, branch `feature/a8-file-formats`.

---

## SUBTOPIC 8 — Compression Types (gzip, snappy, deflate)

### 1. WHAT
Compression codecs shrink file size for storage/transfer cost and (sometimes) I/O speed. ADF exposes compression as a setting at the **dataset level** (for DelimitedText/JSON) and as a **format-specific codec** for binary columnar/row formats (Parquet: snappy/gzip/none; Avro: deflate/snappy/xz; ORC: none/zlib/snappy).

### 2. WHY
Compression choice is a genuine engineering trade-off, not a "pick the smallest file" checkbox: some codecs are **splittable** (a distributed engine can start N parallel readers on chunks of one file) and some are **not** (must be read start-to-finish by a single worker). Picking wrong tanks parallelism on large files — a real production performance bug, not a cosmetic one.

### 3. WHERE ELSE it applies
- Spark/Databricks `spark.read` codec options — identical splittability rules apply.
- Hive/Presto/Athena table storage format choices.
- General file transfer/archival tooling (`gzip`, `.zip`, `.7z` for cold storage).

### 4. HOW — step by step in ADF Studio

**On a DelimitedText/JSON dataset:**
1. Open the dataset → **Connection** tab → **Compression type** dropdown: `None`, `bzip2`, `gzip`, `deflate`, `ZipDeflate`, `Snappy`, `lz4` (availability varies slightly by connector/format combination).
2. **Compression level** (where shown): `Optimal` (best ratio, slower) vs `Fastest` (less compression, faster).
3. This can be overridden per-Copy-Activity in the Source/Sink tab even if the dataset default differs — useful when a folder mixes `.csv` and `.csv.gz` and you parameterize the dataset's compression type with a pipeline parameter.

**On Parquet dataset:** Connection tab → **Compression codec**: `none`, `gzip`, `snappy` (default).

**On Avro dataset:** Connection tab → **Compression codec**: `none`, `deflate`, `snappy`, `xz`.

**On ORC dataset:** format settings expose `none`, `zlib`, `snappy` (default) — LZO listed as a codec type in the spec but not usable for read/write via Copy Activity, per Subtopic 7.

**Hands-on exercise (reuses A8 sample data, Option a):**
1. Build `PL_A8_CompressionTest`: Copy Activity, Source = `DS_DelimitedText_A8_Sample`, Sink = a new DelimitedText dataset `DS_DelimitedText_A8_Gzip` pointing to `curated/a8/compression/gzip/`, Sink dataset Compression type = `gzip`.
2. Duplicate the pipeline/sink for `snappy` output at `curated/a8/compression/snappy/` — note snappy is *not* available as a DelimitedText compression option in classic Copy Activity for all connectors (it's much more common on Parquet/Avro); if the dropdown doesn't offer it for DelimitedText, that itself is the lesson — snappy is primarily a **columnar-binary-format** codec, not a general text codec, in ADF's implementation.
3. Compare output file sizes in Storage browser: raw CSV vs `.csv.gz` — you should see a meaningful size reduction (small demo files won't show dramatic ratios, but the mechanism is proven).

### 5. EDGE CASES & gotchas
- **Splittability is the #1 interview/production issue**: `gzip` on DelimitedText is **not splittable** — a single large `.csv.gz` file forces one worker to process the whole file serially, killing parallelism on big files. `Snappy` (used on Parquet/Avro) IS splittable at the block level within those formats' internal structure. This is why **Parquet+snappy** is the standard "big data" combo, while raw gzip-CSV is fine only for small-to-medium files or single-threaded downstream consumption.
- **Double compression waste**: compressing an already-columnar+compressed Parquet file with an additional outer `gzip` wrapper (some people try this) gains almost nothing and adds CPU cost — don't double-wrap.
- **Decompression cost on read**: highly-compressed files (bzip2, "Optimal" level) cost more CPU to decompress on every read — for frequently-queried curated data, a lighter/faster codec (snappy) often beats a smaller-but-slower one (gzip Optimal) for overall pipeline SLA.
- **Mismatched extension vs actual compression**: if a vendor sends a file named `.csv` that is secretly gzip-compressed content (or vice versa), auto-detection can fail — always confirm actual byte content, not just rely on file extension, and set Compression type explicitly rather than "Default/Auto" in ambiguous vendor-feed scenarios.
- **Interview angle:** "Why would Parquet+Snappy usually outperform CSV+Gzip for the same dataset at scale?" → Answer: columnar storage (fewer bytes read for narrow queries) + block-level splittable compression (parallel reads) vs row-based storage + non-splittable compression (forced serial single-threaded read of the whole file).

---

## SUBTOPIC 9 — Schema Drift Basics

### 1. WHAT
Schema drift is when the structure of incoming data changes between runs, or between files/rows in the same run, without you changing your pipeline — new columns appear, columns disappear, column order changes, or data types shift. ADF Mapping Data Flows have an explicit **"Allow schema drift"** toggle on Source (and related behavior on Sink) to handle this gracefully instead of erroring.

### 2. WHY
Source systems change constantly in the real world: a vendor adds a new field to their export, an API adds a new attribute, a business team renames a column in their manual upload. Pipelines that hard-fail on any unexpected column are fragile and generate constant on-call pages. Understanding drift handling is what separates a "toy pipeline" from a production-grade ingestion framework.

### 3. WHERE ELSE it applies
- Databricks Auto Loader's `schemaEvolutionMode` — conceptually identical problem, different tool.
- Delta Lake's `mergeSchema` write option (directly related to the Delta subtopic in Part 1).
- Any schema-on-read big data system (Hive, Presto) where the underlying files can outpace the declared table DDL.
- API contract versioning in general software engineering (backward/forward compatibility).

### 4. HOW — step by step in ADF Studio

1. In a Data Flow, click the **Source** transformation → **Source options** tab → toggle **Allow schema drift: ON**. This tells ADF: "columns not in my declared/imported schema are OK — pass them through as drifted columns instead of erroring."
2. Toggle **Validate schema: OFF** (default) — if turned ON, ADF will actively FAIL the run when the incoming schema doesn't exactly match the imported projection; this is the opposite of drift tolerance and is used when you *want* strict contract enforcement instead.
3. To actually **use** drifted (unforeseen) columns downstream, since they don't have fixed column names in your visual mapping, use a **Derived Column** or **Select** transformation with drift-handling expression functions:
   - `byName('columnName')` — reference a specific drifted column by name even though it wasn't in your original projection.
   - `byPosition(n)` — reference by ordinal position.
   - `columnNames()` in combination with a **map/reduce**-style pattern for fully dynamic "process every column, known or not" logic.
4. In the **Sink**, also enable **Allow schema drift** if you want newly-appeared source columns to actually get written out (e.g., to a Delta sink with schema evolution) rather than silently dropped at the mapping boundary.
5. **Auto-mapping vs Fixed mapping** on the Sink's Mapping tab: "Auto mapping" (default toggle ON) lets new columns flow through by name-matching automatically; switching to fixed/manual mapping means you must explicitly add a mapping row for every new column — which defeats drift tolerance, so leave Auto Mapping ON when embracing drift.

**Hands-on exercise (Option a, tiny inline dataset to force drift on purpose):**
Create two versions of a small JSON/CSV file, e.g. `orders_v1.csv` (`OrderID,CustomerName,Amount`) and `orders_v2.csv` (`OrderID,CustomerName,Amount,DiscountCode` — one new column). Run the same Data Flow against both files with Allow Schema Drift ON and confirm `DiscountCode` flows through on v2 without a pipeline change, and is simply absent (not an error) on v1.

### 5. EDGE CASES & gotchas
- **Drift ≠ free lunch**: enabling drift tolerance means you must actively design your Derived Column logic to *use* `byName()`/`columnNames()` patterns if you want drifted data to reach the sink meaningfully — simply turning the toggle on without any downstream handling often just means new columns silently vanish at a fixed-mapping sink.
- **Type drift is sneakier than column drift**: a column that used to be integer suddenly containing text (e.g. `"N/A"` in an Amount field) is also a form of drift, but the toggle is really designed for *structural* (column presence) drift — *type* drift usually needs an explicit `try_cast()`/pattern-matching Derived Column defensively, not just the Allow Schema Drift toggle.
- **Performance cost**: fully dynamic "process any column dynamically" patterns (`columnNames()` + iteration) are more expensive at Spark-execution time than a fixed, explicit mapping — only pay this cost where you genuinely expect drift, not on every pipeline by default.
- **Delta sink interaction** (ties back to Part 1, Subtopic 6): drift + Delta's own `mergeSchema` behavior can interact in surprising ways during UPSERT operations — as shown in Part 1's edge case, upsert's UPDATE clause does not automatically pick up a newly-derived column just because drift is allowed; explicit mapping is still required there.
- **Interview angle:** "How would you design a pipeline that keeps working when the source team adds a new column without notice?" → Answer: enable Allow Schema Drift on Source, use `byName()`/dynamic Derived Column patterns to future-proof transformation logic, keep Sink Auto Mapping ON (or target a schema-evolution-capable sink like Delta with `mergeSchema`), and add monitoring/alerting on *unexpected* drift so it's visible even though the pipeline doesn't hard-fail.

---

## SUBTOPIC 10 — File Partition Output Naming Patterns

### 1. WHAT
When ADF writes output files (Parquet/Avro/ORC/Delimited from Data Flows especially, since the underlying Spark engine writes in parallel), it produces multiple **part files** under a folder rather than one single file, and it can additionally organize output into **partitioned subfolders** (e.g. `year=2026/month=09/day=09/`) — the classic **Hive-style partitioning** convention.

### 2. WHY
Partitioned output folders let downstream query engines (Synapse Serverless, Databricks, partition pruning in Spark/Hive) **skip entire folders** that don't match a query's filter (`WHERE year=2026 AND month=9`), turning a full-table scan into a scan of just the relevant partition — often a 10-100x performance/cost improvement at real data volumes. Predictable naming also makes downstream orchestration (e.g., "process only today's partition") trivial to parameterize.

### 3. WHERE ELSE it applies
- Hive/Presto/Athena "partition columns" derived directly from folder structure (`key=value` naming is a Hive convention, not ADF-specific).
- Databricks `partitionBy()` when writing Delta/Parquet tables — same naming convention.
- Log Analytics/Azure Diagnostic Settings export folder structures (`y=/m=/d=/h=`) follow a similar time-based partition idea.

### 4. HOW — step by step in ADF Studio

**A. Controlling part-file naming/count (Copy Activity):**
1. In a Copy Activity's **Sink** tab, **Max rows per file** — set a number (e.g. `50000`) to force splitting into multiple files instead of one giant file.
2. **File name prefix** — e.g. `orders_` produces `orders_00000.parquet`, `orders_00001.parquet`, etc. (pattern: `<fileNamePrefix>_00000.<fileExtension>`).
3. For a single deterministic output filename (small data only), leave "File path" pointing at a full file name instead of a folder.

**B. Hive-style partitioned output (Mapping Data Flow — this is the real production pattern):**
1. In a Data Flow **Sink**, go to **Settings** tab → **File name option**: choose **"Name folder as column data"** (or **Pattern**, depending on ADF Studio version's exact label) to have ADF write output into subfolders named after a column's value, e.g. selecting a `RegionCode` column here produces `output/RegionCode=South/`, `output/RegionCode=North/`.
3. For date-based partitioning, first add a **Derived Column** upstream to compute `year`, `month`, `day` columns (e.g. `year = year(currentTimestamp())`), then use those as the partition columns in Sink Settings.
4. Alternatively, use **"Partition option"** on the Sink's **Optimize** tab: **Round Robin**, **Hash**, **Dynamic Range**, or **Key** partitioning — this controls how Spark distributes rows across output files/partitions internally (a performance-tuning lever), distinct from the Hive-folder-naming feature above (a query-pruning/organizational lever). Both can be used together.

**C. Dynamic file naming via pipeline expressions (very common in production):**
- Parameterize the sink dataset's file path with pipeline expressions, e.g.:
  `@concat('curated/a8/partitioned/year=', formatDateTime(utcnow(),'yyyy'), '/month=', formatDateTime(utcnow(),'MM'), '/day=', formatDateTime(utcnow(),'dd'), '/')`
- This is set in the dataset's **Parameters** tab (define `p_year`, `p_month`, `p_day` string parameters) and referenced in the file path field as `@dataset().p_year` etc., with values supplied from the pipeline (often derived from `@pipeline().TriggerTime` or `@utcnow()`).

**Hands-on exercise (Option a):** Take `orders_sample.csv` from Part 1, add a `Region` column (South/North) to a couple of rows, and build a Data Flow that partitions Parquet output by `Region` into `curated/a8/partitioned/Region=South/` and `curated/a8/partitioned/Region=North/`. Verify in Storage browser.

### 5. EDGE CASES & gotchas
- **Cardinality explosion**: partitioning by a high-cardinality column (e.g. `CustomerID` with 2 million distinct values) creates millions of tiny folders/files — the "small files problem" again, but worse. Only partition by **low-cardinality, frequently-filtered** columns (date parts, region, status, category).
- **Partition column data type in folder name**: Hive-style partition folders are always **string-rendered** (`month=09` not `month=9` if you want lexical sort to match numeric sort) — pad with leading zeros deliberately in your Derived Column expression, or September (`09`) sorts before October (`10`) but *after* August (`08`) incorrectly if you ever produce unpadded `9`.
- **Downstream engine must actually understand the partition scheme**: writing `year=2026/month=09/` folders only gives query-pruning benefits if the consuming engine (Synapse Serverless `OPENROWSET` with `FILEPATH()`, Databricks external table with `partitionBy`) is explicitly told about the partition columns — ADF writing the folders alone doesn't magically register them as query-prunable partitions in every consumer.
- **Mixing partition strategies mid-project**: changing your partitioning scheme (e.g., switching from `region=` to `year=/month=`) after data already exists under the old scheme creates a folder structure downstream tools can't cleanly read as one table — plan the partition key **before** loading meaningful volume, changing it later is a full reload/migration exercise.
- **Interview angle:** "How would you organize output files so a BI team's queries filtering by month don't scan the whole lake?" → Answer: Hive-style partition folders (`year=/month=`) written via Data Flow sink partitioning, keyed on a genuinely low-cardinality, frequently-filtered column, with the consuming query engine's partition-pruning feature explicitly configured to recognize that folder structure.

---

## SUBTOPIC 11 — Wildcard File Paths & Folder Path Parameters

### 1. WHAT
Wildcard file paths let a single Copy Activity or Data Flow source match **many files at once** using `*` (any characters) and `?` (single character) patterns in the file name and/or folder path, instead of hardcoding one exact file. Folder path parameters let you make the *folder itself* dynamic (driven by pipeline parameters/variables) rather than the filename only.

### 2. WHY
Real ingestion almost never targets one fixed filename — you get `Sales_North.csv`, `Sales_South.csv` today and `Sales_East.csv` tomorrow when a new region launches, or files land in date-stamped folders (`/2026/09/09/`) that change every single day. (cite index="21-1">When a source system starts sending a new file (e.g., Sales_South.csv joins the existing Sales_North.csv), a wildcard-based pipeline (Sales_*.csv) automatically picks it up. You don't have to update a single line of code or deploy a new ARM template</cite> — this is the entire point: build once, ingest forever without redeployment.

### 3. WHERE ELSE it applies
- Any file-based connector: SFTP, FTP, Amazon S3, Google Cloud Storage, on-prem File System via Self-hosted IR.
- Shell scripting / Linux glob patterns — same `*`/`?` mental model.
- Databricks `spark.read` with wildcard paths (`dbfs:/mnt/raw/2026/*/*.csv`).

### 4. HOW — step by step in ADF Studio

**A. Wildcard file name (Copy Activity Source tab):**
1. Dataset: point at the base folder only (no specific filename), e.g. `raw/a8/wildcard/`.
2. Copy Activity → **Source** tab → **File path type**: choose **Wildcard file path** (instead of "File path in dataset" or "List of files").
3. **Wildcard folder path**: `a8/wildcard` (or leave blank if it's exactly the dataset's folder).
4. **Wildcard file name**: e.g. `Sales_*.csv` (matches `Sales_North.csv`, `Sales_South.csv`, ...), or `*.csv` for everything, or `Sales_??.csv` for exactly-2-char suffix files.
5. (cite index="21-1">If your Data Lake is organized by date (/year/month/day/), you can use wildcards in the folder path itself. Setting a path like raw/2024/*/* allows ADF to scan every month and every day within 2024 in a single execution</cite> — so wildcards work in **folder path segments** too, not just the filename.
6. **Recursive**: toggle ON to also match files in subfolders beneath the matched path.

**B. Folder path parameters (dataset-level, for pipeline-driven dynamic paths):**
1. Open the dataset → **Parameters** tab → **+ New** → add a string parameter, e.g. `p_folderDate`.
2. Go to **Connection** tab → in the folder path field, click into it and use **Add dynamic content** → reference `@dataset().p_folderDate` to build the path, e.g. `raw/a8/@{dataset().p_folderDate}/`.
3. In the pipeline's Copy Activity → Source → the dataset now shows a `p_folderDate` field to fill with pipeline-level dynamic content, e.g. `@formatDateTime(pipeline().TriggerTime,'yyyy/MM/dd')` — this is how you point at "today's date folder" without hardcoding, and it's the standard pattern for daily-batch landing zones.

**C. The critical distinction (important enough to call out explicitly):**
(cite index="21-1">One of the most common mistakes is confusing the Wildcard File Path with the File Filter. Wildcard File Path: This is used to find the files. It happens at the "discovery" phase. If you use * in the folder path, ADF has to "list" all directories, which can be slow if you have millions of files. Filter by Last Modified: This is often used alongside wildcards</cite> — wildcard = *which files exist that match this name pattern*; Filter by Last Modified (Subtopic 12) = *of those matched files, which ones are actually new since I last ran*. They solve different problems and are normally used **together**.

**Hands-on exercise (Option a, small inline files):** Upload `Sales_North.csv`, `Sales_South.csv`, and `Notes_Internal.txt` (a decoy, should NOT be matched) to `raw/a8/wildcard/`. Build `PL_A8_WildcardCopy` with wildcard file name `Sales_*.csv`, sink to `curated/a8/wildcard_out/`. Confirm only the two Sales files are copied, the `.txt` decoy is correctly excluded.

### 5. EDGE CASES & gotchas
- **Performance at scale**: (cite index="21-1">If you use * in the folder path, ADF has to "list" all directories, which can be slow if you have millions of files</cite> — a wildcard in the *folder* path is much more expensive to resolve than a wildcard in just the *filename* within one known folder, because ADF must enumerate every matching directory first. Prefer parameterizing a known folder structure (Section B above) over broad folder wildcards when volumes are large.
- **Accidentally matching too much**: `*.csv` in a shared landing zone can pick up files you didn't intend (e.g., a manually-dropped test file); prefer the most specific pattern that still tolerates legitimate variation (`Sales_*.csv` not `*.csv`).
- **Escaping literal `*`/`?` in filenames**: if an actual filename genuinely contains a literal `*` character (rare but possible from some export tools), ADF wildcard matching has no escape mechanism for that in the UI — such files would need the "List of files" option instead.
- **Wildcard + Binary vs Wildcard + typed formats**: wildcard matching works identically regardless of format (DelimitedText, JSON, Parquet, Binary) — it's a **file-discovery** feature layered on top of *any* format choice, not tied to one format.
- **Interview angle:** "Your pipeline needs to ingest CSVs that land daily in date-stamped folders, and the file count per day varies. How do you build this without redeploying every day?" → Answer: dataset with a folder-path parameter driven by `@formatDateTime(pipeline().TriggerTime,'yyyy/MM/dd')`, combined with a wildcard file name pattern (e.g. `*.csv`) inside that resolved folder, so both "which day" and "how many files that day" are handled dynamically.

---

## SUBTOPIC 12 — Incremental File Pickup via LastModified Filters

### 1. WHAT
"Filter by Last Modified" lets a Copy Activity source restrict which files it processes to only those whose `LastModifiedDate` file-system attribute falls within a specified UTC time window — the standard no-code mechanism for "only pick up files that are new since my last successful run."

### 2. WHY
Without this, every pipeline run would reprocess **every file ever landed** in the source folder — wasteful, slow, and often produces duplicate downstream records. Nearly every real batch ingestion pipeline needs an incremental strategy, and file-timestamp-based filtering is the simplest one available when you don't control the source system (i.e., you can't ask them to name files with a watermark or give you a change-data-capture feed).

### 3. WHERE ELSE it applies
- SFTP/FTP/File System connectors — (cite index="19-1">If its a file copy requirement to blob from SFTP, we can mention the file wildcard path and use the "Filter by Last modified date" fields in the source tab of the COPY Activity</cite>.
- Delete Activity also supports the same filter, e.g. for retention/cleanup jobs: (cite index="20-1">Filter by last modified - We can optionally files can be filtered by start time and end time</cite>.
- The general "high-watermark" incremental-load pattern used everywhere in data engineering (SQL `WHERE ModifiedDate > @lastWatermark`, CDC, Delta's `_metadata.file_modification_time` in Databricks Auto Loader) — file LastModified filtering is the file-based sibling of the same idea.

### 4. HOW — step by step in ADF Studio

**A. Static/manual window (quick demo, not yet dynamic):**
1. Copy Activity → **Source** tab → with Wildcard or folder-based file path type selected, expand **Filter by last modified** (or on the dataset, depending on connector version).
2. Set **Start time (UTC)** and **End time (UTC)** — e.g. (cite index="22-1">I will use the Filter by last modified property and set the start time (UTC) setting to the last 24 hours</cite> for a "just the last day" demo.
3. Debug/Run — only files whose LastModified falls in that window are copied.

**B. Dynamic, production-correct pattern — the official Microsoft "Copy new and changed files by LastModifiedDate" template:**
(cite index="24-1">This template first selects the new and changed files only by their attributes LastModifiedDate, and then copies those selected files from the data source store to the data destination store</cite>. (cite index="27-1">Navigate to the Template Gallery from the Author tab in Azure Data Factory, then choose the + button, Pipeline, and finally Template Gallery... Search for the template Copy new files only by LastModifiedDate, select it, and then select Continue</cite>.
1. Author → **+** → **Pipeline** → **Template Gallery** → search **"Copy new files only by LastModifiedDate"** → Continue.
2. The template exposes six parameters: (cite index="24-1">FolderPath_Source... Directory_Source... FolderPath_Destination... Directory_Destination... LastModified_From is used to select the files whose LastModifiedDate attribute is after or equal to this datetime value. In order to select the new files only, which hasn't been copied last time, this datetime value can be the time when the pipeline was triggered last time</cite>, and a corresponding `LastModified_To` upper bound (present time at trigger).
3. In practice, wire `LastModified_From` to `@pipeline().TriggerTime` from the **previous successful run** — this typically means storing the last successful run's trigger time somewhere durable (a small control/watermark table in SQL DB, or a JSON file in ADLS updated at the end of each run) and reading it back in as the new run's `LastModified_From`. The template itself doesn't persist state between runs automatically — **you** own the watermark storage.
4. Set `LastModified_To` to `@utcnow()` (or `@pipeline().TriggerTime`) so the window is "from last successful run until now."

**C. Manual ForEach-based pattern (more control, more steps — useful to understand what the template does under the hood):**
1. **Get Metadata** activity on the source folder → Field list: `Child Items` (returns list of file names) — note plain Get Metadata on a folder doesn't return per-file LastModified directly for every child; the common workaround per Microsoft Q&A guidance is: (cite index="26-1">You should have logic of filtering your last files first using GetMetaData activity, ForEach activity & IF activity etc. and then perform copy of that files alone</cite>.
2. **ForEach** over `Child Items` → inside, a **Get Metadata** on the individual file (Field: `Last Modified`) → **If Condition** comparing that timestamp against your stored watermark variable → **Copy Activity** only in the True branch.
3. This is more verbose than the wildcard+filter approach but gives full control (e.g., custom logging per file, per-file error isolation) — a natural stepping stone toward the "Handling corrupt/malformed files" subtopic next.

**Hands-on exercise (Option b — a real public dataset makes this concrete, since incremental pickup is best demonstrated with genuinely distinct "batches" landing at different times):**
Use the small, well-known **NYC Yellow Taxi trip data samples** (Parquet, monthly files, from the NYC TLC public dataset) — pick any 2-3 small monthly files (~40-90 MB each is typical, but you can also truncate to a tiny sample for practice). Direct source: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` (swap the year-month in the URL for other months, e.g. `2024-02`, `2024-03`).
1. Download 2-3 monthly files locally (or use a Web/HTTP-linked-service Copy Activity directly into ADLS if you want a fully cloud-native exercise).
2. Upload them into `raw/a8/incremental/` **at staggered times** (e.g., upload file 1 now, wait a few minutes, upload file 2, wait, upload file 3) to create genuinely different LastModified timestamps.
3. Run your LastModified-filtered pipeline once after only file 1 exists (should copy 1 file), then again after files 2 and 3 land (should copy only the new ones, not re-copy file 1) — this proves the incremental mechanism actually works, not just that it's configured.

### 5. EDGE CASES & gotchas
- **LastModified is a filesystem attribute, not a business/event date**: if a file is *re-uploaded* (same business date, but re-landed due to a resend/correction) without a name change, its LastModified updates and it WILL be re-picked-up by this filter — this can be desired (reprocess corrections) or a bug (unintended duplicate processing), depending on your requirements; know which behavior you actually want.
- **Clock skew / timezone bugs**: always use **UTC** consistently for both the filter bounds and your stored watermark — mixing local time and UTC is one of the most common incremental-pipeline bugs (files silently skipped or silently reprocessed near midnight boundaries).
- **FTP source limitation**: (cite index="26-1">Directly to load from FTP server using Last modified files files inside copy activity is not possible for FTP source at this moment</cite> — SFTP and File System support it natively, but plain FTP does not; for FTP you must fall back to the manual Get Metadata + ForEach + If pattern (Section C above).
- **Watermark storage is on you**: unlike a database's built-in change-tracking, ADF's file LastModified filter has **no built-in "last successful run" memory** — you must explicitly persist and retrieve the watermark (SQL control table, ADLS JSON file, or a Pipeline/Global parameter combined with a post-run "update watermark" step) or every run will use whatever static/expression value you hardcoded.
- **Interview angle:** "How do you avoid reprocessing the same files every day in a file-based ingestion pipeline?" → Answer: Filter by Last Modified (Start/End UTC) combined with wildcard file discovery, driven by a persisted watermark (typically the previous run's trigger time) rather than a hardcoded date — and be ready to explain the watermark-storage gap, since interviewers often probe exactly that "where do you store last run's time" detail.

---

## SUBTOPIC 13 — Handling Corrupt/Malformed Files

### 1. WHAT
This is the set of ADF features and design patterns for making a pipeline **resilient** when a file in a batch is unreadable, has the wrong format, has a broken encoding, or otherwise fails to parse — instead of the entire pipeline run failing because of one bad file among thousands of good ones.

### 2. WHY
At real volumes, some fraction of incoming files WILL be corrupt — a partial upload interrupted mid-transfer, a vendor accidentally sending a Word doc named `.csv`, a truncated Parquet footer from a crashed writer job. Production pipelines are judged heavily on **resilience**: does one bad file take down the whole nightly batch, or does it get quarantined while everything else proceeds? This subtopic is where "hobby pipeline" thinking ends and "production data engineer" thinking begins.

### 3. WHERE ELSE it applies
- Databricks Auto Loader's `badRecordsPath` / rescue-data-column pattern — same conceptual "quarantine, don't crash" philosophy.
- Any ETL tool's "dead letter queue" pattern (also used in Kafka/Event Hub consumers).
- General software engineering resilience patterns (circuit breakers, try/catch-and-continue loops).

### 4. HOW — step by step in ADF Studio

**A. Activity-level fault tolerance (Copy Activity built-in — the simplest lever):**
1. Copy Activity → **Settings** tab → **Fault tolerance** section → **Skip incompatible rows**: toggle ON. This lets row-level parse errors (e.g., a row with the wrong number of columns, a type-mismatch cell) be skipped instead of failing the whole activity.
2. **Enable logging**: point to a Storage location to write a log of exactly which rows/files were skipped and why — critical for actually knowing what got dropped rather than silently losing data.
3. Note this is **row-level** tolerance within a file that otherwise parses — it does not save you from a file that is *entirely* the wrong format (e.g., binary garbage where CSV was expected); that needs pipeline-level orchestration (below).

**B. Pipeline-level isolation pattern (per-file try/catch, the real production pattern):**
1. **Get Metadata** on the source folder (`Child Items`) → **ForEach** over the list (Sequential or set a reasonable batch count for parallelism).
2. Inside the ForEach, wrap the per-file **Copy Activity** with error handling using ADF's **"Activity on failure" path**: drag a second activity connector (red X icon) from the Copy Activity to a **"Move/Log to quarantine"** step — commonly a **Copy Activity in Binary mode** that moves the bad file as-is to `raw/a8/quarantine/`, plus a **Web Activity/Logic App/Teams webhook** to alert someone, or simply a **Set Variable**/**Append Variable** to accumulate a list of failed filenames for a summary email at the end.
3. Continue the ForEach loop regardless of one file's failure — ForEach in ADF, by default, does **not** stop on a single iteration's activity failure unless you explicitly configure "Batch count" concurrency in a way that surfaces the error as a whole-pipeline failure; check your ForEach's own failure-propagation behavior and add an explicit **success path continues** design (i.e., don't chain the whole downstream pipeline directly off the Copy Activity's success output alone if you want strict "keep going" semantics — many teams put the try/catch entirely inside the ForEach body).
4. At pipeline end, add a **summary step**: if any filenames were accumulated in the failure-list variable, send a notification (Web Activity to Logic App/Teams/Email connector) — "3 of 50 files failed to load, see quarantine folder," rather than a hard pipeline failure blocking the whole nightly batch.

**C. Pre-validation pattern (catch problems before the "real" copy):**
1. A lightweight **Get Metadata** activity with Field: **Exists** and/or **Size** can catch zero-byte files (a very common "corrupt" symptom — an interrupted upload leaves a 0KB file) before attempting a full parse.
2. For structural validation beyond size (e.g., "does this CSV actually have the expected header?"), a small **Lookup Activity** reading just the first row, or a **Data Flow** with `validateSchema: true` (opposite of the schema-drift-tolerant setting from Subtopic 9) can be used deliberately here — this is one of the few places you WANT strict validation instead of drift tolerance, because the goal is "detect and quarantine," not "silently proceed."

**Hands-on exercise (Option a, deliberately broken files):** Create three files in `raw/a8/corrupt/`: (1) a valid CSV, (2) a `.csv`-named file that's actually plain unstructured text ("This is not a CSV at all"), (3) a genuinely 0-byte file (create and immediately save empty). Build `PL_A8_CorruptFileHandling` with Get Metadata → ForEach → Copy (with Skip incompatible rows ON) → On-Failure path to a quarantine Copy (Binary) + an Append Variable logging the bad filename. Confirm the valid file loads, the two bad files land in quarantine, and the pipeline run **succeeds overall** rather than failing.

### 5. EDGE CASES & gotchas
- **"Skip incompatible rows" only helps ROW-level issues within an otherwise-parseable file** — a completely wrong format (binary data in a file ADF is told is JSON) will still throw a hard parse error at the file level; you need the pipeline-level quarantine pattern (Section B) for that class of failure, not the Copy Activity's row-skip setting.
- **Silent data loss risk**: enabling "Skip incompatible rows" without also enabling logging means you lose visibility into *what* was skipped — always pair fault tolerance with logging in any pipeline you'd call production-grade; an interviewer will specifically probe whether you log what you skip.
- **Quarantine folder growth**: a quarantine pattern without a periodic review/cleanup process becomes a silent graveyard of failed files nobody looks at — pair it with alerting (Section B step 4) and a recurring "review quarantine" operational habit, not just a one-time build.
- **Distinguishing "corrupt" from "legitimately empty"**: a 0-byte file might be corrupt (interrupted transfer) OR might be a legitimate "no data today" signal from a source system — know your source system's contract before treating all zero-byte files as errors; sometimes the correct action is "skip silently, this is expected," not "quarantine and alert."
- **Interview angle:** "A nightly batch of 200 vendor files sometimes includes one or two corrupt files. How do you ensure the other 198 still load successfully?" → Answer: ForEach-per-file pattern with Copy Activity's built-in fault tolerance (skip incompatible rows + logging) for row-level issues, combined with an on-failure quarantine branch (move the bad file, log the filename, continue the loop) for file-level failures, plus an end-of-run summary/alert — the whole design goal is "isolate the blast radius to one file," never let one bad file fail the whole batch.

---

## MODULE A8 END — Cleanup, Export & Git

### End-of-module cleanup / cost control
Good news again: nothing in A8 created a billable compute resource (no Databricks cluster, no SQL DB, no dedicated IR). Your only running costs are:
- **ADLS Gen2 storage** for the small sample files/folders created — negligible (a few KB–MB total). No action strictly required, but for tidiness:
  1. Storage browser → delete the `raw/a8/` and `curated/a8/` test folders **only if** you don't want to keep them for portfolio/reference purposes. Many learners keep A-series sample folders as a personal reference library since the cost is trivial — your call.
- **Data Flow debug sessions**: if you left a Data Flow **Debug** session running (used in Subtopics 2, 6, 9, 10, 13), it consumes a small Spark cluster **by the minute** while active — this is the one real "don't forget to turn this off" cost item in A8.
  - ADF Studio → top of the Data Flow canvas → **Data flow debug** toggle → turn **OFF** now if it's still on. Check the toggle state every time you finish a session — this is the single most common source of accidental ADF billing for learners.

### Git export & commit steps
1. From ADF Studio (Git mode) → **Author** → for each new pipeline/dataset/data flow created this module, they should already be auto-saved to your feature branch if Git integration is configured (Manage → Git configuration). Confirm via the **Source control** panel (branch icon, top left) that all new objects (`PL_A8_*`, `DS_*_A8_*`, `DF_A8_*`) show as pending/committed changes.
2. **Save all** (Studio toolbar) to ensure every open object is persisted to the branch.
3. Additionally export a portable copy for your `/modules/` folder in case you want a version outside of ADF's live Git integration:
   - **Manage** → **ARM template** → **Export ARM template** → download the zip.
   - Extract and place under `/modules/a8-file-formats/arm/` in your repo.
4. Add a short README documenting what was built:
   ```bash
   mkdir -p modules/a8-file-formats
   # create modules/a8-file-formats/README.md summarizing:
   # - pipelines built (PL_A8_CsvToParquet, PL_A8_JsonToAvro, PL_A8_DeltaLoad,
   #   PL_A8_CsvToOrc, PL_A8_CompressionTest, PL_A8_WildcardCopy,
   #   PL_A8_CorruptFileHandling, etc.)
   # - sample data sources used (inline samples + NYC TLC public parquet)
   git add modules/a8-file-formats/
   git add . # picks up any local JSON exports if not using live Git-mode auto-sync
   git commit -m "A8: file format handling - delimited/json/parquet/avro/binary/delta/orc, compression, schema drift, partitioning, wildcard+incremental pickup, corrupt file handling"
   git push origin feature/a8-file-formats
   ```
5. Open a Pull Request `feature/a8-file-formats` → `main` in GitHub, review the diff, then **Merge** (squash or regular merge, your preference) once satisfied.
6. Back in ADF Studio, switch your working branch back to `main` (or `collaboration branch` per your Git config) before starting the next module, and **Publish** if you want these objects live outside of just the Git branch (Publish deploys from your collaboration branch to the actual ADF factory's "live" mode — separate from Git commits, and worth understanding as a distinct step for the interview-readiness angle: "Git commit ≠ Publish" in ADF's CI/CD model).

---

## MASTERY CHECK — Module A8

### Recap — every subtopic covered
1. ✅ DelimitedText format options (delimiters, quote/escape, encoding, null handling)
2. ✅ JSON format & hierarchical mapping (document form, Flatten transformation, cross-apply)
3. ✅ Parquet format (columnar storage, snappy default, schema-per-file caveat)
4. ✅ Avro format (row-based, schema-embedded, streaming/Kafka/Event Hubs use case)
5. ✅ Binary / copy-as-is (no schema, fastest copy mode, Preserve ACLs/metadata)
6. ✅ Delta format support (inline-only Data Flow sink/source, ACID, Optimize Write, Vacuum, upsert keys)
7. ✅ ORC awareness (Hive/Hadoop lineage, snappy/zlib codecs, LZO read/write gap, S3 read-only)
8. ✅ Compression types (gzip/snappy/deflate, splittability trade-off)
9. ✅ Schema drift basics (Allow schema drift, Validate schema, byName()/columnNames())
10. ✅ File partition output naming patterns (Hive-style folders, Max rows per file, partition options)
11. ✅ Wildcard file paths & folder path parameters (discovery vs filter distinction, dynamic folder parameters)
12. ✅ Incremental file pickup via LastModified filters (template, watermark ownership, FTP limitation)
13. ✅ Handling corrupt/malformed files (row-level fault tolerance vs file-level quarantine pattern)

**Self-check:** if any of the above feels shaky, re-read that subtopic before moving on — I1 (Intermediate: Control Flow & Orchestration) assumes you're comfortable with formats, wildcards, and basic resilience patterns as building blocks.

### 22 unseen scenario-based practice questions (no answers given — attempt these yourself, then ask me to review your answers)
1. A partner sends you a pipe-delimited file where text fields are wrapped in single quotes `'like this'` instead of double quotes. Which two DelimitedText dataset settings do you need to change?
2. You open a "CSV" file in a text editor and see the German city name "München" rendered as "MÃ¼nchen." What's the likely root cause and fix?
3. A REST API returns `{"customer": {...}, "orders": [ {...}, {...} ]}` for each customer, one JSON object per line in the response file. Which "Document Form" setting do you choose in the Data Flow source, and why?
4. You need to unroll two separate arrays nested inside the same JSON object (`orders` and `addresses`) into one flat output. How many Flatten transformations do you need, minimum?
5. Why would a Data Factory architect choose to write the "bronze" landing layer in Avro but the "silver/curated" layer in Parquet, in an Event-Hub-based ingestion pipeline?
6. Your Parquet-writing Data Flow is producing hundreds of tiny part-files per run for a small daily volume. Name two settings you could adjust to fix this.
7. Explain, in your own words, why Delta cannot be used as a plain Copy Activity dataset the way Parquet can.
8. You've enabled Optimize Write on an hourly Delta sink and notice each run now takes 3x longer. What's happening, and what's the recommended fix?
9. An upsert into a Delta sink is failing with "cannot resolve target.column1 in UPDATE clause" right after you added a new Derived Column upstream. Why does Allow Schema Drift not fix this on its own?
10. You're migrating an on-prem Hive table stored in ORC with LZO compression into ADLS. Can a plain ADF Copy Activity read it directly? What's your workaround if not?
11. Why is `gzip`-compressed CSV a poor choice for a 50 GB file that a Spark cluster needs to process in parallel, while Parquet+Snappy is not affected by the same problem?
12. Give a real business example (other than the one described in this module) where writing "as-is" Binary copy is the correct choice over any typed format.
13. You enable "Allow schema drift" on a Source but new columns from the source file still aren't appearing in your SQL sink table. What's most likely missing in your Data Flow design?
14. Design a Hive-style partition folder scheme for a daily sales-by-store dataset with 40 stores and 3 years of history. Justify your choice of partition column(s), and explain why partitioning by `TransactionID` would be a mistake.
15. What's the practical difference between a wildcard in the folder path (`raw/2026/*/*`) versus a wildcard only in the file name (`raw/2026/09/Sales_*.csv`), in terms of how ADF discovers matching files?
16. You need to ingest only files that landed since your last successful pipeline run, from an FTP (not SFTP) source. Why can't you just use "Filter by Last Modified" directly on the FTP source, and what's your alternative approach?
17. Where should the "last successful run" watermark value be stored between pipeline runs, and why doesn't ADF track this automatically for file-based Filter by Last Modified?
18. A vendor occasionally re-uploads a corrected file with the exact same filename as yesterday's file. Will your LastModified-based incremental pipeline pick it up again? Is that the behavior you want?
19. Design a pipeline pattern (activities + connections, described in words) that ensures one corrupt file out of 500 in a nightly batch does not fail the entire batch, and that someone finds out about the corrupt file the next morning.
20. What's the difference between the Copy Activity's "Skip incompatible rows" fault-tolerance setting and a pipeline-level quarantine pattern — which class of failure does each one actually catch?
21. A 0-byte file shows up in your daily landing folder. Name one scenario where quarantining it is correct, and one scenario where quarantining it would be a mistake.
22. You need to build a single reusable pipeline that can ingest DelimitedText, JSON, or Parquet files depending on a parameter passed in at trigger time, without building three separate pipelines. Sketch, in words, how dataset/format parameterization could achieve this.

### Practice Target artifact — what to actually build
Per your roadmap's Practice Target ("20-25 format/ingestion exercises covering all major file types + incremental file pickup"), build **one consolidated mini-project** containing:
- A single ADF pipeline **`PL_A8_MasterFormatDemo`** that, via a **ForEach over a parameterized list of format configs**, demonstrates: DelimitedText→Parquet, JSON→Avro (with Flatten), CSV→Delta (inline Data Flow, insert + upsert demo), CSV→ORC, and Binary passthrough — each as a distinct branch or as parameterized re-runs of a templated Copy/Data Flow activity.
- A separate pipeline **`PL_A8_IncrementalWildcard`** implementing the LastModified + wildcard pattern against your NYC TLC sample files, provably tested across at least two staggered "new file arrives" runs.
- A separate pipeline **`PL_A8_ResilientIngest`** implementing the ForEach + on-failure quarantine + summary-alert pattern against your three deliberately-broken test files.
- All three pipelines' pipeline JSON exported and committed under `/modules/a8-file-formats/`.
- This naturally covers well over 20 distinct format/ingestion scenarios across the three pipelines (one per subtopic combination × format), satisfying the Practice Target without needing 20+ literally separate pipeline objects.

### "You are ready for the next module if…" checklist
- [ ] You can explain, without looking it up, why Parquet+Snappy beats CSV+Gzip for large-scale parallel processing.
- [ ] You've successfully flattened a nested JSON array using the Flatten transformation at least once, and can explain what "Unroll by" does.
- [ ] You've built and run at least one Delta inline sink in a Data Flow, and can explain why Delta is Data-Flow-only (not a Copy Activity dataset type).
- [ ] You can articulate the difference between Wildcard File Path (discovery) and Filter by Last Modified (incremental filtering), and why they're used together.
- [ ] You understand that ADF does not automatically persist a "last run" watermark — you know at least one place you'd store it yourself.
- [ ] You've built a pipeline where one deliberately-broken file did NOT crash the whole run, and can explain the on-failure branching pattern you used.
- [ ] Your `feature/a8-file-formats` branch is merged into `main`, and your Data Flow debug session is confirmed OFF.

If all boxes are checked, you're ready for **Module I1** whenever you're ready to continue the roadmap.
