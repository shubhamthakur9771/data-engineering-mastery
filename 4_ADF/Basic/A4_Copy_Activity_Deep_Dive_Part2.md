# Module A4: Copy Activity Deep Dive — Part 2 of 3

> Continuing from Part 1 (module setup + subtopics 1–4). This part covers **subtopics 5–9**:
> 5. Fault tolerance & skip incompatible rows
> 6. Performance: Data Integration Units (DIU)
> 7. Performance: parallel copies & degree of copy parallelism
> 8. Staged copy via Blob
> 9. Binary copy

No new Azure resources or git actions needed — you're still on `feature/A4-copy-activity-deep-dive`, using the same `raw/A4-copy-activity/` datasets from Part 1. We'll add one new sample file (`customers_dirty.csv` was already uploaded in Part 1 — used heavily here).

---

## 5. Fault Tolerance & Skip Incompatible Rows

### 5.1 WHAT
Fault tolerance is a **Settings**-tab feature on the Copy activity that lets a run **continue past individual bad rows/files instead of failing the entire activity**. It has three sub-controls: **Fault tolerance = "None"** (default — any incompatible row fails the whole activity), **"Skip incompatible rows"** (log and continue), and for binary/file copies specifically, options to skip files that are missing, locked, or fail permission checks mid-copy. When skip is enabled, you can also turn on **"Enable logging"** to write every skipped row/file, with the reason, to a **session log** file in Blob/ADLS that you specify.

### 5.2 WHY
In production, a single malformed row in a 5-million-row file (bad date, extra delimiter, wrong column count, duplicate primary key colliding with a sink constraint) should not silently kill the whole night's ingestion job and page someone at 2 AM. Fault tolerance is the mechanism that lets you say "copy what's valid, log what isn't, and let a human triage the rejects tomorrow morning" — this is the difference between a brittle pipeline and one that survives contact with real, messy upstream data. It's also directly tied to **data quality monitoring**: the reject log becomes an input to a downstream "data quality dashboard" or alerting pipeline in mature data platforms.

### 5.3 WHERE ELSE
- **SSIS** has the equivalent concept as "error output" / redirect rows on a Data Flow path.
- **Great Expectations / dbt tests** solve a related but different problem (validating data *after* it lands) — fault tolerance is about surviving *during* the move; data quality frameworks are about catching issues *after*. Real platforms use both.
- **Kafka/Event Hub consumers** have an analogous concept: dead-letter queues for messages that fail deserialization — same philosophy (isolate the bad, keep the pipeline flowing), different tool.
- Comes up constantly in interviews: *"How do you handle bad data in a pipeline without stopping the whole load?"* — the expected answer for ADF specifically is fault tolerance + reject logging, and for other tools, dead-letter/quarantine patterns.

### 5.4 HOW — Step by Step in ADF Studio

1. Create pipeline `PL_A4_FaultTolerance_DirtyCustomers`.
2. Add Copy activity `Copy_DirtyCustomers_SkipRows`.
3. **Source**: new dataset `DS_ADLS_A4_CustomersDirty_Src` → `raw/A4-copy-activity/customers/customers_dirty.csv`, first row as header checked, import schema from store.
4. **Sink**: new dataset `DS_ADLS_A4_CustomersDirty_Sink` → `raw/A4-copy-activity/sink/dirty_output.csv`.
5. **Mapping** tab → Import schemas → confirm the 6 columns auto-map.
6. Go to **Settings** tab. Find the **Fault tolerance** section:
   - **Fault tolerance**: change from default to **"Skip incompatible rows"**.
   - **Enable logging**: toggle on.
     - **Logging settings → Storage account linked service**: pick your existing `LS_ADLS_stadflearningdev`.
     - **Folder path**: `raw/A4-copy-activity/logs/faulttolerance/`.
     - **Logging level**: leave as **Warning** (captures skip events; "Info" is more verbose and rarely needed for this use case).
     - **Logging mode**: leave as **Reliable** (guarantees the log write completes before the activity reports success — the alternative, "Best effort," can occasionally drop log entries under load; for a learning exercise it won't matter, but in production always prefer **Reliable** if the reject log itself is important, e.g. feeding a downstream alert).
7. Run (Debug). Expect: **rows copied = fewer than total source rows**, activity status **Succeeded** (not Failed) — this is the entire point of the feature. Click the run's output/details icon to see **rows read, rows skipped, rows written** counts directly in the activity output JSON.
8. Navigate to `raw/A4-copy-activity/logs/faulttolerance/` in Storage Browser and open the generated log file. You'll see rows with columns like `Timestamp, Level, OperationName, OperationItem, Message` describing exactly which row/file was skipped and why (e.g., "more columns than expected" or a type conversion failure).
9. **Now test the failure path**: duplicate the activity as `Copy_DirtyCustomers_NoFaultTolerance`, same source/sink, but on Settings set **Fault tolerance = None** (or leave default). Run it — this time the activity should **Fail**, and the error message will point at the first incompatible row it hit. This side-by-side comparison is the clearest way to internalize what the toggle actually does.

### 5.5 EDGE CASES & Gotchas
- **Fault tolerance ≠ data quality**: skipping a bad row doesn't fix anything — it just prevents the *pipeline* from crashing. You still need a process (manual review, an alert, a downstream job) that actually looks at the reject log — a pipeline that "succeeds" while silently dropping 40% of rows every night, with nobody reading the log, is arguably worse than one that fails loudly, because nobody notices the problem. This nuance is a strong interview answer differentiator.
- **What counts as "incompatible" is specific**: per Microsoft's own definitions, this covers (a) source-data-type vs sink-native-type mismatches (e.g., text where sink expects INT), (b) mismatched column counts between source and sink, and (c) primary-key duplicate violations at the sink — only the **first** row with a given duplicate key is written, subsequent duplicates are skipped as incompatible. <cite index="18-1,18-2">A CSV row with more columns than the sink expects is detected as incompatible and skipped, and when a sink has a primary key the source lacks, only the first row with a given duplicate key gets copied while later rows with that same key are skipped as incompatible.</cite> It does **not** cover business-rule violations (e.g., a negative Amount that's numerically valid but logically wrong) — that requires actual data quality tooling, not fault tolerance.
- **Empty log files still get created**: even when a run has zero skipped rows, if logging is enabled, ADF still writes a log file (with just headers) for every run — this is a known, unresolved-as-of-recent-docs behavior that surprises people expecting "no skips = no file." Plan your log folder cleanup/retention accordingly, or filter empty files downstream.
- **Binary/file-level fault tolerance is a different set of scenarios** than the tabular-row scenarios above: for binary copies (subtopic 9), fault tolerance instead covers files being deleted mid-copy by another process, ACL/permission errors on specific files, or consistency-check failures — same toggle, different failure modes depending on whether you're doing tabular or binary copy.
- **PolyBase/COPY-statement sinks (Synapse) have their own separate fault tolerance mechanism** (`polyBaseSettings` reject policies) rather than using the standard tabular fault tolerance path — worth knowing this exists if you ever target Synapse dedicated pools, though out of scope for hands-on practice in this ADLS-based module.
- **Fault tolerance does not retry** — it's not the same as the activity-level **Retry** policy (found on the **General** tab of any activity, a separate "Retry count / Retry interval" setting for transient failures like network blips). Skipping a row is permanent for that run; retry re-runs the *entire activity* on transient infrastructure failure. Don't confuse the two in an interview answer.

---

## 6. Performance: Data Integration Units (DIU)

### 6.1 WHAT
A **Data Integration Unit (DIU)** is Microsoft's abstracted unit of compute power (a bundled measure of CPU, memory, and network throughput) allocated to a single Copy activity run when it executes on the **Azure Integration Runtime** (not self-hosted IR, which instead scales by physical/VM resources you provision yourself). You set DIUs on the **Settings** tab of a Copy activity, either leaving it on **Auto** (ADF picks a value dynamically based on source/sink pair and data pattern) or specifying a fixed number. <cite index="3-1">The allowed DIUs for a copy activity run range from 4 to 256; if left unspecified or set to "Auto," the service dynamically applies what it judges the optimal DIU setting for your source-sink pair and data pattern.</cite>

### 6.2 WHY
Throughput on a Copy activity is not free — it's a knob you pay for, directly (DIU-hours are billed) and indirectly (a badly-tuned copy either wastes money running at unnecessarily high DIUs for a tiny file, or bottlenecks a huge nightly load by staying on Auto when a manual override would clearly help). Understanding DIUs is what separates "I dragged a Copy activity onto a canvas" from "I can diagnose and fix a copy activity that's taking 3 hours to move 15GB" — a real, extremely common production support scenario (and, not coincidentally, close to actual questions people ask on Microsoft Q&A forums).

### 6.3 WHERE ELSE
- Conceptually identical to **Databricks cluster sizing** (worker node count/type) or **Spark executor tuning** — you're always trading "more parallel compute = faster but more $$" against "less compute = slower but cheaper," just abstracted differently per platform (DIUs vs. VM SKUs vs. Spark executors).
- **Snowflake warehouse sizing** (X-Small through 6X-Large) is the same tradeoff again in yet another vocabulary — this "compute-scales-cost-and-speed-together" pattern is universal across modern cloud data platforms and is worth explicitly recognizing as one concept wearing different names.

### 6.4 HOW — Step by Step in ADF Studio

1. Open (or duplicate) `PL_A4_BasicCopy_CustomersCsv` from Part 1 as `PL_A4_DIU_Tuning`.
2. Select the Copy activity → **Settings** tab.
3. Find **Data integration units** — default dropdown shows **Auto**. Click it to see the manual override options, typically presented as a numeric field or preset choices (4, 8, 16, 32 ... up to 256).
4. For this exercise (tiny files), leave it on **Auto** and run — check the activity's output JSON (click the eyeglasses/details icon after a run) for a field like `"usedDataIntegrationUnits"` — note the actual value ADF picked. <cite index="6-1">For a single small file, ADF typically uses only 4 DIUs since a copy from a single file is capped at 4 regardless of the Auto setting</cite> — you should see this reflected in your run.
5. Manually override: set DIU to **4** explicitly, run, note the duration/throughput shown in the monitoring output (covered fully in subtopic 14). Then set DIU to a higher number like **16** and rerun the *same* tiny file copy — for a single small file you likely will **not** see a speed improvement, because a single file's DIU ceiling is effectively 4 regardless of what you request; this is an intentional and important lesson, not a bug in your setup.
6. To actually observe DIU scaling matter, rerun your **multi-file** `Copy_Orders_FlattenHierarchy` pipeline from Part 1 with DIU explicitly set high vs. low and compare durations — multi-file copies can meaningfully use the 4–256 range depending on file count/size.
7. **Monitor → Pipeline runs** → click into a specific run → click the Copy activity's row → **Details** (glasses icon) opens a rich visual summary explicitly showing **Used data integration units** alongside duration and throughput, letting you correlate DIU choice with actual performance for that run.

### 6.5 EDGE CASES & Gotchas
- **DIUs only apply to Azure IR, not self-hosted IR.** If your source or sink requires self-hosted IR (on-prem SQL Server, for example), performance instead scales with the **VM's own CPU/memory/network** and the **number of self-hosted IR nodes** (up to 4 nodes can share a single copy activity's file partitioning) — setting a DIU value in that scenario is simply ignored.
- **Per-scenario DIU ceilings, not just a flat 4–256 range**: <cite index="6-1">a single-file copy is capped at 4 DIUs, while copying from multiple files can use 4–256 depending on file count and size — for example, copying from a folder of 4 large files caps effective DIU at 16.</cite> This is the single most common reason someone sets DIU to 256 and sees zero improvement — they're bottlenecked by file count, not by their DIU setting. Diagnosing this correctly is a strong interview signal.
- **Sink type further constrains the ceiling**: copying into certain sinks (e.g., Synapse via PolyBase/COPY statement) defaults to a *much* lower DIU (as low as 2) regardless of source file count, because the bottleneck shifts to the sink's own load mechanism rather than ADF's read parallelism.
- **Billing is DIU-hours, not a flat activity fee**: <cite index="3-1">you're charged based on the number of DIUs used multiplied by copy duration multiplied by the unit price per DIU-hour</cite>, so a copy that runs twice as fast at double the DIUs is often cost-neutral (same total DIU-hours) — the real win from tuning DIU up is reduced **wall-clock time** (important for SLA-bound pipelines), not necessarily reduced **cost**. Don't conflate "faster" with "cheaper" when explaining a DIU tuning decision.
- **Manually forcing DIU too high on a small workload can waste money for zero benefit** — always start with Auto, observe the `usedDataIntegrationUnits` actually applied, and only override manually if you have evidence (from monitoring, subtopic 14) that Auto is under-provisioning for a specific recurring, large workload. This mirrors official Microsoft performance-tuning guidance: <cite index="4-1">start with default DIU and parallel copy values, run a baseline test with a representative data sample, and only iterate from there using the monitoring output and troubleshooting guidance once you've established what's actually bottlenecking.</cite>

---

## 7. Performance: Parallel Copies & Degree of Copy Parallelism

### 7.1 WHAT
**Parallel copy** (exposed in the UI as "Degree of copy parallelism") controls how many concurrent **threads/partitions** a single Copy activity uses to read from source and write to sink *within* whatever DIU/IR compute budget it has. It's a different lever from DIU: DIU is "how much compute do I have available," parallel copy is "how many simultaneous read/write streams do I split that compute across." Left on **Auto** (default, blank field), ADF dynamically decides based on source/sink pair and data pattern; you can also set it explicitly to a specific integer.

### 7.2 WHY
Even with plenty of DIU/compute available, a copy that reads sequentially (one file at a time, one partition at a time) leaves throughput on the table — parallel copy is what actually exploits that available compute concurrently. This distinction (compute budget vs. degree of concurrency exploiting that budget) is exactly the kind of nuance that separates people who can recite "just increase DIU" from people who can actually diagnose *why* a copy is slow — sometimes the fix is DIU, sometimes it's parallelism, sometimes (subtopic 8) it's staging, and knowing which lever to pull for which symptom is the real skill being tested here and in interviews.

### 7.3 WHERE ELSE
- Directly analogous to **Spark's `repartition()`/partition count** tuning — same problem (available compute sitting idle because work isn't split into enough concurrent units), same fix pattern.
- Database engineers will recognize this as similar to tuning **parallel query degree (MAXDOP in SQL Server, parallel workers in PostgreSQL)** — a compute budget exists, and a separate setting controls how many concurrent workers actually use it.
- <cite index="4-1">On self-hosted IR specifically, this same parallel-copy concept is what lets a single copy activity partition its file set across up to 4 scaled-out nodes, with each node additionally reading from and writing to the data store using multiple threads in parallel</cite> — a two-level parallelism story (nodes, then threads within a node) that's worth knowing exists even if you won't configure it hands-on in this module.

### 7.4 HOW — Step by Step in ADF Studio

1. On the same `PL_A4_DIU_Tuning` pipeline (or duplicate as `PL_A4_ParallelCopy_Tuning`), select the Copy activity → **Settings** tab.
2. Find **Degree of copy parallelism** (sits near the DIU field). Default is blank = Auto.
3. For your multi-file `orders/` source (3 files across 2 subfolders), set this explicitly to **3** (one thread per file) and run — compare the run's reported duration against a run left on Auto.
4. Then explicitly set it to **1** (forces fully sequential file-by-file copying) and rerun — you should see this be the slowest of the three variants, since even if DIU budget is available, only one file is being processed at a time.
5. Check the **Monitor** output for each run's **Copy duration** and **Throughput** to build your own before/after numbers — this is exactly the kind of evidence-based tuning workflow Microsoft's own guidance recommends: <cite index="4-1">pick a representative test dataset, establish a baseline with default settings, then iterate performance test runs while noting the actual DIU and parallel-copy values used each time, using the monitoring output to guide further tuning.</cite>

### 7.5 EDGE CASES & Gotchas
- **Parallel copy is orthogonal to DIU/self-hosted IR nodes** — <cite index="3-1">it's counted across all the DIUs or self-hosted IR nodes you have available, not a separate compute allocation of its own</cite>, meaning cranking parallelism up without also having enough DIU/node compute to back it just creates contention, not real gains. Always think of these two settings as a *pair* to tune together, not independently.
- **Auto usually wins**: <cite index="3-1">the default Auto behavior for parallel copy is dynamically determined by the service based on your source-sink pair, data pattern, and available DIUs or self-hosted IR CPU/memory/node count, and this default typically already gives the best throughput</cite> — manual overrides are a *diagnostic and edge-case* tool, not something to reach for by default on every pipeline. Overriding without first establishing (via monitoring) that Auto is genuinely underperforming is a common over-engineering mistake.
- **Single large file vs many small files behave very differently**: a single huge file copied into a partitionable sink (like SQL) can still benefit from parallel copy via internal row-range partitioning on some connectors, while a single file copied into another single file (blob-to-blob) may not parallelize meaningfully at all regardless of the setting — the *combination* of source+sink connector types determines whether this knob does anything, not just the setting value itself.
- **Sink-side write contention**: pushing parallelism very high into a sink with its own concurrency limits (e.g., a small Azure SQL DB tier with limited concurrent connections/DTUs) can cause **throttling or deadlocks at the sink**, actually *slowing down* the overall copy or causing transient failures — always consider the sink's own capacity, not just ADF's settings, especially relevant if you're using the optional SQL DB from Part 1's setup.
- **Interview framing**: if asked "how would you speed up a slow copy," the strong answer sequence is: (1) check monitoring metrics first (subtopic 14) to see actual DIU/parallelism used and where time is going, (2) confirm whether the bottleneck is source read, network transfer, or sink write, (3) only then tune DIU and/or parallel copy and/or consider staged copy (subtopic 8) based on that diagnosis — never just "crank both settings up" as a first move.

---

## 8. Staged Copy via Blob

### 8.1 WHAT
**Staged copy** inserts an intermediate **Blob storage** hop between source and sink: instead of Copy activity streaming data directly from source to sink, it first writes to a staging Blob container, then loads from that staging blob into the final sink. You enable it on the **Settings** tab via **"Use staging"** (toggle on) plus a **Staging account linked service** and container/path.

### 8.2 WHY
Two production reasons drive this, and you should be able to explain both:
1. **Network/connectivity constraints**: some source-sink pairs can't talk to each other directly at all, or only inefficiently, when crossing network boundaries (e.g., certain on-prem-to-cloud paths through self-hosted IR, or specific connector combinations that don't support a fully-managed direct path) — staging via Blob provides a common intermediate hop both sides know how to reach efficiently.
2. **Sink-side bulk-load optimization**: several high-performance sinks (Synapse dedicated pools via PolyBase/COPY statement being the classic example) achieve dramatically better load throughput reading from Blob/ADLS in bulk than they do accepting a row-by-row streamed insert — staging lets ADF first land data in Blob, then hand the sink its *preferred*, fastest bulk-ingestion path instead of a slower direct streaming path.

### 8.3 WHERE ELSE
- **Snowflake's `COPY INTO` from a stage** is the exact same pattern by a different name: land files in cloud storage first, then bulk-load from storage rather than streaming rows directly — staging is a near-universal big-data-loading pattern, not an ADF-specific quirk.
- **Redshift's `COPY` command** similarly always prefers loading from S3 over row-by-row inserts for the same throughput reasons.
- This concept resurfaces explicitly in your roadmap's later Synapse-focused Intermediate modules, where staged copy via Blob into PolyBase becomes a near-mandatory pattern for large fact-table loads — worth remembering you saw the mechanics here first.

### 8.4 HOW — Step by Step in ADF Studio

1. Duplicate `PL_A4_BasicCopy_CustomersCsv` as `PL_A4_StagedCopy_Demo`.
2. Select the Copy activity → **Settings** tab.
3. Toggle **Enable staging** (sometimes labeled "Use staging" depending on ADF Studio version) to **On**.
4. **Staging account linked service**: select your existing `LS_ADLS_stadflearningdev` (Blob/ADLS can serve as the staging store — reusing your existing account is fine and free of extra provisioning for this exercise).
5. **Storage path**: point at a dedicated staging folder, e.g. `raw/A4-copy-activity/staging/`, distinct from your other sink folders so you can clearly see the intermediate files land there.
6. Optional settings you'll see appear: **Enable compression** on the staged data (covered fully in subtopic 10 — for now leave off so you can inspect the staged file directly) — you may also see the temp files auto-deleted after the run completes, so plan to check the staging folder *during* a run (or immediately via a Debug run's pause) rather than well after, since ADF cleans up staged files post-copy by default.
7. Run (Debug). Because your current source/sink is blob-to-blob (no PolyBase/Synapse sink to actually benefit from staging in this exercise), the functional *output* will look identical to Part 1's basic copy — the point of this exercise is purely to **see the mechanic work and understand when it matters**, not to observe a performance win with your current tiny ADLS-to-ADLS setup. Document this observation explicitly in your own notes: staging adds overhead with **no** benefit for a same-account Blob-to-Blob copy, and its value only appears with specific sink types (Synapse dedicated pools) or specific network-crossing scenarios.

### 8.5 EDGE CASES & Gotchas
- **Staging is not free**: it doubles your storage transaction cost for that run (write to staging, then read from staging into final sink) and adds staging storage cost (small, but nonzero, and briefly incurred even if auto-cleaned afterward). Never enable it "just in case" — only when your source/sink combo genuinely needs it (specific connector requirement) or you've proven a throughput win via monitoring.
- **Auto-cleanup of staged files**: by default ADF deletes the intermediate staged files after a successful run — don't design any downstream process that expects to read leftover staged files; they're transient by design, not a durable landing zone. If you need a durable landing zone, that's a different, deliberate raw/bronze-zone design decision, not staged copy.
- **Staged copy failure semantics**: if the final sink-side load step fails *after* staging succeeded, you can end up with orphaned staged files if auto-cleanup doesn't run on failure paths in some versions — worth explicitly checking your staging folder occasionally in a real project rather than assuming it's always spotless, especially after failed runs.
- **Compression interacts directly with staging** (next subtopic) — enabling both together is a very common real-world combo for large Synapse loads, since compressing the intermediate staged files further reduces the storage transaction/transfer cost of the two-hop process.
- **Common misconception**: staging does **not** make a direct-capable copy faster by itself — it's specifically valuable when it unlocks a different (faster) *loading mechanism* on the sink side (like PolyBase) or bridges a connectivity gap, not because "an extra hop" is inherently speedier. If a student assumes "more staging = more performance" as a blanket rule, that's a misconception worth correcting explicitly — a good self-check question for your practice set later.

---

## 9. Binary Copy

### 9.1 WHAT
**Binary copy** is a copy mode where ADF treats source files as **opaque byte streams** rather than parsing them into rows/columns — no schema, no format parsing (no CSV/JSON/Parquet interpretation), just a byte-for-byte file copy from source path to sink path. You select this by setting the dataset **format to "Binary"** (instead of DelimitedText/JSON/Parquet/etc.) on both source and sink datasets, or by choosing "Binary copy" directly if the Copy activity wizard offers that shortcut for your store pair.

### 9.2 WHY
Not everything ADF moves is structured, parseable data — sometimes you just need to relocate files as-is: images, PDFs, zipped archives, proprietary binary formats, or even structured files (CSV, Parquet) that you deliberately want to move **without any parsing/validation/schema overhead** because you only care about relocating bytes (e.g., archiving raw files to cold storage, moving files between zones before any transformation is meant to happen). Binary copy is also meaningfully **faster** for large files precisely because ADF skips all format-parsing work — it's a legitimate performance lever, not just a fallback for "unsupported" formats.

### 9.3 WHERE ELSE
- **`azcopy`, `rclone`, `rsync`** and similar file-sync tools operate exclusively in this "byte-level, no parsing" mode by nature — binary copy is ADF's managed-orchestration equivalent of what you'd otherwise script with those CLI tools.
- **Medallion architecture Bronze-zone raw landing** very often uses binary copy deliberately: land the file exactly as received (immutable, byte-identical to source, for audit/replay purposes), and defer all parsing/schema-on-read to later Silver-zone transformation steps — a design pattern you'll see formalized in your later Intermediate modules on data lake architecture.
- Handling **images/documents for downstream ML or document-processing pipelines** (e.g., feeding a Form Recognizer/Document Intelligence pipeline) is a common real binary-copy use case entirely outside typical "tabular ETL" thinking — worth remembering ADF isn't just a CSV/database tool.

### 9.4 HOW — Step by Step in ADF Studio

1. Create pipeline `PL_A4_BinaryCopy_Demo`.
2. Add a Copy activity `Copy_Binary_RawFile`.
3. **Source**: new dataset → choose your ADLS Gen2 linked service → when picking format, select **Binary** instead of DelimitedText.
   - Point it at any file — for a clean test, reuse `raw/A4-copy-activity/customers/customers.csv` (yes, a CSV can absolutely be copied in binary mode; the *content* doesn't determine the copy mode, your dataset format setting does).
   - Name it `DS_ADLS_A4_Binary_Src`.
4. **Sink**: new dataset, same store, format **Binary**, path `raw/A4-copy-activity/sink/binary/customers_binary_copy.csv`. Name it `DS_ADLS_A4_Binary_Sink`.
5. Notice: the **Mapping** tab is **absent/disabled** for binary datasets — there's nothing to map since there's no parsed schema; this is expected and a useful visual confirmation you're truly in binary mode.
6. **Settings** tab still shows DIU, parallel copy, fault tolerance (file-level scenarios only, not row-level since there are no "rows" in binary mode) — run it and confirm success.
7. Open the resulting sink file and confirm it's byte-identical to source (same size, same content) — for a text file like this CSV you can literally open both and diff them visually; they should be identical, proving no parsing/reformatting occurred.
8. For contrast, note that if you'd copied this same file via a DelimitedText-format dataset instead, ADF would have parsed it into rows/columns and re-serialized it on write — potentially changing subtle details like line-ending style or trailing whitespace, even though the "data" looks the same. Binary copy guarantees **zero** such side effects.

### 9.5 EDGE CASES & Gotchas
- **Binary copy disables everything schema-dependent**: no column mapping (subtopic 3), no column mapping expressions (subtopic 13), no schema-drift handling, no sink write-behavior options like upsert (subtopic 11, which requires row/column awareness) — you get pure file relocation and nothing else. Don't reach for binary copy if you actually need any row-level logic; it's a deliberate tradeoff, not a strictly "better" mode.
- **Fault tolerance in binary mode covers different failure types** than tabular mode — as referenced in subtopic 5, this is specifically about **file-level** issues (a file deleted mid-copy by another process, ACL/permission errors preventing read, consistency-check failures) rather than **row-level** schema mismatches, since there are no rows being parsed.
- **Compression codec settings (subtopic 10) still apply to binary copies** — you can binary-copy a `.zip`/`.gz` file as-is (opaque bytes, ADF doesn't unzip it) OR use ADF's separate compression settings to compress/decompress *during* the copy — these are two different things easily confused: binary mode moving an already-compressed file untouched, vs. ADF's own compression codec setting actively compressing/decompressing content in flight. Be precise about this distinction in an interview answer.
- **Preserve/flatten/merge hierarchy (subtopic 4) still works identically in binary mode** — copy behavior is orthogonal to format; you can binary-copy an entire folder tree with preserve hierarchy just as easily as a DelimitedText folder tree.
- **Large binary files (video, large archives) may need higher DIU/parallel copy tuning** just like tabular data — don't assume binary mode is automatically fast; it removes *parsing* overhead specifically, but raw network/storage throughput limits (and DIU/parallelism tuning from subtopics 6–7) still fully apply.

---

## Module A4 Progress Tracker

| # | Subtopic | Status |
|---|----------|--------|
| 1 | Copy activity source/sink configuration | ✅ Done (Part 1) |
| 2 | Supported connectors overview | ✅ Done (Part 1) |
| 3 | Schema mapping (auto vs explicit) | ✅ Done (Part 1) |
| 4 | Copy behavior: preserve/flatten/merge | ✅ Done (Part 1) |
| 5 | Fault tolerance & skip incompatible rows | ✅ Done (Part 2) |
| 6 | Performance: Data Integration Units (DIU) | ✅ Done (Part 2) |
| 7 | Performance: parallel copies & degree of copy parallelism | ✅ Done (Part 2) |
| 8 | Staged copy via Blob | ✅ Done (Part 2) |
| 9 | Binary copy | ✅ Done (Part 2) |
| 10 | Compression codec settings | ⬜ Remaining — Part 3 |
| 11 | Sink write behavior (insert/upsert/overwrite) | ⬜ Remaining — Part 3 |
| 12 | Pre-copy script | ⬜ Remaining — Part 3 |
| 13 | Column mapping expressions | ⬜ Remaining — Part 3 |
| 14 | Copy activity monitoring metrics | ⬜ Remaining — Part 3 |
| — | Module end: cleanup, git export, mastery check | ⬜ Remaining — Part 3 |

### Continuation instruction to paste back to me:

> Continue Module A4, Part 3 of 3 (final part) — cover subtopics 10–14: Compression codec settings; Sink write behavior (insert/upsert/overwrite); Pre-copy script; Column mapping expressions; Copy activity monitoring metrics. Then close out the module: cleanup/pause steps, git export/commit/PR steps, full recap, 10–15 practice questions, the mini-pipeline practice target, and the "ready for next module" checklist.

---

*File 2 of 3 for Module A4. Save this as `A4_Copy_Activity_Deep_Dive_Part2.md` in `/modules/A4-copy-activity-deep-dive/`.*
