# Module I10 — Performance Tuning & Cost Optimization (Part 2 of 2)

*Continues directly from Part 1. Same pipeline/resource setup, same dataset (`raw/i10/*.csv`), same feature branch `feature/i10-performance-tuning-cost-optimization`.*

---

## Subtopic 6 — Batch vs Incremental Cost Trade-offs

### 1. WHAT
**Batch (full) load** re-reads and re-processes the *entire* source dataset on every run. **Incremental load** reads and processes only the rows that changed or arrived since the last successful run (using a watermark column, Change Data Capture, or a change-tracking mechanism).

### 2. WHY
Cost scales with **volume moved and transformed per run**, not with how much data exists in total. A 500 GB table that grows by 2 GB/day costs roughly the same to load fully every day as it did on day one (~500 GB × DIU-hours) if you keep doing full loads — while an incremental design costs roughly 2 GB × DIU-hours per day, a massive and *permanently compounding* saving. The trade-off is engineering complexity: incremental load requires watermark tracking (a control table or pipeline variable holding "last loaded timestamp/ID"), handling late-arriving/updated rows, and reconciling occasional full-refreshes to catch drift. Batch is simpler to build and easier to reason about for correctness, but that simplicity is exactly what makes it expensive at scale if left unexamined.

### 3. WHERE ELSE
- **Data warehousing generally** — Slowly Changing Dimension (SCD) patterns exist specifically because incremental-vs-full is a universal warehousing trade-off, not an ADF concept.
- **Database replication** — CDC-based replication (SQL Server CDC, Debezium, Oracle GoldenGate) is the incremental pattern applied at the database engine level instead of the pipeline level.
- **Backup strategy** (full vs incremental vs differential backups) is the exact same cost/complexity curve in a completely different domain.

### 4. HOW — exact steps
1. Build a **watermark control table** — since we're keeping this cheap, use a simple JSON file in ADLS instead of provisioning a database: `control/i10/watermark.json` containing `{"last_loaded_date": "2026-01-01"}`.
2. Pipeline `PL_I10_Incremental_Load`:
   - **Lookup activity** `Lookup_GetWatermark` → source = the watermark JSON file → returns `last_loaded_date`
   - **Copy activity** `Copy_Incremental_Sales` → **Source** tab → for a file source, use a **filter by last modified date** (Dataset properties → Filter by last modified → wire `@activity('Lookup_GetWatermark').output.firstRow.last_loaded_date` as the "modified after" dynamic expression); for a SQL source, add a `WHERE TransactionDate > @{activity('Lookup_GetWatermark').output.firstRow.last_loaded_date}` predicate in the source query
   - **Set Variable / Copy activity** at the end → write the current run's max date back to `control/i10/watermark.json`, overwriting it
3. Build the **batch equivalent** `PL_I10_Batch_Load` with no filter — copies all 9 files every run.
4. Debug both. Compare: rows read, duration, and (conceptually, since your dataset is tiny) what the DIU-hour cost curve would look like at 10×, 100×, 1000× data volume — this projection exercise is the actual skill being tested, since your lab dataset is deliberately too small to show a dramatic real cost difference.

### 5. EDGE CASES & Gotchas
- **Late-arriving data breaks naive watermarking.** If a source row with `TransactionDate = Jan 3` arrives on Jan 10 due to an upstream delay, a watermark set to "last loaded date" will miss it forever unless you build in a lookback window (e.g., always reprocess the last 2–3 days) or use a true CDC mechanism.
- **Incremental load complexity cost is real** — control table logic, watermark corruption/reset scenarios, and reconciliation jobs are ongoing engineering cost; for small/cheap datasets, full batch load can genuinely be the *cheaper total cost of ownership* choice once you count engineer-hours, not just compute-hours.
- **Full loads are the safe default for Type-1 corrections** — if source data is frequently corrected retroactively (not just appended), periodic full reloads (even if incremental is primary) are often still required to catch drift; a pure-incremental design without any periodic reconciliation is a common source of silent data-quality bugs.
- **Interviewer question to expect:** "When would you deliberately choose full batch load over incremental, even knowing incremental is cheaper?" → Small/cheap datasets where engineering complexity outweighs compute savings; sources with unreliable or absent change-tracking; or when downstream consumers require full-table semantics (e.g., dimension tables needing full SCD Type-2 reconciliation) that incremental complicates.

---

## Subtopic 7 — Monitoring Cost via Cost Management + Tags

### 1. WHAT
**Azure Cost Management + Billing** is the built-in cost analysis and budgeting service available on every subscription at no extra cost. **Tags** are key-value metadata pairs applied to resources (and, distinctly, **annotations** applied to individual ADF pipelines/pipeline runs) that let you slice the cost data by project, module, or team instead of only by resource type.

### 2. WHY
Without tags, Cost Management can tell you "Data Factory cost $47 this month" but not *which pipeline, which module, or which environment* drove that spend — (cite index="23-1">the microsoft.datafactory/factories group in Cost Management represents the cost of the ADF service as a whole, including triggers and linked services, not the cost of individual pipelines</cite>. For a learning environment with multiple modules sharing one Data Factory (`adf-learning-dev`), tags on the **resource group / resource level** are your only way to later ask "how much did Module I10 specifically cost me this month" versus every other module sharing the same factory.

### 3. WHERE ELSE
- **FinOps practice in any cloud** (AWS Cost Explorer + Cost Allocation Tags, GCP Billing + Labels) — tag-based cost allocation is a universal cloud governance pattern, not Azure- or ADF-specific.
- **Chargeback/showback models** in enterprise IT — the entire practice of billing internal departments for their cloud usage depends on consistent tagging.

### 4. HOW — exact steps
1. **Tag the resource group** (broadest, easiest lever): Azure Portal → **Resource groups** → `rg-adf-learning` → **Tags** (left nav) → add:
   - `Project = ADF-Learning`
   - `Environment = Dev`
   - `Owner = <your-name>`
2. **Tag individual resources** for finer granularity: Storage account `stadflearningdev` → **Tags** → add `Module = I10` if you provisioned anything module-specific (for I10 you didn't provision new billable resources, so this mainly matters for modules with dedicated SQL DB/Databricks resources).
3. Since ADF resources themselves (Data Factory instance) don't sub-divide cost by pipeline via resource tags, use **pipeline annotations** for pipeline-level grouping *within* Monitor (not Cost Management directly): Author → select pipeline `PL_I10_Incremental_Load` → **Properties** (top right) → **Annotations** → add `I10`. This lets you filter the **Monitor** tab by annotation to see *duration and activity-level cost drivers* per module, even though Cost Management itself won't natively break out by annotation.
4. **View costs**: Portal → search **"Cost Management + Billing"** → **Cost analysis** → set scope to subscription or `rg-adf-learning` → **Add filter → Tag** → select `Project: ADF-Learning` → view as a chart grouped by **Resource** or **Meter** — (cite index="23-1">you can break down factory cost by selecting the ADF resource and grouping by "meter" to get a breakdown of individual cost components like Copy activity DIU-hours vs orchestration runs vs Data Flow compute</cite>.
5. **Set a budget** (recommended safety net for a learning subscription): Cost Management → **Budgets** → **+ Add** → scope to `rg-adf-learning`, amount = your comfort threshold (e.g., $10), **Alert conditions** at 50%/80%/100% of budget → add your email as an action group recipient.

### 5. EDGE CASES & Gotchas
- **Tags applied today don't retroactively tag past usage, and there's a reporting lag.** (cite index="27-1">When you apply a new or updated tag to a resource, it won't be visible in Azure Cost Management until the associated resource reports new activity, so historical cost before the tag existed stays unattributed</cite>.
- **Data Factory's own cost is not natively splittable by pipeline in Cost Management** — only by resource/meter. Getting true per-pipeline cost requires either the annotation + Monitor-tab correlation approach above, or exporting detailed usage data and joining it externally, which several real practitioners have run into as an open gap — (cite index="28-1">a common practitioner question is whether pipeline-run tags or annotations can be surfaced in the subscription-level cost analysis, since today the built-in tooling doesn't expose that granularity directly</cite>.
- **Shared/child resources spun up by a pipeline (e.g., a Databricks job cluster launched from ADF) often don't inherit your tags automatically** — (cite index="26-1">a Databricks job cluster launched by an ADF pipeline can be tracked by filtering cost by tag and job ID, but since the job ID changes on every pipeline run, this filtering is manual and cumbersome without a more automated tagging approach</cite>. Don't assume "I tagged my Data Factory" means "I can see Databricks child-cluster cost broken out automatically."
- **Interviewer question to expect:** "Finance asks you which team's workloads are driving ADF spend — how do you answer given ADF cost isn't billed per-pipeline?" → Correct answer acknowledges the platform limitation directly: use resource-group/resource tags for coarse allocation, pipeline annotations + Monitor correlation for finer investigation, and if true chargeback-grade granularity is required, either separate Data Factories per team/project or export detailed usage data for custom joining — not "just add more tags and hope."

---

## Subtopic 8 — Reducing Data Movement Volume (Filter Early, Columnar Formats)

### 1. WHAT
This is the practice of shrinking **how many bytes actually cross the wire and get processed** before any compute-tuning even matters: filtering rows/columns as early as possible in the pipeline (ideally at the source query, not after landing all data), and preferring **columnar, compressed formats** (Parquet, ORC, Delta) over row-based text formats (CSV, JSON) for anything beyond the initial raw landing zone.

### 2. WHY
DIU tuning, parallel copy, and Data Flow core-count tuning all optimize *how fast you move/process a given volume of bytes*. This subtopic instead reduces *the volume itself* — which is a multiplicative saving on top of every other optimization, and it's usually the single biggest lever available, because most cost/performance problems are really "we moved 10× more data than the downstream consumer needed."
- **Filter early**: a `SELECT col1, col2 FROM table WHERE date > X` at the *source* query moves only what's needed. Landing the full table into raw storage and filtering afterward in a Data Flow means you already paid the full DIU/network cost for data you're about to discard.
- **Columnar + compressed formats**: Parquet stores data column-wise with built-in compression and per-column statistics, meaning a query needing only 3 of 20 columns can skip reading the other 17 entirely (column pruning), and file sizes are typically 5–10× smaller than equivalent CSV, directly cutting both storage cost and the bytes any downstream Copy/Data Flow/Databricks job has to read.

### 3. WHERE ELSE
- **Data lakehouse architecture broadly** (Delta Lake, Apache Iceberg, Databricks Medallion architecture) — the Bronze→Silver→Gold pattern exists specifically to convert raw row-based landing data into progressively filtered, columnar, curated formats.
- **Data warehousing** — columnar storage engines (Synapse dedicated pools, Redshift, BigQuery, Snowflake) are built around this exact principle at the storage-engine level.
- **API design** — GraphQL's entire value proposition ("ask for exactly the fields you need") is the API-layer version of "filter early, move less."

### 4. HOW — exact steps
1. **Filter at source, not after landing** — open Copy activity `Copy_Sales_ADLS_to_ADLS` from Part 1 → **Source** tab → if source were relational, replace a "select whole table" dataset reference with a **Query** option and write an explicit column list + `WHERE` clause instead of `SELECT *`. For our file-based CSV source, the equivalent is: don't copy all 9 files if only 3 are needed for a given run — use **wildcard filters** or **file-list dataset** referencing only the required files.
2. **Convert to Parquet on landing**: build pipeline `PL_I10_Convert_To_Parquet`:
   - Copy activity, **Source**: `DS_I10_Sales_Source` (CSV, `raw/i10/*.csv`)
   - **Sink**: create new dataset `DS_I10_Sales_Parquet` → when creating the dataset, choose format **Parquet** (not DelimitedText) → path `curated/i10/parquet/`
   - **Sink** tab → **Compression type**: `snappy` (default, good balance of speed/ratio)
   - Debug → compare resulting file size in ADLS (Storage browser → check file size in bytes) against the original CSVs' combined size.
3. **Prove column pruning matters**: build a Data Flow `DF_I10_ColumnPruning_Test` reading only 2 of the 7 CSV columns via **Select** transformation immediately after source, sink to Parquet, and compare against a version that reads all 7 columns then drops 5 later — the *earlier* prune should show lower Data Flow processing time in the monitoring Gantt view, because Spark can push the projection down when reading Parquet but the improvement is visible on the *processing* side even from CSV since less data flows through the transformation graph.
4. **Check actual bytes read/written** for every test: Monitor tab → pipeline run → click the Copy/Data Flow activity → **Details** — compare "Data read" and "Data written" columns across your CSV-source vs Parquet-source variants.

### 5. EDGE CASES & Gotchas
- **Parquet has overhead on very small files** — for datasets under a few MB, Parquet's metadata/footer overhead can make it *larger* than compressed CSV; the columnar/compression benefit only pays off once files are large enough (this is genuinely visible on our tiny lab dataset — expect a smaller-than-expected win, which is the lesson).
- **Too many small Parquet files is its own anti-pattern** ("small file problem") — converting each of your 9 small CSVs into 9 small Parquet files doesn't help; production pipelines typically batch/compact into fewer, larger Parquet files (target: 100MB–1GB range) for optimal downstream read performance.
- **"Filter early" can conflict with raw-zone data lake principles** — many architectures deliberately land *everything* unfiltered in a raw/bronze zone for audit/replay purposes, and only filter when moving to silver/gold. The optimization then isn't "never land unfiltered data" — it's "never let *transformation/compute* activities process unfiltered data more than once," i.e., filter before the expensive step, not necessarily before the cheap landing step.
- **Interviewer question to expect:** "Your CSV-to-Parquet conversion pipeline didn't reduce cost — why?" → Check: (1) is the source already small enough that Parquet overhead cancels the benefit; (2) is the *reading* pipeline (downstream) still specifying `SELECT *` instead of column pruning, meaning the storage format changed but consumption pattern didn't; (3) is compression already effectively achieved another way (e.g., source was already gzip-compressed CSV).

---

## Subtopic 9 — Choosing Copy Activity vs Data Flow vs Databricks for a Workload

### 1. WHAT
This is the architectural decision layer sitting above all the tuning knobs covered so far: **Copy activity** (simple move/light-transform, no-code, DIU-based, cheapest for straightforward movement), **Mapping Data Flow** (no-code visual Spark transformations, cluster-based, good for medium-complexity business logic without writing Spark code), and **Databricks notebook/job** (full Spark/Python/Scala/SQL control, most powerful and most flexible, but requires actual coding and cluster management skills).

### 2. WHY
Picking the wrong tool for a workload is the most expensive mistake in this entire module, because it's a *structural* cost problem no amount of DIU/core-count/TTL tuning can fix. Using a Data Flow (Spark cluster spin-up, minutes of overhead) to do a trivial straight copy-with-rename is paying Spark-cluster prices for what a 4-DIU Copy activity would do in seconds. Conversely, trying to force complex multi-stage joins, custom Python ML scoring, or iterative algorithms into a Data Flow's visual transformation graph often results in a slower, harder-to-debug, and *more* expensive pipeline than just writing the logic directly in a Databricks notebook with a right-sized cluster.

### 3. WHERE ELSE
- **"Right tool for the job" is universal in data engineering** — the same decision tree exists in AWS (Glue vs. Lambda vs. EMR), GCP (Dataflow vs. Cloud Functions vs. Dataproc), and even outside cloud data engineering (choosing a script vs. a full application framework for a task).
- **Microsoft Fabric** — the same three-way decision (Fabric Pipelines/Copy, Fabric Dataflows Gen2, Fabric Notebooks/Spark) reappears almost identically, since Fabric inherited ADF's engine.

### 4. HOW — a decision framework, applied hands-on
Rather than a portal click-path (there's no single "choose tool" screen), build the actual decision skill by running the *same business requirement* through two of the three tools and comparing:

1. **Requirement**: "Aggregate total revenue per Region from the sales CSVs, filter out Region = null, output to a single curated table/file."
2. **Build it in Copy activity alone**: Not really possible beyond straight move — Copy activity has no aggregation capability. This is itself the lesson: **Copy activity's ceiling is schema mapping, basic type conversion, and column selection; anything requiring aggregation, joins, or row-level business logic is out of scope**, forcing you to Data Flow or Databricks.
3. **Build it in Data Flow** (`DF_I10_RevenueByRegion`): Source → Filter (`Region is not null`) → Aggregate (`group by Region, sum(Quantity*UnitPrice) as TotalRevenue`) → Sink. Debug and note: cluster spin-up time + processing time.
4. **Conceptually compare to Databricks** (you may not have a Databricks workspace provisioned yet if you haven't reached I4+'s Databricks module — if you do have one from an earlier module, actually build a 5-line PySpark notebook doing `df.filter(...).groupBy("Region").sum("Revenue")` and run it via an ADF **Databricks Notebook activity**; if not, reason through it conceptually): note that for this trivial aggregation, Databricks would add *more* overhead (notebook job cluster startup is comparable to or slower than Data Flow's Spark cluster startup) with no capability benefit — Databricks wins only when you need custom code (ML libraries, complex iterative logic, non-tabular processing like image/text) that Data Flow's visual transformations can't express.
5. Fill in this decision matrix as your deliverable artifact for this subtopic:

| Criterion | Copy Activity | Data Flow | Databricks |
|---|---|---|---|
| Can aggregate/join/filter with business logic? | No (schema/type only) | Yes (visual) | Yes (full code) |
| Cold-start overhead | Seconds | Minutes (Spark cluster) | Minutes (job cluster), longer if libraries install |
| Skill required | No-code | Low-code | Code (Python/Scala/SQL + Spark knowledge) |
| Best for | Straight move, format conversion, simple column mapping | Medium-complexity transforms, teams without strong Spark coders | Complex/custom logic, ML, non-tabular data, fine-grained performance control |
| Cost driver | DIU-hours | vCore-hours × cluster runtime (incl. TTL-driven idle time) | DBU-hours × VM cost × cluster runtime |

### 5. EDGE CASES & Gotchas
- **"We already have a Data Flow, let's just add one more transformation" is how Data Flows silently become unmaintainable** — a Data Flow with 15+ chained transformations doing what's really a full ETL job's worth of logic is often a sign the workload has outgrown the tool and belongs in Databricks with proper code review, testing, and version control.
- **Copy activity's simplicity is itself a cost feature, not just a capability limit** — if a requirement can be met by Copy activity's schema mapping alone, deliberately choosing Data Flow "for consistency" or "in case we need more later" is premature complexity that costs real money every run.
- **Databricks has a floor cost even for tiny jobs** — cluster startup (even with pools) and DBU billing granularity mean a Databricks notebook run has a cost floor that a well-tuned Copy activity for the same simple task will almost always beat.
- **Interviewer question to expect:** "A colleague built a Data Flow with 20 transformation steps including nested loops and custom expression-heavy calculated columns — what would you push back on?" → This is a strong candidate for migrating to Databricks: complex custom logic is more maintainable, testable, and often faster in actual Spark code than in a visual Data Flow graph once complexity crosses a threshold; the Data Flow's no-code UI stops paying for itself past a certain complexity level.

---

## Subtopic 10 — Benchmarking Pipeline Runs for Regression

### 1. WHAT
**Benchmarking for regression** means capturing a baseline performance/cost metric for a pipeline *before* a change, then re-measuring after the change, on comparable data volumes, so you can prove (not guess) whether a change made things better, worse, or made no meaningful difference — and catching future regressions (a pipeline that quietly got slower/more expensive after some unrelated change) before they become a production incident.

### 2. WHY
Every subtopic in this module (DIU, parallelism, core count, TTL, batch/incremental, format choice, tool choice) is only "tuning" if you can prove the before/after difference with a number. Without benchmarking discipline, engineers make configuration changes based on intuition, ship them, and never learn whether the change helped, hurt, or was a rounding error — this is precisely the gap between "guessing" and the module's stated goal of justifying every change with a metric. Regression benchmarking additionally protects against silent cost creep: a linked service update, a source schema change, or an Azure-side platform update can all quietly change a previously-tuned pipeline's behavior, and only a stored baseline lets you detect that.

### 3. WHERE ELSE
- **Software performance testing** — the exact same before/after discipline (load testing, APM baselines) applies to any application, not just data pipelines.
- **A/B testing and experimentation platforms** — the statistical discipline of "change one variable, measure against a baseline, don't declare a win on a single run" is the same principle used here at a much smaller scale.
- **Database query tuning** — DBAs benchmarking query plans before/after an index change is the relational-database version of this exact subtopic.

### 4. HOW — exact steps
1. **Establish a baseline metrics table** — don't rely on memory. Create `docs/i10/benchmark_log.csv` in your repo with columns: `RunDate, PipelineName, ConfigVariant, DIU, Parallelism, CoreCount, TTL, DurationSeconds, DataReadMB, DataWrittenMB, Notes`.
2. **Pull real numbers from Monitor, not estimates**: ADF Studio → **Monitor** → **Pipeline runs** → click a run → for each activity, open **Details** (eyeglasses icon) → record `Duration`, `Data read`, `Data written`, `Used data integration units` (or Data Flow's `Cluster startup time` vs `Transformation time` breakdown shown in the Data Flow monitoring Gantt view).
3. **Re-run every test from Subtopics 1–3 and 6–9 and log them** into this same file — you should now have real rows for DIU=Auto/4/16/32, parallelism=1/4/8, core count=16/32, batch vs incremental, CSV vs Parquet, Copy vs Data Flow.
4. **Compute percentage change**, not just raw numbers, for each comparison — e.g., "raising DIU from 4 to 16 reduced duration by 12% but this dataset is too small to show DIU's real-world impact; expect this gap to widen substantially at production data volumes since DIU scaling benefits grow with file count/size."
5. **Set up a lightweight regression guard** for ongoing use: add a **Web activity** or **Azure Function activity** at the end of key pipelines that compares the current run's duration (via `@activity('...').output` or the pipeline run's own `@pipeline().RunId` looked up in Monitor via SDK/REST) against a stored threshold, and fails/alerts if duration exceeds it by more than X% — for this learning module, it's enough to document this pattern conceptually and note it as a "Practice Target" extension rather than fully building the alerting Function, unless you want the extra practice.
6. **Version-control the benchmark log** alongside pipeline JSON — a benchmark number with no corresponding pipeline configuration snapshot in Git is not reproducible and therefore not useful evidence.

### 5. EDGE CASES & Gotchas
- **Debug runs are not reliable benchmarks** — Debug mode reuses warm clusters and can share compute context in ways published/triggered runs don't (see Subtopic 3's gotcha on this); always benchmark using a real triggered/published run for numbers you'll act on.
- **A single run is not a benchmark — it's an anecdote.** Cloud services have run-to-run variance (noisy neighbor effects, transient throttling, cold vs warm cluster luck); run each configuration at least 2–3 times and use the median, not a single lucky or unlucky run, especially before concluding a tuning change "didn't work."
- **Benchmarking on toy data and extrapolating linearly to production data is a common mistake** — DIU/parallelism/core-count benefits are frequently *non-linear* with data volume (some only kick in past a certain file-count or byte threshold), so always caveat lab-scale benchmark conclusions exactly as done in Subtopics 1, 3, and 8 above.
- **Interviewer question to expect:** "How do you know your Data Flow optimization actually helped in production, not just in your dev testing?" → Correct answer: compare triggered-run (not debug-run) durations before and after the change, across multiple runs, on production-representative data volume, with the same source data characteristics (file count/size) — and keep the baseline numbers stored somewhere durable (a log, a dashboard, Git-tracked file) so the comparison is possible at all months later.

---

## End of Module I10 — Cleanup / Pause Steps (Section 5 of Conventions)

Since I10 didn't require new billable PaaS resources beyond the custom Azure IR (which only bills when a Data Flow executes against it) and Debug sessions, cleanup is short but do not skip it:

1. **Turn off Data Flow Debug** if it's still on: ADF Studio → top toolbar → **Data flow debug** toggle → switch **Off**. (This is the single most common thing people forget, and it bills hourly while on.)
2. **Delete or archive test output data** you don't need to keep: Storage browser → `curated/i10/diu-test/`, `curated/i10/parquet/` → delete test artifacts you don't need for your portfolio/README, keep at least one representative Parquet output for evidence.
3. **Deactivate any triggers you activated for testing** in Subtopic 5: Manage → Triggers → select any I10-related trigger → **Deactivate**.
4. **Leave the custom Azure IR (`IR_I10_DataFlow_Tuning`) in place** — it costs nothing while idle and you'll likely reuse it in later modules; there's no "pause" action needed for it specifically, unlike a SQL DB or Databricks cluster in other modules.
5. **Check Cost Management → Cost analysis** (from Subtopic 7) one more time, filtered to today's date, to confirm no surprise ongoing meter is running.
6. **If you provisioned anything else experimentally** (e.g., you spun up a Databricks workspace just to test Subtopic 9's comparison) — pause/terminate that cluster now: Databricks workspace → Compute → select cluster → **Terminate** (not just "stop the notebook").

---

## End of Module I10 — Git / GitHub Workflow

**Export from ADF Studio:**
1. ADF Studio → top toolbar → **Export ARM template** (if not in Git mode) → download the ARM template zip → extract into `modules/i10-performance-tuning-cost-optimization/arm/`
2. If your factory is already in **Git integration mode**, publishing to your collaboration branch already writes pipeline/dataflow JSON into the linked repo — copy/organize those files into the module folder structure instead of re-exporting manually.
3. Manually export: pipeline JSON for `PL_I10_CopyDIU_Test`, `PL_I10_ParallelCopy_Test`, `PL_I10_DataFlow_Compute_Test`, `PL_I10_Incremental_Load`, `PL_I10_Batch_Load`, `PL_I10_Convert_To_Parquet`, `DF_I10_RevenueByRegion` (and its Data Flow JSON) into `modules/i10-performance-tuning-cost-optimization/pipelines/` and `.../dataflows/`
4. Copy your `benchmark_log.csv` into `modules/i10-performance-tuning-cost-optimization/docs/`
5. Take screenshots of: the DIU comparison table with Details pane visible, the Data Flow Gantt view showing cluster startup vs transform time, the Cost Management tag filter view, and the decision matrix from Subtopic 9 → save into `.../screenshots/`
6. Write a short `README.md` in the module folder summarizing what was tuned and the before/after numbers.

**Git commands:**
```bash
git add modules/i10-performance-tuning-cost-optimization/
git commit -m "I10: performance tuning & cost optimization - DIU, parallelism, Data Flow compute, concurrency, incremental loads, Parquet, tool selection, benchmarking"
git push origin feature/i10-performance-tuning-cost-optimization
```

**PR / merge steps:**
1. Open a Pull Request: `feature/i10-performance-tuning-cost-optimization` → `main`
2. Title: `I10: Performance Tuning & Cost Optimization`
3. In the PR description, paste your benchmark results table and the decision matrix from Subtopic 9 as evidence of what was tested
4. Self-review the diff (or have a peer review it if you're doing this collaboratively)
5. Merge to `main` (squash or merge commit, per your usual convention), then locally:
```bash
git checkout main
git pull origin main
git branch -d feature/i10-performance-tuning-cost-optimization
```

---

## Module I10 Progress Tracker — Final

| Subtopic | Status |
|---|---|
| 1. DIU tuning for Copy activity | ✅ Done |
| 2. Parallel copy & partition options | ✅ Done |
| 3. Data Flow compute optimization | ✅ Done |
| 4. Pipeline & activity concurrency limits | ✅ Done |
| 5. Minimizing unnecessary trigger runs | ✅ Done |
| 6. Batch vs incremental cost trade-offs | ✅ Done |
| 7. Monitoring cost via Cost Management + tags | ✅ Done |
| 8. Reducing data movement volume | ✅ Done |
| 9. Choosing Copy vs Data Flow vs Databricks | ✅ Done |
| 10. Benchmarking pipeline runs for regression | ✅ Done |
| Cleanup, Git export/PR | ✅ Done |

---

## Mastery Check

### Full Recap (self-check nothing was skipped)
You should now be able to explain, with a metric-backed reason, each of:
1. Why DIU is capped/floored by source-sink pair and file count, not just what you type
2. When raising Degree of Copy Parallelism does *nothing* (no partitioning on a relational source)
3. How TTL and cluster reuse eliminate repeated Spark cold-starts, and why Debug-mode masks the true cold-start cost
4. Why pipeline `Concurrency=1` and ForEach `batchCount` (max 50) protect both downstream systems and your bill
5. How to find and eliminate trigger runs that succeed but process zero rows
6. Why incremental load's savings compound with data volume while batch load's cost grows linearly with total table size
7. Why ADF's native cost data can't be split per-pipeline, and how tags + annotations partially work around that
8. Why filtering early and using Parquet reduces cost *multiplicatively* on top of every compute-tuning lever
9. The decision boundary between Copy activity, Data Flow, and Databricks based on transformation complexity
10. Why a single Debug run is not a benchmark, and what a defensible before/after comparison requires

### 15 Unseen Scenario-Based Practice Questions (no answers shown — attempt these yourself first)

1. A Copy activity moving 50,000 tiny 2KB files from Blob to ADLS is taking 6 hours despite DIU set to 256. What's your first hypothesis and how would you confirm it?
2. Your Data Flow pipeline runs hourly, and each run shows a 4-minute "cluster startup" segment in the Gantt view even though runs are only 12 minutes apart. What single IR setting do you check first, and what value would you try?
3. A ForEach with `batchCount=20` iterating over API calls starts throwing HTTP 429 errors after run #8 succeeded fine last week when volume was lower. What's your fix, and what's the wrong fix a junior engineer might try instead?
4. Finance asks why the Data Factory bill tripled this month with no new pipelines added. Walk through your investigation using Cost Management, tags, and Monitor — in what order do you check things?
5. You're asked to load a 2TB Azure SQL table daily where roughly 0.1% of rows change per day. Justify, with a rough DIU-hour cost projection, why incremental load is worth the added engineering complexity here.
6. A stakeholder insists on a Storage Event trigger with no path/suffix filter "to keep it simple." Six months later, the pipeline has run 40,000 times instead of an expected 4,000. Explain what likely happened and the fix.
7. Your Data Flow has 22 chained transformations including three nested conditional-split branches and a custom complex expression doing string parsing. Performance is degrading and nobody wants to touch it. What's your architectural recommendation and why?
8. You benchmark DIU=4 vs DIU=32 on a 100MB single-file CSV-to-CSV copy and see no duration difference. Explain why, referencing the actual DIU allocation rules, not just "small file."
9. A colleague sets Data Flow compute to Memory Optimized with 144 cores "to be safe" for a nightly job that processes 200MB of data. What's your pushback, framed in cost terms?
10. Two triggers, one Schedule (every 15 min) and one Storage Event, both point at the same pipeline that loads the same target table. What's the risk, and which concurrency setting mitigates it?
11. You need to prove to your manager that switching a pipeline's landing format from CSV to Parquet actually reduced cost, not just changed file extension. What two Monitor-tab metrics would you pull before/after, and over how many runs?
12. Your incremental-load watermark is a simple "last loaded date" and finance reports discrepancies where transactions from 3 days ago are still missing after multiple runs. What's the likely root cause and the fix?
13. Someone proposes building a "simple filter and rename" requirement — currently a Copy activity — as a Data Flow instead, "for future flexibility." What cost argument would you make against this, and under what future condition would you concede the Data Flow is justified?
14. A Databricks-based transformation and a Data-Flow-based transformation both complete the same aggregation task in roughly the same wall-clock time on your test dataset. What's the ONE additional factor (not raw speed) that should decide which one goes to production?
15. You're asked to set up a regression-detection mechanism so that if a previously-tuned pipeline silently gets 3x slower next quarter, someone finds out automatically rather than a user complaining. Sketch, at a high level, what you'd build and where the baseline numbers would need to live.

### Practice Target Artifact
Build and submit:
- **15–20 tuning/optimization scenarios**, each documented as: the change made, the setting(s) touched, and the measured before/after metric (duration, DIU used, data read/written, or cost projection) — pulling from your actual `benchmark_log.csv`
- **One consolidated before/after performance comparison document** (a table or short report) summarizing the single most impactful change you found in this module, with the supporting numbers and a one-paragraph justification of *why* that change had the largest effect, tying back to the underlying mechanism (not just "it got faster")

### "You are ready for the next module if..." Checklist
- [ ] You can explain why a DIU or parallelism change had *no effect* in at least one of your own test runs, not just when it worked
- [ ] You have a real, populated `benchmark_log.csv` with numbers pulled from Monitor's Details pane, not estimated
- [ ] You can state, without looking it up, the decision boundary between Copy activity, Data Flow, and Databricks
- [ ] You've turned off Data Flow Debug and confirmed no idle billable resource is running right now
- [ ] You've pushed your module branch and opened/merged the PR into `main`
- [ ] You could walk an interviewer through justifying a tuning change using a metric, cold, with no notes
