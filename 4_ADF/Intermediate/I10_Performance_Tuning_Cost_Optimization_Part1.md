# Module I10 — Performance Tuning & Cost Optimization (Part 1 of 2)

**Purpose:** Make pipelines fast and cheap on purpose, not by accident.

**What I must be able to do by the end of this module:** Take a slow or expensive pipeline and justify each tuning change with a metric, not a guess.

---

## 0. Before You Touch Anything — Module Setup

### 0.1 New Azure resources needed for this module

I10 is a *tuning* module, not a *new-service* module. You should already have from earlier modules:

- Resource Group: `rg-adf-learning`
- Data Factory: `adf-learning-dev`
- Storage Account: `stadflearningdev` (ADLS Gen2)
- At least one Mapping Data Flow and one Copy activity pipeline from I4+/A-series modules

**No new PaaS resource is mandatory for I10.** However, two *optional, zero-cost or near-zero-cost* things I recommend provisioning:

1. **A custom Azure Integration Runtime (Azure IR)** — this is a *logical* IR, not a VM. It costs **nothing to create**; you only pay when it executes a Data Flow. You need this because the Auto-Resolve IR does not let you configure TTL, core count, or region pinning — and TTL/core-count tuning is a core subtopic of this module. <cite index="19-1">The compute environment the data flow runs on is the autoresolve Azure integration runtime by default; core count and compute type can only be specified if the autoresolve Azure Integration runtime is used, or you create your own IR to pin region, compute type, core count, and TTL.</cite>
2. **Azure Cost Management + Billing** — this is already part of every subscription, free, no provisioning step. You will just be pointed to a blade you haven't visited yet.

**Portal steps for the custom Azure IR** (create now, we will tune it in subtopic 3):

1. ADF Studio → **Manage** (toolbox icon, left nav) → **Integration runtimes** → **+ New**
2. Choose **Azure, Self-Hosted** tile → click **Azure**
3. Name: `IR_I10_DataFlow_Tuning` (per your `IR_` convention — add this to your naming doc if not already there)
4. **Data flow runtime** tab → check **Enable Data Flow runtime**
5. Leave the rest as defaults for now — we configure Compute Type, Core Count, and TTL in Subtopic 3 (HOW section) so you can see cost-per-second first.
6. **Create**

> ⚠️ **Cost warning:** Creating the IR entry itself is **free**. Cost only starts the moment a Data Flow activity actually *executes* against it (cluster spin-up). Do not click "Test connection" repeatedly if it triggers a live cluster — for Data Flow IRs, Test Connection does not spin a cluster, so this is safe.

### 0.2 Git — start of module

If you deleted resources after I9, restore what's needed from GitHub first:

```bash
# from your local repo root
git checkout main
git pull origin main
# restore last published ARM template / pipeline JSON if resources were deleted
# (re-import via ADF Studio > Manage > ARM template > Import, pointing at
#  /modules/i9-<slug>/arm/ or the relevant prior module folder)
```

Create this module's feature branch:

```bash
git checkout -b feature/i10-performance-tuning-cost-optimization
mkdir -p modules/i10-performance-tuning-cost-optimization/{arm,pipelines,dataflows,docs,screenshots}
```

### 0.3 Dataset for this module

**Option chosen: (a) small inline dataset — because I10 is about *behavior under configuration changes*, not about proving you can handle big data.** You need a dataset large enough that DIU/parallelism/core-count changes produce a *measurable* time difference, but small enough that you can run the same pipeline 10–15 times today without burning your trial credit.

**Inline sample — `sales_transactions.csv`** (save this as-is to `raw/i10/sales_transactions.csv` and upload to ADLS at `raw/i10/sales_transactions.csv`; also generate 8 more files following the same schema with different random values, each ~200 rows, named `sales_transactions_02.csv` … `sales_transactions_09.csv`, so you have **multiple files** to test file-count-driven parallelism):

```csv
TransactionID,StoreID,ProductID,Quantity,UnitPrice,TransactionDate,Region
1001,S01,P001,3,19.99,2026-01-02,East
1002,S02,P002,1,49.50,2026-01-02,West
1003,S01,P003,5,9.25,2026-01-03,East
1004,S03,P001,2,19.99,2026-01-03,South
1005,S02,P004,7,3.10,2026-01-04,West
```
(continue this pattern to ~200 rows per file; randomize StoreID S01–S05, ProductID P001–P020, Quantity 1–10, UnitPrice, dates across Jan 2026, Region East/West/South/North)

**Upload steps:**
1. Storage Account `stadflearningdev` → Containers → `raw` (create if missing, access level Private)
2. Create folder path `i10/` inside `raw`
3. Upload all 9 CSV files into `raw/i10/`

**Why 9 files instead of 1 big file:** several subtopics in this module (parallel copy, DIU tuning) behave differently depending on **file count** vs **file size** — <cite index="6-1">by default, ADF's auto-scaling primarily uses the number of files to determine parallelism, not file size, treating each file as a unit of work when allocating DIUs/parallelCopies</cite>. You cannot see this effect with a single file.

---

## Subtopic 1 — Data Integration Unit (DIU) Tuning for Copy Activity

### 1. WHAT
A **Data Integration Unit (DIU)** is Microsoft's abstracted unit of compute power — CPU, memory, and network throughput — allocated to a single Copy activity run on the **Azure Integration Runtime** (not Self-Hosted IR, which has no DIU concept; it's bound by your own VM's resources instead). You set it on the Copy activity's **Settings** tab, either as a fixed number or `Auto`.

### 2. WHY
Every Copy activity run is billed partly on **DIU-hours consumed**. A pipeline that finishes in 2 minutes on 16 DIUs is not automatically cheaper than one that finishes in 6 minutes on 4 DIUs — you're billed for DIU × duration, so throwing more DIUs at a small file often **triples your cost for a marginal time saving**, while under-provisioning DIUs on a genuinely large multi-file load leaves throughput on the table and makes your pipeline miss its SLA window. Tuning DIU is the single highest-leverage cost/speed lever on Copy activities because it directly controls the compute meter.

### 3. WHERE ELSE
- **Synapse Pipelines** — identical Copy activity, identical DIU concept, because Synapse Pipelines share the ADF engine.
- **Fabric Data Factory (Pipelines)** — same DIU-based Copy activity model carried into Microsoft Fabric.
- Conceptually equivalent to tuning **DTU/vCore on Azure SQL** or **RU/s on Cosmos DB** — you are always paying for "how much simultaneous compute did I reserve," and over-provisioning any of these silently inflates a bill nobody reviews until month-end.

### 4. HOW — Azure Portal / ADF Studio, exact steps
1. Open ADF Studio → **Author** → **Pipelines** → create pipeline `PL_I10_CopyDIU_Test`
2. Drag a **Copy data** activity onto the canvas, name it `Copy_Sales_ADLS_to_ADLS`
3. **Source** tab → dataset `DS_I10_Sales_Source` pointing at `raw/i10/*.csv` (wildcard file path so all 9 files are picked up)
4. **Sink** tab → dataset `DS_I10_Sales_Sink` pointing at `curated/i10/diu-test/`
5. **Settings** tab → locate **Data integration units** dropdown
   - Leave as **Auto** for baseline run → <cite index="2-1">if not specified or you choose "Auto," the service dynamically applies the optimal DIU setting based on your source-sink pair and data pattern</cite>
   - Note: for file-to-file copies with multiple files, <cite index="3-1">the supported range is 4-256 depending on the number and size of the files, with the default determined by the service typically between 4 and 32</cite>
6. Click **Debug**, expand the run in the output pane, open **Details (eyeglasses icon)** → note **Used data integration units** and **Duration**. Record both.
7. Go back to Settings, change **Data integration units** from Auto to a **fixed value of 4** → Debug again → record duration and used DIU.
8. Repeat with **16** and (if your files are big enough to allow it) **32**.
9. Build a small results table (you'll paste this into your Module Progress Tracker and later Benchmarking subtopic):

| DIU Setting | Duration (Debug run) | Data read | Notes |
|---|---|---|---|
| Auto | ___ | ___ | service-chosen DIU shown in Details pane |
| 4 | ___ | ___ | |
| 16 | ___ | ___ | |
| 32 | ___ | ___ (likely capped) | |

### 5. EDGE CASES & Gotchas
- **You set 32 but the run report still shows 4 used.** This is expected, not a bug — ADF **caps effective DIU based on file count/size**, and small files or a single-file sink can force it back down regardless of what you typed; <cite index="9-1">DIU is decided based on the data stores at runtime, depending on factors like whether the copy is single-file vs multi-file, or file store vs non-file store</cite>.
- **Copying into Synapse via PolyBase/COPY statement caps DIU at 2**, regardless of your setting — <cite index="8-1">when copying into Azure Synapse Analytics using PolyBase or the COPY statement, the default DIU is only 2, unlike other file-to-non-file scenarios which can use 4-256</cite>. Interviewers love asking "why didn't raising DIU speed up my Synapse load?" — this is the answer.
- **Self-Hosted IR has no DIU setting.** If your source is on-prem/behind a Self-Hosted IR, throughput is governed by the SHIR machine's CPU/memory/NIC and the number of SHIR nodes, not DIU — don't waste time hunting for a DIU dropdown that affects it.
- **Cost trap:** setting a high fixed DIU "just in case" on every pipeline is one of the most common junior-engineer mistakes found in cost reviews — it silently multiplies the DIU-hour meter on every single run, forever, for a one-time historical load that no longer needs it.
- **Quota:** default DIU ceiling per Copy activity is 256; if you need more parallel throughput than that, the answer is not "ask for a quota increase," it's re-architecting into multiple parallel Copy activities or moving heavy transform work to Data Flow/Databricks.
- **Interviewer question to expect:** "Your Copy activity duration didn't change when you doubled DIU — why?" → correct answer: DIU scaling only helps when the bottleneck is compute/network on the *integration runtime side*; if the bottleneck is sink write throughput (e.g., a small Azure SQL DTU tier) or source read throughput (e.g., a throttled REST API), more DIU does nothing.

---

## Subtopic 2 — Parallel Copy & Partition Options for Source Reads

### 1. WHAT
**Parallel copy** (`parallelCopies`) controls how many concurrent read/write "threads" a single Copy activity opens against the source and sink, independent of DIU. **Partition options** (available on partition-capable sources like Azure SQL DB, Synapse, Oracle, SQL Server, Teradata, PostgreSQL) let ADF split *one* large table into multiple logical chunks so parallel copy has something real to divide across, rather than parallelizing a single unsplittable stream.

### 2. WHY
DIU tells ADF *how much power* it has; parallel copy + partitioning tells it *how to use that power concurrently*. <cite index="4-1">Parallel copy is orthogonal to Data Integration Units or Self-hosted IR nodes — it is counted across all the DIUs or Self-hosted IR nodes</cite>. Without partitioning, a 300-million-row single-table copy is read as one serial stream no matter how many DIUs you allocate — this is the exact failure mode a real Microsoft Q&A case hit: a 61 GB / 300M row SQL-to-SQL copy taking 13–14 hours because partition options weren't configured, even though DIU and parallelism were being tuned.

### 3. WHERE ELSE
- **Databricks/Spark** — identical concept: repartitioning a DataFrame before a wide operation is the Spark-native version of what ADF partition options do for Copy.
- **SQL Server BCP / bulk-copy tooling** — DBAs have used partition-parallel bulk export for decades; ADF's partition option is a managed wrapper on the same idea.
- **Any ETL tool moving from an RDBMS** (Informatica, SSIS, Fabric Data Pipelines) — partitioned parallel extract is the standard pattern for large table sources everywhere, not an ADF-only trick.

### 4. HOW — exact steps
1. In `PL_I10_CopyDIU_Test` (or a new pipeline `PL_I10_ParallelCopy_Test` if your source isn't relational), open the Copy activity → **Source** tab.
2. If source is a partition-capable relational store (Azure SQL DB used here as the example, since file-based sources shown below use a different lever):
   - Under **Source** tab, find **Enable partitioning** (sometimes shown as "Partition option") → toggle on
   - **Partition options** dropdown: choose **Dynamic range** for a numeric/date key, or **Physical partitions of table** if the source table already has SQL Server partitioning
   - **Partition column name**: pick your primary key or an evenly-distributed integer/date column (e.g., `TransactionID`)
   - **Partition upper bound / lower bound**: leave blank to let ADF auto-detect min/max, or set explicitly if you know the range
3. **Settings** tab → **Degree of copy parallelism** → this is the field that actually sets `parallelCopies`. Leave **Auto** for baseline, then test explicit values: 1, 4, 8.
4. For **file-based sources** (our CSV files), there's no partition-column concept — parallelism here is driven by **file count**, and ADF splits work per-file automatically: <cite index="4-1">for copy between file stores, parallelCopies determines the parallelism at the file level, and the chunking within each file happens automatically and transparently underneath</cite>.
5. Debug the pipeline at parallelism = 1, then 4, then 8. Record duration each time in the same tracking table style as Subtopic 1.
6. **Watch the sink**, not just ADF: if sink duration doesn't drop as you raise parallelism, the sink (not ADF) is your bottleneck — check the sink's own metrics (e.g., Azure SQL DTU percentage) in parallel with these test runs.

### 5. EDGE CASES & Gotchas
- **Raising Degree of Copy Parallelism without partitioning does nothing** for a single-table relational source — there's nothing to split into parallel streams. This is the #1 "I raised parallelism and nothing happened" ticket.
- **Partitioning can silently drop or duplicate rows** if you pick a skewed partition column (e.g., a status flag with 3 values instead of a high-cardinality key) — one partition ends up huge, others near-empty, and total wall-clock time barely improves ("data skew").
- **Sink connection limits matter more than people expect.** Azure SQL DB at a low DTU tier has a hard cap on concurrent connections; pushing parallelism to 8+ against a Basic/S0 tier can trigger throttling errors (`40501`, `40613`) rather than speeding anything up.
- **File-store-to-file-store copies get their parallelism from file count**, so a single 5 GB file behaves like `parallelCopies=1` no matter what you set — split large single files upstream if you need this lever to matter.
- **Interviewer question to expect:** "You have one 200 GB table in Azure SQL and Copy activity is slow — what two settings do you check, in what order?" → Answer: check/enable **partitioning** first (nothing to parallelize without it), *then* tune degree of copy parallelism and DIU together, and confirm sink tier can absorb the concurrent connections.

---

## Subtopic 3 — Data Flow Compute Optimization (Core Count, Compute Type, TTL, Cluster Reuse)

### 1. WHAT
Every Mapping Data Flow executes on a **managed Apache Spark cluster** behind an Azure Integration Runtime. Four settings control its cost and speed:
- **Compute type**: General Purpose, Memory Optimized, or Compute Optimized
- **Core count**: total v-cores in the cluster — <cite index="11-1">supported values are 8, 16, 32, 48, 80, 144, and 272</cite>
- **Time To Live (TTL)**: minutes the cluster stays warm after a job finishes before being torn down
- **Cluster reuse**: whether a subsequent Data Flow activity within the TTL window reuses the still-warm cluster instead of cold-starting a new one

### 2. WHAT (cont'd) / WHY
Spark cluster startup is **not instant** — <cite index="13-1">each data flow startup takes roughly 4-5 minutes to complete, so two sequential data flows with no reuse configured can cost up to 10 minutes of pure cluster start-up time before any actual data processing happens</cite>. That startup time is billed. TTL exists specifically to let you pay for one warm-up instead of N warm-ups when you have sequential or frequent Data Flow runs. Core count and compute type exist because a transformation-heavy or memory-heavy flow (large joins, window functions, many aggregations) genuinely needs more distributed compute — but paying for 80 cores to transform a 5 MB file is pure waste.

### 3. WHERE ELSE
- **Databricks cluster policies** — "cluster pools" with idle-termination timers are the direct Databricks equivalent of TTL/cluster-reuse.
- **Synapse Spark pools** — same auto-pause / warm pool concept, same trade-off between cold-start latency and idle billing.
- **Any serverless-compute-on-demand system** (AWS Glue, EMR Serverless) faces this identical warm-pool-vs-cold-start economics problem.

### 4. HOW — exact steps
1. ADF Studio → **Manage** → **Integration runtimes** → open `IR_I10_DataFlow_Tuning` (created in section 0.1) → **Edit**
2. **Data flow runtime** tab → set:
   - **Compute type**: `General Purpose` (default recommendation for most workloads; switch to Memory Optimized only if you see out-of-memory errors, Compute Optimized only for CPU-bound, low-memory transforms)
   - **Core count**: start at `8 + 8` (8 driver + 8 worker = 16 total, the documented minimum recommendation) — <cite index="16-1">a minimum compute type of General Purpose with an 8+8 (16 total v-core) configuration and a 10-minute TTL is the minimum recommendation for most production workloads</cite>
   - **Time to live**: `10` minutes to start
3. **Save**
4. Build/open a Mapping Data Flow `DF_I10_Sales_Transform` (simple: source → derived column → aggregate → sink, using the sales CSVs) and a pipeline `PL_I10_DataFlow_Compute_Test` that runs it via an **Execute Data Flow** activity.
5. In the Execute Data Flow activity → **Settings** tab → **Integration runtime** dropdown → select `IR_I10_DataFlow_Tuning` (not Auto-Resolve — Auto-Resolve can't be TTL-tuned).
6. Debug the pipeline **twice in a row within the TTL window** and compare the second run's startup segment (in the monitoring Gantt view) to the first — the second should show near-zero cluster spin-up.
7. Now go back to the IR and raise **Core count** to `32` (16+16), rerun the same Data Flow, and compare total duration — this shows you the core-count-vs-speed curve on your own dataset (on a tiny CSV set, expect **little to no improvement**, which is itself the lesson).
8. Optional: to size compute dynamically instead of a fixed IR setting, use **Add dynamic content** on the Execute Data Flow activity's Compute properties, driven by a preceding **Get Metadata** activity that checks source folder size — <cite index="19-1">the Core Count and Compute Type properties can be set dynamically at runtime by using Lookup or Get Metadata to find the source dataset size, then adding dynamic content to the Data Flow activity properties, choosing small/medium/large or a fully custom compute size</cite>.

### 5. EDGE CASES & Gotchas
- **Debug-mode cluster behavior is different from published-pipeline behavior.** <cite index="18-1">Debug mode does reuse the cluster for multiple test runs, but only for unpublished debug pipeline executions — in normal (published/triggered) execution, each run gets its own cluster or uses TTL as configured</cite>. Don't benchmark TTL savings using only Debug runs — trigger a real pipeline run to see the true cold-start cost.
- **Debug sessions bill hourly whether you're actively clicking or not.** <cite index="20-1">A debug session defaults to an 8-core general-compute cluster with a 60-minute TTL and times out after 60 minutes of idle — you are charged hourly for the entire time the debug session toggle is on</cite>. Turning off the Data Flow Debug toggle the moment you're done testing is a direct cost control, not a nice-to-have.
- **More cores ≠ automatically faster** for small or poorly-partitioned data — Spark has task-scheduling and shuffle overhead; a cluster with 80 cores processing a 10 MB CSV can be *slower* wall-clock than 8 cores because of coordination overhead, and it is definitely more expensive.
- **Memory Optimized is the most expensive compute type per core** — <cite index="17-1">memory optimized has the highest price-point per core, but also tends to result in more successful pipelines, so switch to it only if you see out-of-memory errors when executing data flows</cite>; don't default to it "to be safe."
- **Auto-Resolve IR cannot be TTL-tuned or region-pinned** — if you see a Data Flow always paying full cold-start cost with no way to fix it, check whether it's still on Auto-Resolve.
- **Interviewer question to expect:** "Two Data Flows run back-to-back in the same pipeline and the second one still takes 5 minutes to start — what's wrong?" → Check: (1) is a custom IR with TTL assigned, not Auto-Resolve; (2) is TTL long enough to bridge the gap between the two activities; (3) is `cleanup` (a related API property) forcing recycle before reuse — <cite index="11-1">if cleanup is set to false, the cluster will not be recycled and will be reused by the next data flow activity run until TTL is reached; default is true</cite>, so an engineer who left `cleanup` at its default `true` may be unintentionally tearing the cluster down early depending on API/JSON authoring.

---

## Subtopic 4 — Pipeline & Activity Concurrency Limits

### 1. WHAT
**Concurrency** in ADF is controlled at two levels: (a) the **pipeline-level `concurrency` setting** (General tab of the pipeline, or the trigger's concurrency behavior), which caps how many instances of the *same* pipeline can run at once; and (b) **activity-level concurrency inside loops** — specifically the **ForEach activity's `batchCount`** (max 50) which controls how many iterations run in parallel, and the **isSequential** flag which forces strictly one-at-a-time execution.

### 2. WHY
Concurrency limits exist to protect **downstream systems** and **your bill** simultaneously. A ForEach over 200 files with `isSequential=false` and no `batchCount` cap will try to fire many parallel activity runs at once — each one consuming its own DIU allocation and Integration Runtime capacity concurrently, which can (a) overwhelm a rate-limited source API, (b) exceed sink connection limits, and (c) spike your DIU-hour and orchestration-activity billing all in the same few minutes instead of smoothing it out. Conversely, forcing everything sequential when it doesn't need to be wastes wall-clock time for no cost benefit once you're already paying for the orchestration run.

### 3. WHERE ELSE
- **Azure Functions / Logic Apps** — concurrency throttling on triggers is the same underlying idea: protect downstream capacity.
- **Kubernetes `maxUnavailable`/`maxSurge`**, **API Gateway rate limiting**, **database connection pool `max_connections`** — every distributed system needs a knob that says "how much can run at once," and ADF's concurrency settings are that knob for orchestration.

### 4. HOW — exact steps
1. Open pipeline `PL_I10_ParallelCopy_Test` (or any existing pipeline) → click empty canvas (no activity selected) → **General** tab in the bottom pane → **Concurrency** field. This caps concurrent *runs of this whole pipeline* (e.g., set to `1` to guarantee no overlapping runs if a trigger fires while a previous run is still active).
2. Add a **ForEach** activity: Author → drag ForEach onto canvas, connect it after a **Get Metadata** activity that lists files in `raw/i10/`.
3. ForEach → **Settings** tab:
   - **Sequential**: checkbox — leave **unchecked** to allow parallelism (default max is 20 concurrent iterations if left unset once unchecked; note the hard ceiling)
   - **Batch count**: explicit field — set to `4` to test a capped-parallel run, and separately test `20` (near the max) to see the difference; **maximum allowed value is 50**
4. Inside the ForEach, put a Copy activity that processes one file per iteration.
5. Debug at `batchCount=1` (effectively sequential), then `4`, then `20`. Record total pipeline duration and, critically, check the **sink or source's own throttling metrics** at each level (e.g., HTTP 429s from a REST source, or DTU spikes on a SQL sink) — this is the "metric, not a guess" requirement for this module.
6. If using a **tumbling window trigger**, also check its own **Max concurrency** property (Trigger's properties pane) — this independently limits how many trigger-driven runs of the *same pipeline* execute concurrently across different time windows, separate from the pipeline's own Concurrency setting.

### 5. EDGE CASES & Gotchas
- **`batchCount` max is 50** — if you truly need more parallel units of work than that, you need nested ForEach patterns or a different orchestration shape (e.g., fan-out via separate pipeline invocations), not a bigger batchCount.
- **`isSequential=true` silently caps batchCount to 1** — if someone sets `batchCount=20` but also checks Sequential, they'll see no parallelism and wrongly conclude "batchCount doesn't work."
- **Pipeline-level Concurrency defaults to 1 in older ADF factories and higher in newer ones depending on ADF version** — never assume; always check it explicitly when debugging "why did two trigger fires overlap/not overlap."
- **Downstream throttling looks like an ADF problem but isn't** — a ForEach with high batchCount hitting a REST API that returns HTTP 429 (Too Many Requests) will show up in ADF monitoring as *activity failures*, misleading engineers into "tuning ADF" when the real fix is lowering batchCount or adding retry-with-backoff on the activity's **Retry** policy (General tab of the inner activity).
- **Interviewer question to expect:** "Your nightly pipeline occasionally runs twice at once and corrupts a table — what's the one-setting fix?" → Set pipeline-level **Concurrency = 1** (or set the trigger to not allow overlapping runs), rather than adding application-level locking logic as a first resort.

---

## Subtopic 5 — Minimizing Unnecessary Trigger Runs

### 1. WHAT
This is about eliminating **pipeline runs that execute but produce no useful new work** — caused by overly-frequent schedule triggers, tumbling window triggers with unnecessary backfill/retry storms, or event-based triggers firing on irrelevant blob events (e.g., temp files, `_SUCCESS` markers, directory-listing artifacts).

### 2. WHY
Every pipeline run — even one that does almost nothing — consumes a **billable orchestration activity run**, plus whatever Copy/Data Flow/Lookup activities it contains, plus (if it uses a custom Data Flow IR) potentially a cluster spin-up. A schedule trigger firing every 5 minutes "just in case" when data actually only lands once an hour multiplies your bill by ~12× for zero additional business value. This is one of the most common real-world cost audits finding: teams over-schedule "to be safe" and never revisit the cadence once the pipeline is stable.

### 3. WHERE ELSE
- **Cron-job sprawl** in any traditional scheduler (Airflow, cron, Control-M) — the same "polling too often" anti-pattern.
- **Event-driven architectures generally** (Event Grid, Service Bus, Lambda triggers) — filtering out noisy/irrelevant events at the trigger definition level (not inside the handler) is the standard cost-control pattern everywhere, not an ADF-specific idea.

### 4. HOW — exact steps
1. **Audit existing triggers**: ADF Studio → **Manage** → **Triggers** → open each one, note its type (Schedule / Tumbling Window / Storage Event / Custom Event) and cadence.
2. **For Schedule triggers**: open → **Edit** → check **Recurrence** (e.g., "Every 5 Minutes" vs "Every 1 Hour") against how often source data *actually* changes — align cadence to real data arrival, not convenience.
3. **For Storage Event triggers**: open → **Edit** → check the **Blob path begins with / ends with** filters. Add a specific suffix filter (e.g., ends with `.csv`) so temp files, `.tmp` artifacts, or directory markers written by the same upload process don't each fire a full pipeline run.
4. **For Tumbling Window triggers**: check **Max concurrency**, **Retry policy** (retry count × retry interval), and **Delay** — an aggressive retry policy on a trigger whose upstream dependency frequently fails can silently multiply run attempts; tune retry count down and add a **dependency** (trigger dependency on another tumbling window trigger) instead of blind retries.
5. **Disable, don't delete**, any trigger you're not actively using during this learning module: select trigger → **Deactivate** — this keeps the JSON in Git history but guarantees zero accidental billing while you're not working.
6. **Monitor** tab → **Trigger runs** → filter by pipeline, sort by "Succeeded with no data processed" pattern (you'll typically confirm this by checking Copy activity's rows-read count = 0 on those runs) to quantify how many historical runs were genuinely wasted.

### 5. EDGE CASES & Gotchas
- **Storage Event triggers fire on *every* blob create/rename in the watched path by default** unless you add path/suffix filters — including files your own pipeline writes back into the same container, which can create an accidental trigger loop if source and sink share a container.
- **Tumbling window backfill is a silent cost multiplier.** Enabling backfill from a start date in the past on a newly created tumbling window trigger will immediately queue and run *every* historical window — this can trigger dozens or hundreds of runs in minutes if you're not careful with the start date.
- **"Succeeded" doesn't mean "useful."** A schedule-triggered pipeline that runs every 5 minutes and finds zero new files still shows a green checkmark in Monitor — cost audits must look at *rows processed*, not just run status, to find waste.
- **Interviewer question to expect:** "How would you prove to a stakeholder that a trigger's frequency should be reduced?" → Pull Monitor → Trigger runs over the last N days, join against activity-level rows-read/rows-written metrics, and show the percentage of runs that processed zero new records — that's the "metric, not a guess" answer this module is built around.

---

## Module I10 Progress Tracker — after Part 1

| Subtopic | Status |
|---|---|
| Module setup (resources, dataset, git) | ✅ Done |
| 1. DIU tuning for Copy activity | ✅ Done |
| 2. Parallel copy & partition options | ✅ Done |
| 3. Data Flow compute optimization (core count, compute type, TTL, cluster reuse) | ✅ Done |
| 4. Pipeline & activity concurrency limits | ✅ Done |
| 5. Minimizing unnecessary trigger runs | ✅ Done |
| 6. Batch vs incremental cost trade-offs | ⬜ Remaining |
| 7. Monitoring cost via Cost Management + tags | ⬜ Remaining |
| 8. Reducing data movement volume (filter early, columnar formats) | ⬜ Remaining |
| 9. Choosing Copy activity vs Data Flow vs Databricks for a workload | ⬜ Remaining |
| 10. Benchmarking pipeline runs for regression | ⬜ Remaining |
| End-of-module: cleanup steps, git export/PR, mastery check | ⬜ Remaining |

### Continuation instruction to paste back to me:

> Continue Module I10 (Performance Tuning & Cost Optimization), Part 2 of 2. Cover remaining subtopics 6–10 (Batch vs incremental cost trade-offs; Monitoring cost via Cost Management + tags; Reducing data movement volume — filter early, columnar formats; Choosing Copy activity vs Data Flow vs Databricks for a workload; Benchmarking pipeline runs for regression), then give end-of-module cleanup steps, git export/PR steps, and the full Mastery Check (recap, 10–15 scenario questions, practice-target artifact, readiness checklist).
