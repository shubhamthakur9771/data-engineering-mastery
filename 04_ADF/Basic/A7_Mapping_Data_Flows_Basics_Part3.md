# Module A7 — Mapping Data Flows Basics (Part 3 of 3)

Continuing from Part 2. Same data flow (`DF_A7_OrdersJoinAggregate`), building toward the two mini-pipelines for this module's Practice Target.

---

## 12. Exists transformation

### WHAT
**Exists** checks whether each row in the primary stream has a matching row in a second stream, based on a condition — and keeps or removes rows depending on whether a match **exists** or **doesn't exist**. Unlike Join/Lookup, it never adds columns from the second stream; it only filters the primary stream based on match presence/absence.

### WHY
A very common production need is "give me only the customers who *have* placed an order" or, conversely, "give me only the customers who have **never** placed an order" (e.g., for a re-engagement marketing list). You could technically do this with a Left/Right Join followed by a Filter on null columns, but Exists expresses this intent directly and more efficiently — Spark can often execute it as a semi/anti-join, which is cheaper than a full join because it never needs to actually carry the second stream's columns.

### WHERE ELSE it applies
Equivalent to SQL `WHERE EXISTS (...)` / `WHERE NOT EXISTS (...)`, or Spark's `left_semi` / `left_anti` join types. Common uses: finding "customers with no orders this quarter" (churn candidates), "products never sold" (dead stock), "records present in yesterday's file but missing from today's" (change detection).

### HOW — step by step in ADF Studio
1. Select `SourceCustomers` → click **+** → **Exists**.
2. **Exist stream** (the stream being checked against): select `UnionedOrders` (from Part 2).
3. **Exist type**: two radio options — **"Exists"** (keep rows from the primary stream that DO have a match) vs **"Doesn't Exist"** (keep rows that do NOT have a match).
4. **Exists conditions**: `CustomerID` == `CustomerID`.
5. First, set **Exist type = Exists**, output stream name `CustomersWithOrders` → Data Preview: you should see `C001, C002, C003, C004` (all four, since `C004`'s late order `1009` was added via Union in Part 2) — meaning every customer in our sample now has at least one order, so this particular exercise's dataset won't show an exclusion; that's fine — it still proves you can wire up the transformation correctly.
6. To actually *see* an exclusion in action for learning purposes, temporarily switch **Exist type = Doesn't Exist**, output stream name `CustomersWithoutOrders` → Data Preview: this should return **zero rows** with our current data (again, because every customer now has an order after the Union) — confirming the logic is working correctly (an empty, *correct* result is still a successful verification). To see a genuinely non-empty "Doesn't Exist" result as a practice exercise, temporarily point the Exist stream at `SourceOrders` alone (before the Union added `C004`'s order) — now `C004` (Deep Shah) should appear as the one customer without an order.
7. Revert the Exist stream back to `UnionedOrders` with **Exist type = Exists** before moving on, since that's the branch you'll keep for the final mini-pipeline (proving referential integrity — every customer we're about to report on actually has order activity).

### EDGE CASES & gotchas
- **Exists never adds columns** — a beginner mistake is expecting to get enriched output like a Join; if you need the matched row's *data*, you need Join or Lookup, not Exists. Exists is purely a row filter based on match presence.
- **Exists vs Join+Filter-on-null**: functionally similar for "Doesn't Exist" ≈ "Left Join then filter WHERE right.key IS NULL," but Exists is generally more efficient (Spark can optimize it as an anti-join without materializing the second side's columns) and more readable — an interviewer may ask you to justify Exists over a Join+Filter combo, and efficiency + clarity of intent is the answer.
- **Multiple matches don't cause fan-out**: unlike Join, Exists never duplicates rows even if the "exist stream" has multiple matching rows per key — it's a boolean check, not a row-combining operation, which is actually a nice safety property compared to Join/Lookup.
- **Order of primary vs exist stream matters for meaning**, not just syntax: "does A exist in B" and "does B exist in A" produce different result sets when A and B aren't the same size/shape — always double check which stream you selected as primary (the one you clicked "+" from) vs which one you picked as "Exist stream" in the dropdown.

---

## 13. Data flow Integration Runtime (core count, compute type, TTL)

### WHAT
The **Data Flow Integration Runtime (IR)** is the specific compute configuration — a managed, ADF-provisioned Apache Spark cluster — that actually executes a Mapping Data Flow, whether in debug mode or during a real pipeline run. Key configurable properties: **Compute type** (General Purpose / Memory Optimized / Compute Optimized), **Core count** (total vCores split between driver and worker nodes, e.g., 8+8, 16+16, up to much larger), and **Time To Live (TTL)** (how long a cluster stays warm/idle before shutting down, to avoid a cold start on the *next* run within a short window).

### WHY
Mapping Data Flows don't run on the generic "Azure IR" used for copy activities and pipeline orchestration — they need actual Spark compute, which is provisioned via a special flavor of Azure IR configured specifically for data flows. Exposing Compute type / Core count / TTL as tunable settings exists because different workloads have very different resource needs: a tiny nightly file transform needs almost no cores, while a multi-TB nightly aggregation over dozens of joins needs a large cluster; and TTL exists purely as a cost/performance trade-off — keeping a cluster warm avoids the ~5-7 minute cold-start tax for pipelines that run frequently, at the cost of paying for idle time.

### WHERE ELSE it applies
Directly analogous to Databricks cluster configuration (node type, autoscaling min/max workers, auto-termination minutes) — in fact, ADF's data flow IR is Databricks-backed under the hood. Any managed-Spark product (Synapse Spark pools, EMR on AWS, Dataproc on GCP) exposes the same three knobs in some form: what *kind* of node, how *many*, and how long to keep it *warm*.

### HOW — step by step in ADF Studio
1. **Manage** (toolbox icon, left nav) → **Integration runtimes** → **+ New**.
2. Choose **Azure** (not Self-Hosted) → **Continue**.
3. Choose **Data flow runtime** as the type (this is a distinct IR flavor from the general "Data movement/dispatch" Azure IR most pipelines use by default) → **Continue**.
4. Configure:
   - **Name**: e.g. `IR_A7_DataFlowLearning` (following your `IR_` style naming, if your conventions doc defines one; otherwise the ADF default "AutoResolveIntegrationRuntime" is used automatically if you don't create a custom one — and for this learning module, **using the default Auto Resolve IR is perfectly fine and recommended**, so this custom-IR walkthrough is here so you understand the option exists, not because you must create one today).
   - **Region**: Auto Resolve (let Azure pick, typically same region as the factory) vs a pinned specific region (needed only when data residency/compliance requires processing to stay in a specific geography).
   - **Compute type**: **General Purpose** (balanced, default, cheapest per-core) vs **Memory Optimized** (for very wide joins/aggregations with lots of columns or large broadcast joins, more RAM per core, costs more) vs **Compute Optimized** (CPU-heavy workloads, less common for typical ETL).
   - **Core count**: dropdown of standard sizes, e.g. **4+4, 8+8, 16+16, 32+32,** up to large values for enterprise workloads. Format is `driver cores + worker cores`. For learning-scale data, **8+8 (the smallest standard option)** is the right (and cheapest) choice.
   - **Time to live (TTL)**: minutes to keep the cluster warm after the last activity before shutting down (0 = shut down immediately after each run, no warm reuse). For a nightly single-run pipeline, TTL=0 is usually right (no benefit to staying warm since the next run is 24 hours away). For frequent intraday runs (e.g., every 15 minutes), a TTL of 10-60 minutes avoids repeated cold starts and is a real cost/latency trade-off decision.
5. Click **Create**. Once provisioned, this custom IR becomes selectable in any Data Flow activity's settings (pipeline-level, covered next) or in the debug settings panel (subtopic 1) instead of the default Auto Resolve IR.
6. For this module, **leave your actual work on Auto Resolve IR** — just know you've now seen where a custom one would be created.

### EDGE CASES & gotchas
- **This is the single biggest lever for both cost and performance** in the entire Data Flow feature — an interviewer will very likely ask "how would you tune a slow-running or expensive data flow?" and the expected first answers touch Core count (scale up for genuinely large data, don't over-provision for small data), Compute type (Memory Optimized for wide/skewed joins), and TTL (avoid unnecessary idle billing).
- **TTL keeps the cluster billing even when idle** — this is the exact same cost trap as debug mode (subtopic 1) but for scheduled production runs: a nonzero TTL means you pay for warm idle time between runs, which only pays off if runs are frequent enough to benefit from the avoided cold start.
- **Auto Resolve vs custom/pinned IR** is also a data-residency and multi-region architecture question — pinned regions matter when compliance requires data to never leave a specific Azure region during processing, even transiently.
- **Debug session compute setting is independent of the pipeline's production IR setting** — beginners sometimes assume "if it worked in debug with 8+8 cores it'll definitely work the same in production," but you can (and for large-scale production data, should) configure a different, larger IR specifically for the scheduled pipeline's Data Flow activity than whatever small IR you used while interactively debugging.
- **Cost scaling isn't linear-and-obvious** — doubling core count doesn't always halve run time (depends on how parallelizable the specific transformations are — Sort/Aggregate/Join shuffle-heavy stages benefit more from more cores than simple row-level Filter/Derived Column stages do), a nuance worth knowing for performance-tuning discussions in Intermediate modules.

---

## 14. Data preview & debug cluster (deep dive)

### WHAT
Building on subtopic 1's introduction: **Data Preview** is the live, per-transformation sample-data view (bottom panel of the canvas), and the **debug cluster** is the actual compute backing it. This subtopic goes one level deeper into the *specific controls and diagnostic features* available once debug is running: refresh behavior, row limits, the **Inspect** tab's schema/lineage diffing, and the **statistics** panel.

### WHY
Superficially clicking "Data Preview → Refresh" is enough to get started (subtopic 1), but production debugging requires knowing the deeper controls: how to limit preview to a manageable sample on huge datasets, how to inspect column-level statistics (nulls, distinct counts) to catch data quality issues *before* they hit production, and how to trace exactly which upstream transformation introduced an unexpected value by walking the graph box-by-box.

### WHERE ELSE it applies
The same "inspect intermediate state box by box" debugging philosophy applies to debugging any DAG-based system: Airflow task-by-task logs, dbt's `dbt show`/intermediate model previews, Databricks notebook cell-by-cell `display()`. The specific idea of column-level profiling (null counts, min/max, distinct counts) mirrors data-quality/data-profiling tools like Great Expectations or Azure Purview's data profiling feature.

### HOW — step by step in ADF Studio
1. With debug ON, click any transformation box in the graph, then the **Data Preview** tab at the bottom.
2. **Refresh** button: re-runs preview *only for the selected box and its upstream dependencies*, using the currently live debug cluster (no new cold start).
3. **Row limits**: Data Preview by default samples a limited number of rows (not your full dataset, even if your real file is huge) — this is controlled partly by the "Enable sampling" setting on the Source (subtopic 2) and partly by an internal preview cap; for genuinely large production data, always remember Data Preview is a *sample view*, not a full-dataset guarantee.
4. **Inspect tab**: shows the schema (column names, types, and — critically — a diff view highlighting which columns were **added**, **dropped**, **renamed**, or had a **type changed** by the *currently selected* transformation compared to its input. This is the fastest way to answer "what exactly did this one box change?" without manually comparing two Data Preview screenshots.
5. **Statistics**: click the small histogram/stats icon on an individual column header within Data Preview — shows a mini profile (value distribution / null count) for that column's current sample, useful for a quick "does this look like clean data" gut-check.
6. **Parameterized/what-if debugging**: if your data flow uses parameters (covered more in Intermediate), the debug panel lets you supply specific test parameter values for the debug session, separate from what a real pipeline run would pass in.

### EDGE CASES & gotchas
- **Preview sampling can hide problems that only appear at full scale**: e.g., a join that looks fine on a 100-row sample might reveal massive fan-out only when run against the full multi-million-row production file — Data Preview builds confidence in *logic correctness*, not *production-scale behavior*; those are different concerns (the latter needs an actual full pipeline run, ideally against a realistic-size test dataset, before go-live).
- **Refreshing a downstream box re-triggers computation of everything upstream of it** on the debug cluster — on a complex graph with many wide (shuffle) transformations, previewing the *last* box in a long chain can be noticeably slower than previewing an early one, even though it's all still "just a preview."
- **Debug cluster state can go stale** if you change a Source's underlying file after starting debug (e.g., you edit `orders.csv` in storage mid-session) — always hit Refresh (not just reopen the tab) to force reread, and if behavior looks truly inconsistent, the safest fix is toggling debug off and back on to get a clean cluster state.
- **The Inspect tab's diff view is an underused feature** beginners often skip, but it's exactly what an interviewer means by "how do you audit exactly what a transformation is doing to your schema" — a strong answer name-drops the Inspect tab specifically, not just "I looked at Data Preview."

---

## 15. Data flow activity inside a pipeline

### WHAT
A **Data Flow activity** is the pipeline-level wrapper that actually *executes* a Mapping Data Flow as part of an orchestrated ADF pipeline — the data flow itself (the canvas you've been building) is just a design-time object until a pipeline's Data Flow activity runs it, at a scheduled or triggered time, against a chosen Integration Runtime.

### WHY
Everything built in subtopics 1–14 lives inside the Data Flow *design* object — it has no schedule, no dependencies on other activities, and no error-handling/retry policy of its own. Wrapping it in a pipeline's Data Flow activity is what turns your transformation logic into something operationally runnable: it can be triggered on a schedule, chained after an upstream Copy activity, retried on failure, and monitored in the standard ADF pipeline monitoring UI alongside all your other activity types.

### WHERE ELSE it applies
This "design object vs. runtime invocation" split is universal: a Databricks notebook is design-time until a Databricks Job/task invokes it on a schedule; a dbt model is design-time until `dbt run` (often orchestrated by Airflow or dbt Cloud) executes it; a Fabric Dataflow Gen2 is similarly wrapped by a Fabric pipeline for scheduling.

### HOW — step by step in ADF Studio
1. **Author** → **Pipelines** → **+** → **Pipeline**. Rename following convention: `PL_A7_OrdersJoinAggregatePipeline`.
2. In the **Activities** pane, expand **Move & Transform** → drag **Data flow** onto the canvas.
3. Rename the activity (General tab): `DF_A7_OrdersJoinAggregate_Activity` (or per your own activity-naming sub-convention if it differs from the data-flow-object naming).
4. **Settings** tab:
   - **Data flow**: select your existing `DF_A7_OrdersJoinAggregate` from the dropdown.
   - **Run on (Azure IR)**: choose **AutoResolveIntegrationRuntime** (default) or your custom `IR_A7_DataFlowLearning` from subtopic 13 if you created one.
   - **Compute type / Core count**: if using AutoResolve, you can still override compute type/core count *per activity* right here without needing a separate named custom IR — useful when different pipelines need different-sized compute but you don't want to manage many named IR objects.
   - **Staging**: some sink types (notably Synapse dedicated SQL pool) require a "staging" storage account/container for the Spark-to-SQL bulk load path — not needed for our CSV-to-CSV exercise, but know it exists for later modules.
   - **Logging level**: "Verbose", "Basic", or "None" — controls how much execution telemetry is written to activity run details; Verbose is useful while learning/debugging, Basic (or None) is more typical in stable production for cost/log-volume reasons.
5. **Parameters** tab: if your data flow was built with parameters (Intermediate track topic), you'd map pipeline-level values to data flow parameters here — not used in this Basic-track exercise.
6. Connect this activity's success output (green checkmark handle) onward if you build additional activities (e.g., an Email/Teams notification activity on failure — later modules).
7. Click **Debug** (pipeline-level debug button, top of canvas) to run the whole pipeline end-to-end using the still-live data flow debug cluster (fast, since it's already warm) — watch the **Output** tab at the bottom for run status, duration, and a link to detailed data-flow execution statistics (rows read/written per transformation, per-partition timing).
8. Once satisfied, click **Publish all** (top toolbar) to save your pipeline and data flow definitions into the factory's live/collaboration branch (or into your feature branch if in Git mode without merging yet — publishing and git-merging are separate steps, covered next).

### EDGE CASES & gotchas
- **Debug button (pipeline-level) vs Data Flow debug (canvas-level) are related but distinct**: running pipeline Debug when data-flow debug is already ON reuses the warm cluster (fast); running it with data-flow debug OFF spins up a **fresh** cluster just for that pipeline run (slow, ~5-7 min), which then shuts down after — beginners are often confused why pipeline debug is sometimes fast and sometimes slow, and it's exactly this warm-vs-cold distinction.
- **Triggers are separate objects**: this module doesn't cover trigger types in depth (that's elsewhere in your roadmap), but know that a Data Flow activity inside a pipeline is triggered the same way any other pipeline is — schedule trigger, tumbling window, event-based, or manual/on-demand — the Data Flow activity itself has no special trigger mechanics of its own.
- **Monitoring**: after a real (non-debug) run, **Monitor** (left nav) → **Pipeline runs** → click into the run → click the Data Flow activity → shows a detailed Gantt-style breakdown of time spent in each transformation stage, which is the primary tool for diagnosing *which specific transformation* is the bottleneck in a slow data flow — a very practical, very interview-relevant tool to know by name.
- **Publish vs Git commit are two different "save" actions** — Publish writes to ADF's live/`adf_publish` branch (what actually executes on a schedule); a Git commit (next section) saves your work into your feature branch's version history. In Git-mode factories, you generally commit to your feature branch as you go, and only Publish once merged to the collaboration branch (`main`) — publishing straight from a feature branch is possible but not the convention your master prompt follows.

---

## Git / GitHub workflow — end of module

Export and commit everything for A7:

1. **Export ARM template** (captures pipeline, data flow, dataset, and linked service JSON definitions as a redeployable template): ADF Studio → **Manage** → **ARM template** → **Export ARM Template** → download the zip. Alternatively, if your factory is in Git mode, every **Publish**/commit already keeps the underlying JSON files for each object versioned automatically in your repo's `factory/` folder structure — this is actually the preferred, lower-friction path for ongoing modules; use the manual ARM export mainly as an extra point-in-time backup or when documenting for someone without direct Git-mode access.
2. In your local clone, create the module folder:
   ```bash
   mkdir -p modules/A7-mapping-data-flows-basics/arm
   mkdir -p modules/A7-mapping-data-flows-basics/screenshots
   ```
3. Copy in:
   - The exported ARM template zip contents → `modules/A7-mapping-data-flows-basics/arm/`
   - Screenshots of: the completed transformation graph, at least one Data Preview showing a join-type comparison, and the pipeline Monitor Gantt view → `modules/A7-mapping-data-flows-basics/screenshots/`
   - A `README.md` in `modules/A7-mapping-data-flows-basics/` summarizing: module purpose, subtopics covered, the two mini-pipelines built, and any notes/gotchas you personally hit.
4. Commit and push:
   ```bash
   git add modules/A7-mapping-data-flows-basics/
   git commit -m "A7: Mapping Data Flows Basics — transformation graph, join-type comparisons, 2 mini-pipelines"
   git push origin feature/A7-mapping-data-flows-basics
   ```
5. Open a Pull Request from `feature/A7-mapping-data-flows-basics` into `main` on GitHub (or Azure DevOps). Review your own diff once for sanity, then merge (squash or regular merge, per your usual preference) into `main`.
6. Back in ADF Studio, switch the Git branch dropdown (top-left, next to the factory name) to `main`, confirm your published objects are visible, and only then click **Publish all** if you haven't already, so the live factory reflects the merged state.

---

## Cost control — cleanup / pause steps (end of module)

Run through these **before** closing your session, in this order:

1. **Turn off Data Flow debug**: canvas top toggle → OFF. Confirm the status bar shows the cluster has stopped (or is stopping) — this is the single most important step, since a forgotten warm debug cluster is the #1 way this module could rack up unnecessary cost.
2. **Delete the custom Integration Runtime** if you created `IR_A7_DataFlowLearning` in subtopic 13 purely for learning and don't plan to reuse it immediately: **Manage → Integration runtimes → select it → Delete**. (Auto Resolve IR is always free to "leave alone" — it has no idle cost since it's not a standing resource, only a configuration reference.)
3. **Storage**: the sample CSVs and single-file outputs are trivially small (well under a rounding error of cost) — no action strictly needed, but if you want a clean slate, you can delete the `raw/A7/output/` contents (not the source CSVs — you'll likely reuse `orders.csv`/`customers.csv` conceptually in later modules' exercises).
4. **Data Factory itself**: no pause/stop action exists for the factory as a whole (it has no idle compute cost by design) — nothing to do here.
5. **Double check** in the Azure Portal: **Cost Management + Billing → Cost analysis**, filter to `rg-adf-learning`, to confirm no unexpected running resource (e.g., a debug cluster that failed to shut down) is still accruing cost. This is a good habit to build now, at learning scale, before Intermediate modules introduce genuinely billable standing resources (Databricks, SQL DB).

---

## Mastery Check — Module A7

### Recap of every subtopic covered
1. Data flow canvas & debug mode
2. Source transformation & source options
3. Sink transformation & sink options
4. Derived Column transformation
5. Select transformation
6. Filter transformation
7. Sort transformation
8. Aggregate transformation
9. Join transformation (inner/left/right/outer/cross)
10. Union transformation
11. Lookup transformation (data flow)
12. Exists transformation
13. Data flow Integration Runtime (core count, compute type, TTL)
14. Data preview & debug cluster (deep dive)
15. Data flow activity inside a pipeline

If any of the above doesn't ring a bell when you read just the title, go back to that section before moving to A8.

### 10–15 unseen scenario-based practice questions (no answers shown — self-test)

1. You add a Filter transformation right after your Source, but Data Preview shows zero rows even though you're certain some rows should match. The filter condition is `Region == 'north'` and your source data has `Region` values like `North`. What's happening, and how do you fix the expression?
2. Your Join transformation between an orders stream (2 million rows) and a store-location stream (30 rows) is unexpectedly slow. What single Optimize-tab setting would you check first, and why?
3. After adding a Union between two branches, three columns show up as entirely `NULL` for all rows coming from one of the two branches. What's the most likely root cause?
4. You need to compute "total revenue per region per month." Which two transformations do you need, in what order, and what do you put in each one's key settings?
5. A colleague says "just use a Full Outer Join, it's the safest option." Explain why this advice is risky in a specific scenario involving a reporting pipeline.
6. Your data flow debug cluster has been running for 3 hours while you were in meetings. What cost consequence has this had, and what setting could have prevented it?
7. You need a list of all products in your catalog that have **never** been ordered. Which transformation is purpose-built for this, and what's the exact configuration?
8. Explain the difference between the Lookup transformation's "Match on first value" checked vs unchecked, using a scenario where a product ID appears twice in a promotions lookup table.
9. A Sort transformation is placed immediately after the Source, before any Filter. A teammate suggests moving it to just before the Sink instead. Is this a good suggestion, and why?
10. You inherit a data flow where the Sink has "Clear the folder before writing" turned ON, pointed at a shared parent folder also used by two other data flows. What's the risk, and how would you restructure it safely?
11. What's the practical difference between the pipeline-level Lookup activity and the data-flow-level Lookup transformation? Give one scenario where you'd need each.
12. Your Aggregate transformation's output is missing a column (`OrderDate`) that was present in the input, and you didn't intend to drop it. What happened, and what are your two options to fix it?
13. You're asked to justify, in an interview, why you'd choose General Purpose vs Memory Optimized compute type for a specific data flow doing five sequential wide joins on tables with 200+ columns each. What's your answer?
14. A pipeline's Data Flow activity takes 6 minutes to start every single run, even though the transformation logic itself only needs 45 seconds of actual processing. What's the most likely explanation, and what IR-level setting would you investigate?
15. Describe, step by step, how you would audit exactly which transformation in a 12-box data flow graph introduced an unexpected `NULL` in a critical column, using tools covered in this module (name the specific tab/feature).

### Practice Target — mini-pipelines to build

Per your roadmap's Practice Target (25–30 Data Flow transformation exercises + 2 mini transformation pipelines), build:

**Mini-pipeline 1 — "Orders Enrichment & Aggregation" (the one built across this module):**
`PL_A7_OrdersJoinAggregatePipeline` running `DF_A7_OrdersJoinAggregate`, with the graph: `SourceOrders → DerivedOrders → SelectOrders → FilterCompletedOrders → SortedOrders → AggregateByCustomer → [Join with SourceCustomers, Left Outer] → JoinedOrdersCustomers → Sink (single file, orders_processed.csv)`. Additionally union in the late-arriving `orders_late.csv` branch and add the Exists check for referential integrity, as built in subtopics 10 and 12.

**Mini-pipeline 2 — "Data Quality Split" (new, for you to build independently as practice):**
Build a second pipeline, `PL_A7_DataQualitySplitPipeline` / `DF_A7_DataQualitySplit`, that: reads `orders.csv` fresh, branches into two paths using **New Branch** (right-click the source → Add branch — a feature implicitly available via the canvas `+` even though not separately called out as its own numbered subtopic, since it's just a graph-structuring action, not a transformation type): one branch keeps rows where `Status == 'Completed' && Amount > 0` (the "good" rows) sinking to `raw/A7/output/good_orders.csv`; the other branch keeps the **inverse** condition (rows that are Cancelled, Refunded, or have zero/null Amount) sinking to `raw/A7/output/rejected_orders.csv`. This directly practices the "Filter drops rows silently — how do you keep an audit trail" gotcha called out in subtopic 6.

Combined, building and re-testing both pipelines — including deliberately toggling through all five Join types on mini-pipeline 1 as described in subtopic 9 — comfortably exceeds the 25–30 individual transformation-configuration exercises target once you count each transformation box's settings as one exercise plus each join-type comparison as a separate exercise.

### "You are ready for the next module (A8) if..." checklist

- [ ] You can explain, without looking anything up, the difference between Filter, Exists, and Join/Lookup, and when to use each.
- [ ] You can predict, before running Data Preview, what an Inner vs Left vs Right vs Full Outer vs Cross join will return for a given pair of small streams.
- [ ] You've built at least one data flow with a Filter → Join → Aggregate → Sink chain and verified its output row-by-row.
- [ ] You know why Data Flow debug mode costs money even when idle, and you've formed the habit of turning it off.
- [ ] You can name the three Data Flow IR settings (compute type, core count, TTL) and explain what each trades off.
- [ ] You've successfully run a pipeline containing a Data Flow activity via pipeline-level Debug, and located the per-transformation timing breakdown in Monitor.
- [ ] You've completed the git branch → commit → PR → merge → publish cycle for this module without skipping a step.
- [ ] You've run the end-of-module cleanup checklist and confirmed no debug cluster or custom IR is left running.

If any box is unchecked, revisit that subtopic's section before starting A8.
