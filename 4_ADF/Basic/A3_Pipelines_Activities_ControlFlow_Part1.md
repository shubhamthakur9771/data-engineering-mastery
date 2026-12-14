# Module A3 — Pipelines, Activities & Control Flow Basics
## Part 1 of 3

> **Purpose of this module:** Master the control-flow activities that make pipelines more than a single copy step.
> **What you must be able to do by the end:** Build multi-branch pipelines with loops, conditions, and child-pipeline calls; read and hand-edit pipeline JSON when needed.

---

## 0. Module Setup

### 0.1 New Azure resources required for A3
**None.** This module builds entirely on the resources you already provisioned in A1/A2:

| Resource | Name | Status needed |
|---|---|---|
| Resource Group | `rg-adf-learning` | Existing |
| Data Factory | `adf-learning-dev` | Existing (must be running — ADF has no "stopped" state, it's serverless/pay-per-use) |
| Storage Account | `stadflearningdev` | Existing, at least one container (e.g. `raw`) |

If you deleted `adf-learning-dev` after a previous module to save cost (ADF itself is essentially free when idle, but if you deleted it anyway), recreate it:

```bash
az group create --name rg-adf-learning --location eastus
az datafactory create --resource-group rg-adf-learning --factory-name adf-learning-dev --location eastus
```

If you deleted the storage account, recreate it on the cheapest applicable tier:

```bash
az storage account create \
  --name stadflearningdev \
  --resource-group rg-adf-learning \
  --location eastus \
  --sku Standard_LRS \
  --kind StorageV2 \
  --access-tier Cool
```

**Cost note:** ADF control-flow activities (If, Switch, ForEach, Set Variable, Wait, etc.) that don't move or transform data are billed as "pipeline activity runs" — currently priced per 1,000 runs, and it is a trivially small cost (well under $1) for the volume of exercises in this module. There is no compute cluster involved in A3 (no Databricks, no Data Flow debug cluster), so this is one of the cheapest modules in the whole roadmap. The only thing to watch is leaving **Data Flow debug mode** on if you ever toggle it by mistake while exploring the canvas — keep it off for this module, you don't need it until Intermediate.

### 0.2 Git workflow — start of module

If this is a fresh clone or you never set up the repo:

```bash
git clone <your-repo-url> adf-learning
cd adf-learning
```

Create and switch to this module's feature branch from `main`:

```bash
git checkout main
git pull origin main
git checkout -b feature/A3-pipelines-control-flow
```

If earlier modules (A1, A2) were deleted from Azure and you need to restore what's needed as a starting point for A3 (e.g., your existing linked services / datasets JSON from A2), restore from Git-mode publish artifacts:

```bash
# Assuming ARM templates or pipeline JSON live under /modules/A2-.../
# Re-import via ADF Studio: Manage > ARM Template > Import (or re-publish from git-linked factory)
```

If your factory is Git-integrated (recommended from A1 onward), you don't need to "restore" anything manually — just make sure `adf-learning-dev` is connected to the correct Git repo/branch in **Manage → Git configuration**, and the collaboration branch (`main`) content will already contain your LS_/DS_ objects from A1–A2.

### 0.3 Dataset for this module

**Decision: Option (a) — small inline sample dataset.** A3 is about control flow, not data volume or schema complexity, so a large public dataset would only add noise. We'll use small hand-rolled CSV/JSON files that are perfect for driving ForEach loops, Lookup chains, If/Switch branching, and Filter logic.

Save these two files locally, then upload them to ADLS.

**File 1 — `regions.csv`** (drives ForEach + Switch exercises):

```csv
region_id,region_name,country,load_type
1,East US,USA,full
2,West Europe,Ireland,incremental
3,Southeast Asia,Singapore,full
4,Australia East,Australia,incremental
5,Brazil South,Brazil,skip
```

**File 2 — `orders_control.json`** (drives Filter + Lookup + If exercises):

```json
[
  { "order_id": 1001, "amount": 250.50, "status": "completed", "region_id": 1 },
  { "order_id": 1002, "amount": 12.00, "status": "pending", "region_id": 2 },
  { "order_id": 1003, "amount": 899.99, "status": "completed", "region_id": 1 },
  { "order_id": 1004, "amount": 45.75, "status": "cancelled", "region_id": 3 },
  { "order_id": 1005, "amount": 1200.00, "status": "completed", "region_id": 4 }
]
```

**Upload steps (ADLS Gen2, via Storage Browser in the Azure Portal):**

1. Portal → `stadflearningdev` → left nav **Data storage → Containers** → open `raw` (create it first if it doesn't exist: **+ Container**, name `raw`, Public access level = **Private**).
2. Inside `raw`, create the module-namespaced folder: click **+ Add Directory** → name it `A3`.
3. Open `raw/A3/` → **Upload** → select `regions.csv` and `orders_control.json` from your local machine → **Upload**.
4. Final paths you'll reference in ADF datasets:
   - `raw/A3/regions.csv`
   - `raw/A3/orders_control.json`

---

## 1. Pipeline Canvas & Authoring

### 1.1 WHAT
The **pipeline canvas** is the visual design surface inside ADF Studio's **Author** tab where you build a pipeline: a logical grouping of activities that together perform a task (e.g., "ingest regional orders, branch by load type, load into staging"). "Authoring" is the whole workflow of creating, naming, configuring, parameterizing, and saving that pipeline definition before it's ever run.

A pipeline itself does almost nothing on its own — it's a container. The real work happens inside the **activities** you drop onto the canvas and wire together with **dependency arrows**.

### 1.2 WHY
Production data platforms rarely need "run one copy activity." They need orchestration: conditional branching by environment or region, retry logic, parameterized reuse across dozens of source tables, and coordination between multiple child pipelines. The canvas is the mechanism that turns ADF from "a copy tool" into "an orchestration engine." Understanding the canvas well — panes, shortcuts, debug mode, parameters — is what lets you build and troubleshoot pipelines quickly instead of hunting through menus every time.

### 1.3 WHERE ELSE
- **Azure Synapse Analytics pipelines** use the literal same authoring canvas (Synapse Studio's Integrate hub is built on the ADF pipeline engine) — so everything you learn here transfers directly.
- **Microsoft Fabric Data Factory** (Fabric's "Data Pipelines" item) uses a near-identical canvas and activity model — this is the direction Microsoft is pushing new dev, so this skill has a long shelf life.
- Conceptually, the same visual-DAG-canvas pattern appears in Airflow (via UI DAG graph view, though authored in Python), Prefect, Dagster, and AWS Step Functions — the mental model (nodes = units of work, edges = dependency conditions) is an industry-wide orchestration pattern, not an ADF-only quirk.

### 1.4 HOW — step by step in ADF Studio

1. Open **ADF Studio**: Portal → `adf-learning-dev` → **Launch Studio** (or go directly to `https://adf.azure.com` and select your factory/subscription).
2. In the left rail, click the **Author** icon (pencil icon, 2nd from top).
3. In the **Factory Resources** pane, hover **Pipelines** → click the **+** → **Pipeline**. A new untitled pipeline (`pipeline1`) opens on the canvas.
4. **Rename immediately** using your convention: right pane → **General** tab (or click the pipeline name at top) → rename to `PL_A3_ControlFlowDemo` (prefix `PL_`, module-namespaced).
5. Note the canvas layout:
   - **Left: Activities pane** — searchable, grouped into accordions: *Move & Transform*, *Azure Data Explorer*, *Azure Function*, *Batch Service*, *Databricks*, *Data Lake Analytics*, *General* (this is where If Condition, ForEach, Switch, Wait, Until, Set/Append Variable, Web, Lookup, Get Metadata, Filter, Execute Pipeline, Validation, Stored Procedure all live), *HDInsight*, *Iteration & Conditionals* (in some UI versions Iteration/Conditional activities are split out from *General* — search is the reliable way to find any activity regardless of which accordion it's filed under), *Machine Learning*, *Power Query*, *Salesforce*, *SAP*.
   - **Center: Canvas** — drag-and-drop surface. Pan with click-drag on empty space, zoom with the +/- controls or Ctrl+scroll, use the minimap (bottom-right) for large pipelines.
   - **Bottom pane** (appears when an activity is selected): tabs like **General**, **Settings**, **Source/Sink** (for copy), **Activities** (for container activities like If/ForEach/Switch — this is where you edit what's *inside* the branch), **User properties**.
   - **Right pane**: pipeline-level **Properties** (name, description, annotations, folder) and, via the "..." or the gear icons at top, **Parameters** and **Variables** tabs for the whole pipeline.
6. **Top toolbar** of the canvas: **Validate** (checkmark icon — checks for JSON/schema errors before you can publish), **Debug** (▷ icon — runs the pipeline immediately without publishing, using a temporary debug session), **Add trigger** (schedule/tumbling window/event/manual), **Publish all** (commits pending changes into the Data Factory's live/Git `adf_publish` branch).
7. Drag any activity from the left pane onto the canvas — it snaps into place and shows a small icon reflecting its type, a name label, and colored status dots after a run (grey = not run, blue = in progress, green = succeeded, red = failed, yellow-ish = skipped).
8. Save your work: if Git-integrated, use **Save** (floppy icon) to commit to your feature branch in source control (no live publish yet); **Publish all** is a separate, deliberate step that pushes to the live factory. If NOT Git-integrated (Live mode), **Save** and **Publish** are effectively combined and every save is live — this is why Git mode is strongly preferred for real projects (see A1/A2 conventions).

### 1.5 EDGE CASES & gotchas
- **Live mode vs Git mode confusion**: if your factory isn't Git-linked, there is no "draft" — every change you make to a published pipeline is technically live/could trigger immediately if a trigger is active. Always confirm you're in Git mode (top bar shows your branch name) before doing exploratory editing.
- **Unsaved canvas state**: switching away from a pipeline tab without saving loses your in-progress edits if you close the browser tab; ADF Studio does **not** auto-save to Git — you must explicitly click Save.
- **Validate ≠ Publish-safe**: `Validate` only checks structural/schema correctness (e.g., required fields filled in), not runtime correctness (e.g., a Lookup that references a table that doesn't exist will validate fine and fail at Debug/trigger time).
- **Canvas performance**: pipelines with 50+ activities on one canvas get visually unwieldy and slow to render — production practice is to break work into child pipelines invoked via Execute Pipeline (covered later in this module) rather than one giant flat canvas.
- **Interview angle**: "What's the difference between Debug and Trigger Now?" — Debug runs against your **draft** (unpublished) pipeline definition using a temporary debug cluster/session and (by default) does NOT write actual output to Sinks unless you check "Data flow debug" separately for Data Flows — for plain control-flow/copy pipelines, Debug **does** actually execute activities and write real data, it just doesn't create a permanent pipeline-run record in the same monitoring lane as triggered runs, and it uses your current unpublished edits. **Trigger Now** always runs the last **published** version.

---

## 2. Activity Types Overview (Movement / Transformation / Control)

### 2.1 WHAT
Every ADF activity falls into one of three functional categories:

- **Data Movement activities** — move data from a source to a sink. The flagship (and in practice, almost only) activity here is **Copy Data**. It reads from ~100+ supported source connectors and writes to ~100+ sink connectors, with schema mapping, format conversion, and fault tolerance options.
- **Data Transformation activities** — actually change/reshape data using a compute engine: **Data Flow** (visual, Spark-backed, no-code transforms), **Databricks Notebook/Jar/Python**, **HDInsight Hive/Pig/MapReduce/Spark/Streaming**, **Azure Function**, **Stored Procedure** (arguably control+transform — it executes SQL that can transform data server-side), **Machine Learning** activities, **Synapse Notebook**, **Power Query (Data Wrangling)**.
- **Control activities** — don't move or transform data themselves; they orchestrate *other* activities: **ForEach**, **If Condition**, **Switch**, **Until**, **Wait**, **Execute Pipeline**, **Lookup**, **Get Metadata**, **Set Variable**, **Append Variable**, **Filter**, **Web**, **Validation**, **Fail** (explicitly fails the pipeline with a custom message/error code — useful at the end of a validation chain).

### 2.2 WHY
This three-way mental model is the single most important organizing idea for designing any real pipeline. In production you constantly ask: "Am I moving bytes (Copy)? Am I reshaping/computing on data (Data Flow/Databricks)? Or am I deciding what to do next (Control)?" Mixing these up is the #1 reason beginners over- or under-engineer pipelines — e.g., trying to do row-level filtering logic inside a Copy activity's mapping instead of using a proper Data Flow, or trying to loop inside a Stored Procedure instead of using ForEach at the orchestration layer. Cost also differs sharply by category: control activities are nearly free; transformation activities (Databricks, Data Flow) spin up compute clusters and are the dominant cost driver in real ADF bills. Knowing the category tells you, instantly, "is this the expensive part of my pipeline or not."

### 2.3 WHERE ELSE
This category split mirrors how every mature orchestrator separates concerns: Airflow has "operators" for movement/transform (e.g., `BashOperator`, `SparkSubmitOperator`) vs "control flow" constructs (branching operators, sensors, `TriggerDagRunOperator` ≈ ADF's Execute Pipeline). AWS Step Functions has "Task" states (do work) vs "Choice/Wait/Parallel" states (control). Even outside data engineering, this maps to general programming: statements that do I/O vs statements that are pure control flow (`if`, `for`, `while`). Recognizing this pattern means every future orchestration tool you learn (dbt Cloud jobs, Dagster, Fivetran transformations + orchestration) will click faster because you already have the mental scaffold.

### 2.4 HOW — step by step in ADF Studio
1. In the pipeline canvas, open the **Activities** pane on the left.
2. Note the accordion groups — **Move & Transform** contains **Copy data** and **Data flow** (movement + the primary transformation activity). Other transformation-capable activities (Databricks, HDInsight, Azure Function, Machine Learning) have their own accordions.
3. **General** (and, depending on your Studio version, a separate **Iteration & Conditionals** group) contains essentially all the control activities: **Append Variable**, **Execute Pipeline**, **Execute SSIS Package**, **Filter**, **For Each**, **Get Metadata**, **If Condition**, **Lookup**, **Set Variable**, **Until**, **Validation**, **Wait**, **Web**, **Webhook**, **Fail**, **Stored Procedure** (filed under General even though it's transform-ish, because it doesn't need Copy's source/sink dataset model).
4. Drag one of each category onto the canvas to see the differences in their configuration tabs: a **Copy data** activity shows **Source**, **Sink**, **Mapping**, **Settings** tabs; an **If Condition** shows **Activities** (with a **True**/**False** case editor, opened via the pencil icon on each branch) instead of Source/Sink; a **Set Variable** shows just **Variables** with a simple name/value pair — no Source/Sink at all, because it touches no external system.
5. Use **naming convention discipline** right away, per your master conventions file: prefix container/control activities descriptively too, even though the roadmap's DF_/DS_/LS_/PL_/TR_ prefixes target Data Flows, Datasets, Linked Services, Pipelines, and Triggers — for individual **activities inside** a pipeline, use clear verb-based names like `Copy_Regions_To_Staging`, `If_LoadType_Is_Full`, `ForEach_Region` rather than leaving default names like `Copy data1`.

### 2.5 EDGE CASES & gotchas
- A **Copy activity** can do *light* transformation (column mapping, type conversion, adding a fixed value column) but is NOT a substitute for real transformation logic — pushing complex `CASE WHEN`-style logic into Copy's mapping UI is a production anti-pattern; use Data Flow or a Stored Procedure for that.
- **Stored Procedure activity** blurs the line — it's filed as a "General"/control-ish activity in the UI, but it executes real transformation SQL server-side. Categorize it by what it *does* in your specific pipeline, not by which UI panel it lives in.
- **Cost trap**: beginners often add a Databricks or Data Flow activity "just to test something small" inside a ForEach loop — since ForEach can run up to 50 parallel iterations, that's potentially 50 simultaneous cluster spin-ups, which is a very fast way to blow through a training budget. Always ask "is this activity inside a loop a control activity (cheap) or a transform activity (expensive) — and if expensive, do I really need it looped?"
- **Interview angle**: "Can Copy Activity itself branch or loop?" — No. Copy Activity is purely a movement primitive; all branching/looping is composed *around* it using control activities. This question tests whether you understand activities compose rather than each activity trying to do everything.

---

## 3. Activity Dependency Conditions (Succeeded / Failed / Skipped / Completed)

### 3.1 WHAT
Every arrow you draw between two activities on the canvas represents a **dependency condition**, not just a "run after" line. When you hover over the right edge of an activity, small colored connector handles appear — dragging from one of them to the next activity creates a dependency of that specific type:

- **Succeeded (green)** — default when you drag from the plain output handle; downstream activity runs only if the upstream activity succeeded.
- **Failed (red)** — downstream activity runs only if the upstream activity failed. This is how you build error-handling/notification branches.
- **Skipped (yellow/orange)** — downstream activity runs only if the upstream activity was skipped (an activity is skipped when *its own* upstream dependency condition wasn't met, so the skip "cascades").
- **Completed (grey/blue)** — downstream activity runs regardless of whether the upstream succeeded, failed, or was skipped — i.e., "just run no matter what happened." This is the closest thing to a `finally` block.

Multiple dependency arrows can point into a single activity, and by default ADF requires **ALL** incoming conditions to be satisfied (logical AND) before that activity runs — this is configurable per-activity to OR logic (see 3.4 below).

### 3.2 WHY
Real pipelines fail — sources go missing, an API times out, a stored procedure throws. Production-grade pipelines are judged not on "does it work in the happy path" but "what happens when it doesn't." Dependency conditions are the mechanism for building resilient pipelines: send a Teams/email alert on Failure, run cleanup activities on Completed regardless of outcome, or chain a fallback data source Lookup on Failed. Without this feature you'd need every activity to have manual try/catch-style logic baked in — ADF gives you this "at the wiring level" instead, which is far more visual and maintainable.

### 3.3 WHERE ELSE
This is directly analogous to `on_success_callback` / `on_failure_callback` / trigger rules (`ALL_SUCCESS`, `ONE_FAILED`, `ALL_DONE`) in Apache Airflow, `Catch`/`Retry` in AWS Step Functions state machines, and `try/except/finally` in general programming — except ADF expresses it as graph edges rather than code blocks, which is why the visual canvas maps so well to it. The same pattern is essential in CI/CD pipelines (Azure DevOps/GitHub Actions "run this step only if a previous step failed" conditions), so this concept transfers directly to DevOps work too.

### 3.4 HOW — step by step in ADF Studio
1. Add two activities to the canvas, e.g., a **Copy data** activity named `Copy_Orders` and a **Web** activity named `Web_SendAlert` (we'll cover Web activity properly later in this module — for now just drag it on).
2. Hover over the right edge of `Copy_Orders` — you'll see small colored plus-icons/handles: green (✓ Succeeded), red (✗ Failed), yellow (⤳ Skipped), blue/grey (● Completed) — the exact handle layout may show as one primary arrow plus a dropdown depending on Studio version; if you only see one handle, click-drag it to the next activity, then **right-click the resulting arrow → change condition**, or select the arrow and use the small condition-type dropdown that appears.
3. Drag from the **red (Failed)** handle of `Copy_Orders` to `Web_SendAlert`. The connecting line renders in **red** to visually confirm it's a Failed-path dependency.
4. To require multiple conditions to a single downstream activity: drag additional arrows from other upstream activities into the same downstream activity. Select the downstream activity → bottom pane → there's no separate "AND/OR" toggle activity-wide in older UI, but the **effective behavior** is: ADF evaluates each incoming edge condition against its source activity's actual outcome; by default the downstream activity runs only once **every** incoming edge's condition is satisfied (AND). To get OR-like behavior (run if *any* one path succeeds), the standard workaround is to route each path into its own **Execute Pipeline** call to a trivial "trigger" pipeline, or to use a preceding **If Condition**/**Switch** to explicitly select a single path — true native OR-on-multiple-inputs isn't a first-class toggle, which is a well-known limitation worth knowing for interviews.
5. Test it: click **Debug**, deliberately make `Copy_Orders` fail (e.g., point its source dataset at a non-existent file), and watch `Web_SendAlert` light up and run because it's wired to the Failed condition, while any Succeeded-wired sibling activity shows **grey/skipped**.

### 3.5 EDGE CASES & gotchas
- **Skipped cascades**: if Activity A fails, and Activity B is wired to A via Succeeded, B is marked **Skipped** (not "not run" — it has its own status). If Activity C is wired to B via Succeeded, C is *also* skipped, even though C's direct predecessor (B) never actually failed — it just never ran. This cascade confuses beginners debugging monitoring views; always trace back to the actual failed activity, not just the first skipped one you see.
- **Pipeline overall status**: a pipeline is marked **Failed** overall if ANY activity in it fails and that failure isn't "absorbed" downstream — even if you have a nice Failed-path alert activity that itself succeeds, the pipeline run as a whole is still reported as Failed in monitoring (the alert activity succeeding doesn't rescue the pipeline's status). This trips people up who expect a "handled" failure to show green.
- **Completed on a container activity (ForEach/If/Switch)**: the container's own Succeeded/Failed status depends on the aggregate of its inner activities — if even one iteration/branch fails, by default the ForEach itself is marked Failed (unless you set `isSequential: true` and rely on "Continue on error" style settings inside, discussed later).
- **Interview angle**: "How do you implement a try/catch pattern in ADF?" — answer: Succeeded-path for the "try" work, Failed-path branch off the same activity for the "catch" logic (e.g., log to a table, send an alert), and often a Completed-path activity after both branches converge for "finally" cleanup (e.g., delete a temp file, close a transaction marker) — this is the canonical answer interviewers look for.

---

## 4. ForEach Activity (Sequential vs Parallel, Batch Count)

### 4.1 WHAT
**ForEach** is a container control activity that iterates over an array/collection, running its inner activities once per item — directly analogous to a `for` loop in any programming language. You give it an `items` array (e.g., the output of a Lookup, a pipeline parameter array, or a hardcoded JSON array), and inside the ForEach's own mini-canvas (opened via the pencil/"Activities" edit icon) you build the set of activities that should run for every element, referencing the current element via the `@item()` expression.

### 4.2 WHY
This is the backbone of "metadata-driven" pipeline design — the dominant production pattern in ADF. Instead of hand-building 50 separate Copy activities for 50 source tables, you Lookup a control table listing the 50 table names, then ForEach over that list running one parameterized Copy activity per table. This is what separates a junior ADF author (hardcodes everything) from a production-ready one (parameterizes and loops). It also directly determines your pipeline's runtime and cost profile — sequential vs parallel execution is one of the highest-leverage performance knobs in ADF.

### 4.3 WHERE ELSE
Metadata-driven looping is universal in data engineering: dbt's `dbt run --select` with dynamically generated models, Airflow's dynamic task mapping (`.expand()`), Fivetran/Airbyte connector fan-out, and even plain SQL-generation scripts that loop over an information_schema query to build DDL. The sequential-vs-parallel tradeoff (throughput vs source-system contention) is a universal distributed-systems concept — you'll meet it again tuning Spark partition counts, database connection pool sizes, and API rate-limit-aware batch jobs.

### 4.4 HOW — step by step in ADF Studio
1. Search "ForEach" in the Activities pane, drag it onto the canvas, rename to `ForEach_Region`.
2. Feed it an items array. Select the activity → bottom pane → **Settings** tab:
   - **Sequential** checkbox: unchecked (default) = parallel execution; checked = strictly one iteration at a time.
   - **Batch count**: only enabled/relevant when Sequential is unchecked. Default is **20** (some UI versions show blank/default 20), minimum **1**, **maximum 50** concurrent iterations — this is a hard platform ceiling, not adjustable via support request.
   - **Items**: click into the box, switch to **Add dynamic content**, and enter an expression producing an array, e.g. `@activity('Lookup_Regions').output.value` (the array output of a preceding Lookup activity reading `regions.csv`), or for a quick test, hardcode: `@json('[1,2,3,4,5]')`.
3. Click the **pencil icon** (or "Edit Activities") on the ForEach box to enter its **inner canvas** — this opens a nested, scoped canvas where you build what happens per iteration.
4. Inside, drag e.g. a **Set Variable** or **Copy data** activity. Reference the current loop item anywhere via dynamic content: `@item()` for the whole element, or `@item().region_name` if items are objects (as with our `regions.csv` Lookup rows).
5. Exit the inner canvas (breadcrumb at top-left, click the outer pipeline name) to return to the main canvas.
6. To test sequential vs parallel timing: run **Debug** once with Sequential checked and once unchecked with Batch count = 5, and compare the **Output** tab's `durationInMs` per iteration in the Debug run's JSON output — you'll see parallel iterations' timestamps overlapping, sequential ones strictly consecutive.

### 4.5 EDGE CASES & gotchas
- **No nested ForEach**: ADF does **not** allow a ForEach activity directly inside another ForEach's inner canvas. Workaround: put the inner loop's logic into a separate child pipeline and call it via **Execute Pipeline** from inside the outer ForEach — this is a very common interview question ("how do you do nested loops in ADF?").
- **Batch count max is 50**, confirmed current platform limit — asking for more requires splitting the item array across multiple ForEach activities or multiple pipeline runs, not a config change.
- **Parallel writes to the same file/table**: if your inner activities in parallel mode write to the exact same destination file, you can get corruption or locking errors — the official guidance is parallel iterations are safe when writing to *different* files/partitions, risky when converging on one file.
- **Debug mode nuance**: when you Execute Pipeline from inside a ForEach while in Debug, some Studio versions force that inner Execute Pipeline call to run sequentially regardless of your parallel setting — always validate true parallel behavior using a **published, triggered** run, not just Debug, before concluding your parallelism is working as configured.
- **Variable scope trap**: pipeline-level variables (Set/Append Variable) are **not** iteration-scoped — if you run ForEach in parallel and multiple iterations try to Set the same variable, you get race conditions (last-write-wins, unpredictably). Never mutate a shared pipeline variable inside a parallel ForEach if you need per-iteration values; instead thread the value through activity outputs/expressions (`@item()`) rather than a shared variable.
- **Cost/quota**: each iteration's inner activities count as separate activity runs for billing and against the factory's concurrent-activity-run limits — a ForEach with batch count 50 over an item list of 500 will queue in batches of 50, not fire all 500 simultaneously.
- **Interview angle**: "items array too large / dynamic batch count?" — batch count cannot be parameterized/dynamic (must be a literal int in settings, confirmed current limitation); if you need adaptive throttling, you handle it by splitting the item array into pre-sized chunks upstream (e.g., in the Lookup query or via a preceding transformation) rather than expecting ForEach to self-throttle.

---

## 5. If Condition Activity

### 5.1 WHAT
**If Condition** evaluates a single boolean expression and executes one of two activity sets: the **True** activities or the **False** activities — exactly like an `if/else` block. It is a container activity: both branches have their own inner canvas, accessed by clicking the pencil icon on the True or False case.

### 5.2 WHY
Almost every real pipeline needs to branch: "if this is a full load, truncate-and-load; if incremental, upsert." "If the source file exists, copy it; if not, send an alert and stop." If Condition is the simplest, most direct way to express exactly two mutually exclusive paths — simpler and more readable than a two-case Switch, and the natural first tool to reach for before you need 3+ branches (which is when Switch becomes cleaner).

### 5.3 WHERE ELSE
This is the ADF expression of universal `if/else` logic found in every programming language and every orchestrator (Airflow's `BranchPythonOperator`, Step Functions' `Choice` state with two outcomes, dbt's Jinja `{% if %}` macros for conditional SQL generation). The pattern of "evaluate a flag column from a control table, branch load strategy accordingly" is the single most common real-world use across every ETL tool, not just ADF.

### 5.4 HOW — step by step in ADF Studio
1. Search "If Condition" in Activities, drag onto canvas, rename `If_LoadType_Is_Full`.
2. Select it → bottom pane → **Activities** tab → **Expression** box → click **Add dynamic content**.
3. Write a boolean expression, e.g., using an item from a preceding ForEach loop: `@equals(item().load_type, 'full')` (note: `equals` is case-sensitive and type-sensitive — comparing a string to a number always returns false even if they "look" equal, e.g. `'5'` vs `5`).
4. Back in the **Activities** tab, you'll see two boxes: **Case True** and **Case False**, each with an **Edit (pencil)** icon and an activity count badge.
5. Click the pencil on **True** → enters that branch's inner canvas → drag in whatever should run on a full load (e.g., a Copy activity with a truncate-and-load pre-copy script).
6. Return to the If Condition (breadcrumb) → click pencil on **False** → build the incremental-load branch.
7. Exit back to the main pipeline canvas.
8. **Debug** and check the **Input/Output** of the If Condition activity in the Debug output pane — the `expressionValue` and which branch (`True`/`False`) actually executed are both shown, which is invaluable for troubleshooting a condition that isn't branching as expected.

### 5.5 EDGE CASES & gotchas
- **Only one expression, must resolve to boolean**: if your expression returns a string like `"true"` instead of the boolean `true`, ADF will error at validation/run time — wrap comparisons in `@equals()`, `@greater()`, `@and()`, `@or()`, `@not()` functions rather than trying to reference a raw string.
- **No "else if" chaining natively**: If Condition is strictly binary. To emulate else-if-else-if, you nest another If Condition inside the False branch — this gets messy past 2–3 conditions, which is precisely the signal to switch to a **Switch activity** instead.
- **Empty branch behavior**: if you leave the False case with zero activities, ADF just does nothing for that branch (not an error) — useful for "only act if condition is true, otherwise silently continue," but easy to forget you left a branch empty when debugging "why didn't anything happen."
- **Scoping of variables set inside a branch**: any Set Variable activity inside True/False writes to the pipeline-level variable (there's no branch-local variable scope) — this is a common beginner assumption error (expecting the variable to "reset" when you exit the branch; it doesn't).
- **Interview angle**: "When would you use If Condition vs a dependency-condition Failed/Succeeded arrow instead?" — dependency conditions branch based on an activity's **run outcome** (did it succeed/fail); If Condition branches based on **your own business-logic expression** evaluated against data/parameters, independent of whether anything failed. Confusing these two is a common early mistake — e.g., trying to use If Condition to "catch" a Copy activity's failure instead of using the Failed dependency arrow.

---

## 6. Switch Activity

### 6.1 WHAT
**Switch** evaluates a single expression (which must resolve to a **string**) and routes execution to one of several named **Cases**, each with its own inner activity canvas, plus one mandatory **Default** case that runs when no case value matches — directly analogous to a `switch`/`case` statement in programming languages.

### 6.2 WHY
When branching logic has 3+ mutually exclusive outcomes (e.g., route by `region_name` into one of five region-specific loading branches, or route by file extension into CSV/JSON/Parquet-specific parsing logic), nesting multiple If Conditions becomes unreadable and hard to maintain — every additional branch means another level of nesting. Switch flattens this into a single, readable list of named cases, which is both easier to author and dramatically easier for a teammate (or future you) to understand at a glance — a real production maintainability win.

### 6.3 WHERE ELSE
Same pattern as `switch/case` in Java/C#/JavaScript, Python's `match` statement (3.10+), SQL's `CASE WHEN`, and Step Functions' multi-branch `Choice` state. In data engineering specifically, Switch is the natural tool for "route by source system type" (SAP vs Salesforce vs flat-file vs REST API — each needs a totally different activity chain) or "route by environment" (dev/test/prod each needing different linked service targets) patterns that recur across virtually every enterprise ADF implementation.

### 6.4 HOW — step by step in ADF Studio
1. Search "Switch" in Activities, drag onto canvas, rename `Switch_RegionRouting`.
2. Select it → bottom pane → **Activities** tab → **Expression** → **Add dynamic content** → enter a string-producing expression, e.g. `@item().region_name` (inside a ForEach) or `@pipeline().parameters.SourceSystem`.
3. Click **+ New case** repeatedly to add cases: for each, fill the **Value** field with an exact string to match (e.g., `East US`, `West Europe`, `Southeast Asia`) — matching is exact string equality, case-sensitive, no wildcards/regex.
4. Click the pencil on each case to open its inner canvas and build that branch's activities.
5. There is always exactly one **Default** case (cannot be deleted) — click its pencil to define what runs when the expression matches none of your defined case values; always populate this rather than leaving it empty, even if it's just a Web activity posting an "unrecognized value" alert — silent no-ops here hide data quality issues.
6. Exit to the main canvas, **Debug**, and inspect the Switch activity's output — it reports which case value was evaluated and which case branch actually fired.

### 6.5 EDGE CASES & gotchas
- **String-only expression**: if your routing value is numeric (e.g., `region_id` = 1,2,3), you must cast it to string in the expression, e.g. `@string(item().region_id)`, and your Case **Values** must also be entered as strings (`"1"`, `"2"`) — a very common source of "why doesn't my case ever match" bugs.
- **No range matching**: Switch can't do "case 1–10" or "case > 100" — only exact string equality per case. For range logic you're back to If Condition with `@greater()`/`@less()`/`@and()` expressions, or a Lookup-driven mapping table.
- **Case values must be unique**: duplicate case values are a validation error.
- **Default is mandatory but easy to under-build**: because Default always exists even if you never touch it, it's easy to publish a Switch where Default silently does nothing — always treat an unmatched case as a real production scenario worth handling (log it, alert on it), not an edge case to ignore.
- **Interview angle**: "If vs Switch — when do you pick which?" — the standard answer: exactly 2 outcomes and/or a genuinely boolean condition → If Condition (simpler, one expression); 3+ mutually exclusive string-valued outcomes → Switch (flatter, more maintainable, avoids nested-If pyramid). Also mention that neither activity can loop on its own — looping requires wrapping them in or pairing them with a ForEach.

---

## 📋 Module A3 Progress Tracker (End of Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Pipeline canvas & authoring | ✅ Done |
| 2 | Activity types overview (movement/transformation/control) | ✅ Done |
| 3 | Activity dependency conditions (Succeeded/Failed/Skipped/Completed) | ✅ Done |
| 4 | ForEach activity (sequential vs parallel, batch count) | ✅ Done |
| 5 | If Condition activity | ✅ Done |
| 6 | Switch activity | ✅ Done |
| 7 | Until activity | ⬜ Remaining |
| 8 | Wait activity | ⬜ Remaining |
| 9 | Execute Pipeline activity (invoking child pipelines) | ⬜ Remaining |
| 10 | Lookup activity | ⬜ Remaining |
| 11 | Get Metadata activity | ⬜ Remaining |
| 12 | Set Variable / Append Variable | ⬜ Remaining |
| 13 | Filter activity | ⬜ Remaining |
| 14 | Web activity | ⬜ Remaining |
| 15 | Stored Procedure activity | ⬜ Remaining |
| 16 | Validation activity | ⬜ Remaining |
| 17 | Publishing pipelines | ⬜ Remaining |
| 18 | Pipeline JSON structure | ⬜ Remaining |

Mastery check (recap, 10–15 practice questions, practice-target artifact, readiness checklist) will be delivered at the end of the **final** part of this module, per the rules.

### ▶️ Continuation instruction — paste this back to me next

```
Continue Module A3, Part 2 of 3.
Already covered in Part 1: Pipeline canvas & authoring; Activity types overview;
Activity dependency conditions; ForEach; If Condition; Switch.
Remaining subtopics to cover in Part 2: Until activity; Wait activity;
Execute Pipeline activity; Lookup activity; Get Metadata activity;
Set Variable / Append Variable; Filter activity.
(Web activity, Stored Procedure activity, Validation activity, Publishing
pipelines, and Pipeline JSON structure will come in Part 3, followed by the
full Module A3 mastery check.)
```
