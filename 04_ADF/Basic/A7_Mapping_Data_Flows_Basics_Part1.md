# Module A7 — Mapping Data Flows Basics (Part 1 of 3)

**Purpose:** Do row-level and set-based transformations visually, at Spark scale, without writing code.

**Roadmap position:** Basic track, module 7 of 8 (A1–A8) → next is A8, then Intermediate (I1–I10) → Capstone (E1).

> ⚠️ Note on current platform state (verified via web search, since this is exactly the kind of thing that drifts after a training cutoff): Mapping Data Flows in classic Azure Data Factory is still fully **generally available** and the canvas/transformation model described below is unchanged as of the most recent Microsoft Learn docs (updated April 2026). Microsoft is actively steering new users toward **Data Factory in Microsoft Fabric** as "the next generation" of ADF, but your roadmap is built on classic ADF (`adf-learning-dev`), so everything here targets classic ADF Studio. If your org later moves to Fabric, the transformation concepts transfer almost 1:1 — only the shell around them changes.

---

## 0. Module setup — resources, git, dataset

### 0.1 New Azure resources needed for A7

Good news: **none**. Mapping Data Flows execute on ADF's own managed Spark clusters (the "Data Flow Integration Runtime"), which is not a resource you provision ahead of time — it's a runtime configuration you pick at debug/run time (covered in subtopic 13). You do **not** need Databricks for this module (that's I4+ territory).

You do need the following, which you should already have from earlier Basic modules:
- Resource Group: `rg-adf-learning`
- Data Factory: `adf-learning-dev`
- Storage Account: `stadflearningdev` (ADLS Gen2, hierarchical namespace enabled)

If any of these were deleted after a previous module's cleanup step, recreate them now:

```bash
# Resource group (skip if it exists)
az group create --name rg-adf-learning --location eastus

# Storage account (ADLS Gen2 — General Purpose v2, Standard_LRS = cheapest)
az storage account create \
  --name stadflearningdev \
  --resource-group rg-adf-learning \
  --location eastus \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true

# Data Factory (V2)
az datafactory create \
  --resource-group rg-adf-learning \
  --factory-name adf-learning-dev \
  --location eastus
```

> 💰 Cost note: Standard_LRS blob storage costs fractions of a cent per GB/month for the tiny sample data we're using — effectively free for this module. ADF itself has no idle cost; you only pay when a pipeline/data flow actually runs.

### 0.2 Git workflow — start of module

Create and check out the feature branch for this module:

```bash
git checkout main
git pull origin main
git checkout -b feature/A7-mapping-data-flows-basics
```

If prior module resources (pipelines, datasets, linked services) were deleted from ADF after their module's cleanup step, restore them from what's committed under `/modules/<module-code>-<slug>/` in your repo — either by re-importing the exported ARM template (Resource Group → Deploy a custom template → paste the JSON from `arm/` folder of the previous module) or, if your factory is in **Git mode** (recommended — connect it once via `Manage → Git configuration`), simply switching ADF Studio to the `main` branch will show you the last published state, and you can republish from there before branching into `feature/A7-mapping-data-flows-basics`.

If your ADF is **not yet in Git mode**, do this once, now (it will make every future module's export/restore trivial):
`ADF Studio → Manage (toolbox icon) → Git configuration → Configure → Azure DevOps Git or GitHub → point at your repo → collaboration branch = main`.

### 0.3 Dataset choice for this module

**Decision: (a) small inline sample dataset.** Data Flow transformations (filter, join, aggregate, sort, union, lookup, exists) are best learned with data small enough that you can eyeball every row in Data Preview and verify the transformation logic by hand. A large public dataset would only add download/upload friction without teaching you anything new about the transformations themselves — we'll switch to real, larger public datasets starting in the Intermediate track where volume and partitioning actually matter.

Two tiny CSVs, designed so you can practice every transformation in this module (join keys, nulls to filter, duplicate values to aggregate, mismatched keys to test join types):

**`orders.csv`** (save exactly as shown):
```csv
OrderID,CustomerID,OrderDate,Amount,Status
1001,C001,2026-01-05,250.00,Completed
1002,C002,2026-01-06,,Completed
1003,C001,2026-01-07,80.50,Cancelled
1004,C003,2026-01-08,410.00,Completed
1005,C002,2026-01-09,15.00,Completed
1006,C099,2026-01-10,99.99,Completed
1007,C001,2026-01-11,60.00,Completed
1008,C003,2026-01-12,0.00,Refunded
```

**`customers.csv`**:
```csv
CustomerID,CustomerName,Region
C001,Asha Rao,South
C002,Ben Ito,North
C003,Carla Mota,East
C004,Deep Shah,West
```

Notice: `C099` in orders has no matching customer (tests left/right/outer join behavior), `OrderID 1002` has a blank `Amount` (tests filtering nulls), and `C001` appears three times (tests aggregate/group-by).

Upload steps:
1. In the Azure Portal, open storage account `stadflearningdev` → **Containers** → **+ Container** → name it `raw` (if it doesn't already exist from a prior module) → Access level: Private.
2. Inside `raw`, create the folder path `raw/A7/orders/` and `raw/A7/customers/` (Storage Browser → Upload → it will create the folder as part of the path, or use **+ Add Directory**).
3. Upload `orders.csv` into `raw/A7/orders/` and `customers.csv` into `raw/A7/customers/`.

This matches your module-namespaced path convention (`raw/<module-code>/...`).

---

## 1. Data flow canvas & debug mode

### WHAT
The **Data Flow canvas** is the visual, browser-based design surface inside ADF Studio where you build a transformation graph: a directed sequence of boxes (source → transformations → sink) connected by lines representing the flow of data. **Debug mode** is a toggle that spins up a temporary, small Spark cluster (the "data flow debug cluster") specifically so that as you build the graph, you can see real sample data flow through each stage live, instead of designing blind and only finding out if it worked when you run the whole pipeline.

### WHY
Without debug mode, building a data flow would be like writing Spark code with no way to run it until deployment — every mistake (wrong join key, wrong data type, an unexpected null) would only surface at full pipeline run time, which is slow and expensive to iterate on. Debug mode exists because transformation logic is inherently trial-and-error: you rarely get a filter expression or join condition exactly right on the first try. Production data engineers spend the majority of their "building" time with debug mode on, in the Data Preview tab, iterating row by row.

### WHERE ELSE it applies
The same "spin up a live cluster, preview transformations interactively" pattern exists in Databricks notebooks (interactive clusters + display() calls), Synapse Spark notebooks, Microsoft Fabric Dataflow Gen2, and even non-Azure tools like Alteryx or Talend — anywhere visual, set-based data transformation exists, there's a debug/preview mode because the underlying execution engine (usually Spark) is too slow/expensive to spin up fresh for every single click.

### HOW — step by step in ADF Studio
1. Open **ADF Studio** (`https://adf.azure.com`) → select factory `adf-learning-dev`.
2. Left nav → **Author** (pencil icon).
3. Under **Factory Resources**, hover **Data Flows** → click the **+** → **Data flow**.
4. This opens a blank canvas. Rename it immediately: click the pencil next to the default name (top of canvas) → rename following your convention, e.g. `DF_A7_OrdersJoinAggregate`.
5. At the **top of the canvas**, find the **Data flow debug** toggle (top-left, looks like a power/play icon labeled "Data flow debug"). Click it **ON**.
6. A panel opens asking for:
   - **Debug time to live (TTL)**: how long the cluster stays warm with no activity before shutting down (default 60 minutes). For learning sessions, lower this to something you'll remember to use, but 60 min default is fine if you actively watch the clock.
   - **Data flow runtime**: leave as **Azure IR (Auto Resolve)** for now — we cover the specific compute options in subtopic 13.
   - **Compute type**: General Purpose (cheapest/default) vs Memory Optimized vs Compute Optimized — choose **General Purpose** for this module.
   - **Core count**: default **8 (+ 8 driver)** — the smallest standard option. Leave default; do not scale up for a learning exercise on 8-row CSVs.
7. Click **OK**. ADF will show "Cluster starting..." in the top status bar — this typically takes **5–7 minutes** the first time in a session. This is normal; it's a real Spark cluster spinning up behind the scenes.
8. Once it shows a green dot / "Running", you have live debug for the rest of your session (subject to the TTL above).
9. With debug ON, click **Add Source** to start the graph (covered next), then open the **Data Preview** tab (bottom panel, next to Inspect/Optimize) on any selected transformation box to see actual rows flow through.

### EDGE CASES & gotchas
- **Cost while debugging**: the debug cluster is a **billable Databricks-backed Spark cluster** charged per vCore-hour while it's running, *regardless of whether you're actively clicking*. It is not covered by a "free tier" — always turn debug **OFF** when you step away (top toggle again, or it auto-shuts-down after the TTL). This is the single most common way beginners rack up unexpected ADF bills.
- **Cluster startup latency**: the 5–7 minute cold start is a top interview/gotcha question — candidates are expected to know that debug mode has real spin-up latency and isn't instant, and that this is *why* you keep it on for a whole session rather than toggling per click.
- **Debug session is per-browser-tab-ish, actually per-factory**: switching between multiple data flows in the same factory while debug is on reuses the same cluster; you don't need to restart it per data flow.
- **Row limits in preview**: Data Preview only samples a subset of rows (configurable, default is a small sample) — it is **not** running your full dataset, which matters once you move to larger data later and preview looks fine but the full run behaves differently (e.g., different partition skew).
- **"Data flow debug" vs "pipeline debug"**: these are two different concepts beginners conflate. Data flow debug (this section) previews *inside* the data flow canvas. Pipeline debug (a separate "Debug" button when you build the pipeline itself, subtopic 15) runs the whole pipeline including the data flow activity, using either the still-running data flow debug cluster (if on) or spinning up a fresh one.
- Common mistake: leaving debug on overnight. Always explicitly turn it off at the end of a working session — don't rely solely on TTL if you're stepping away for hours.

---

## 2. Source transformation & source options

### WHAT
The **Source transformation** is the entry point of a data flow — it defines *what dataset(s) or inline data enters the transformation graph* and *how* it should be read (format-specific parsing options, sampling, schema handling).

### WHY
Every transformation graph needs a typed, well-understood starting point. The Source transformation exists as its own explicit step (rather than just "the file") because real production data is messy — you need control over things like: does the first row contain headers, what happens with schema drift (a new column shows up in the source over time), should this run against a full file or just a sample while developing, and should malformed rows fail the whole run or be quarantined.

### WHERE ELSE it applies
Every ETL/ELT tool has an equivalent concept: Databricks `spark.read.csv(...)` with options, SSIS Source components, Informatica Source Qualifier, Fabric Dataflow Gen2's "Get Data" step. The specific idea of **"allow schema drift"** — tolerating new/changed columns without breaking — is especially relevant anywhere you're ingesting from an external partner feed you don't control (finance, healthcare EDI feeds, IoT telemetry with evolving sensor sets).

### HOW — step by step in ADF Studio
1. On the empty canvas, click **Add Source**.
2. In the configuration panel (bottom), **Source settings** tab:
   - **Output stream name**: rename from default `source1` to something meaningful, e.g. `SourceOrders` (data flow streams use camel/PascalCase logical names, not your `DS_`/`LS_` prefixes — those prefixes are for the Dataset and Linked Service objects, not stream names inside the flow).
   - **Source type**: choose **Dataset** (recommended, reuses your existing `DS_` dataset objects) vs **Inline** (define the connection ad hoc, skips creating a Dataset object — faster for throwaway learning flows, but breaks your naming-convention reusability principle, so **use Dataset** for this module).
   - **Dataset**: click **+ New** if you haven't already created `DS_A7_OrdersCSV` pointing at `LS_ADLS_stadflearningdev` → path `raw/A7/orders/orders.csv`, delimited text, first row as header = true.
   - **Allow schema drift**: check this ON — lets downstream transformations tolerate source columns you didn't explicitly map, useful default for learning; in production you'd decide deliberately per-source.
   - **Validate schema**: leave OFF for now (ON would fail the flow if the incoming file doesn't match the dataset's defined schema exactly — a strict production safeguard).
   - **Skip line count**: 0 (no extra rows to skip before the header).
   - **Sampling**: leave "Enable sampling" OFF (with a tiny 8-row file it's irrelevant; in production, enabling sampling limits input rows during *debug* runs to speed up iteration on huge files).
3. **Source options** tab (delimited-text specific): column delimiter `,`, row delimiter default, encoding UTF-8, quote character `"`, escape character `\`, "first row as header" checked, compression type "none".
4. **Projection** tab: shows the inferred schema (column names + data types). Click **Detect data type** if you edited the underlying file. Verify `Amount` is inferred as a numeric type (double/decimal) and `OrderDate` as string or date — you'll cast this explicitly in Derived Column next.
5. **Optimize** tab: partitioning strategy for this source — leave **Use current partitioning** (default) for a learning-scale file. (Covered in more depth in Intermediate performance-tuning modules.)
6. **Inspect** tab: read-only metadata view of the current schema/column count — useful for a quick sanity check without opening Data Preview.
7. **Data Preview** tab (requires debug cluster running): click **Refresh** — you should see all 8 order rows.
8. Repeat steps 1–7 for a second source, `SourceCustomers`, pointing at `DS_A7_CustomersCSV` → `raw/A7/customers/customers.csv`.

### EDGE CASES & gotchas
- **Inline vs Dataset source** is a real interview question: Inline sources are faster to prototype but aren't reusable, don't show up as separate lineage objects in Purview/monitoring, and can't be parameterized the same way. Production teams almost always prefer Dataset-based sources for governed reuse.
- **Allow schema drift ON + Validate schema ON together** is a contradiction some beginners set by accident — drift tolerates new columns, validate schema strictly enforces the exact schema; having both on causes confusing failures. Pick one philosophy per source.
- **Sampling left on accidentally**: if someone enables "Enable sampling" and forgets to turn it off before deploying to production, the *production pipeline run* will silently process only a sample of rows, not the full file — a classic "why is my row count wrong in production" bug.
- **Encoding mismatches**: a file saved as UTF-8 with BOM vs without BOM can cause the first column header to preview with a garbled invisible character prefix — always check the Projection tab's exact column names if a downstream expression referencing a column "doesn't exist" unexpectedly.
- **Multiple sources, one flow**: a data flow can have many Source transformations (this module's mini-pipeline needs two) — each becomes an independent branch in the graph until you Join/Union/Lookup them together.

---

## 3. Sink transformation & sink options

### WHAT
The **Sink transformation** is the exit point of a data flow — where transformed data is written out (to a file, table, or other destination), and how (write mode: overwrite/append/upsert, file naming, partitioning of output).

### WHY
Just like the source needs explicit control over read behavior, the sink needs explicit control over write behavior because "write behavior" is where production incidents happen most: overwriting a table you meant to append to, generating thousands of tiny output files instead of a few well-sized ones, or failing to handle a schema mismatch on write.

### WHERE ELSE it applies
Same pattern everywhere: Databricks `df.write.mode(...).format(...)`, database `INSERT`/`MERGE`/`UPSERT` semantics, Fabric Dataflow Gen2's destination step. The overwrite-vs-append-vs-upsert decision is one of the most universally important decisions in *any* data engineering pipeline, not just ADF.

### HOW — step by step in ADF Studio
1. Select your last upstream transformation box (for now, a Source) → click the **+** icon at its bottom-right corner → choose **Sink**.
2. **Sink** tab:
   - **Output stream name**: e.g. `SinkOrdersProcessed`.
   - **Incoming stream**: auto-populated from whatever you attached it to.
   - **Sink type**: **Dataset** (again, prefer Dataset over Inline for reuse/governance) → **+ New** → point to a new dataset `DS_A7_OrdersProcessedOutput` targeting `raw/A7/output/` (or a separate `curated/A7/` container/path if you've established that convention already — use `curated/A7/orders_processed/` if your conventions doc defines a curated zone; otherwise `raw/A7/output/` is fine for this learning module).
   - **Allow schema drift**: ON, same reasoning as source.
   - **Validate schema**: OFF for learning.
3. **Settings** tab (this is where the important production decisions live):
   - **Clear the folder before writing**: OFF by default — turning it ON deletes everything in the target folder first (dangerous in production if misconfigured, but expected for idempotent re-runnable exercises like ours — turn this **ON** for our practice sink so re-running the flow doesn't create duplicate output files each time).
   - **File name option**: "Default" (Spark-style part-files, e.g. `part-00000-...csv`) vs "Pattern" vs "Per partition" vs "As data in column" vs "Output to single file" — choose **Output to single file**, name it `orders_processed.csv`, so it's easy for you to open and inspect manually as a beginner. (In real production with large data, you'd almost never force single-file output — it kills parallelism.)
   - **Quote all**: leave default.
4. **Optimize** tab: partitioning of the *output* — leave default ("Use current partitioning") for this exercise; this becomes very relevant in Intermediate performance modules with large data volumes.
5. **Mapping** tab: by default "Auto mapping" is ON, meaning every incoming column maps to an output column of the same name. Turn Auto mapping OFF only when you need to rename, drop, or reorder specific output columns explicitly.
6. Run **Data Preview** on the sink to see exactly what will be written, before it's actually written (Data Preview never actually writes files — it's always a safe, read-only simulation, even on the sink).

### EDGE CASES & gotchas
- **"Clear the folder" is destructive and folder-scoped, not file-scoped** — if multiple data flows accidentally point their sink at the same parent folder, one flow's "clear before writing" can silently delete another flow's output. Always give each data flow's sink its own dedicated output subfolder.
- **Single-file output at scale is a classic anti-pattern**: forcing "Output to single file" on a multi-GB dataset removes Spark's ability to parallelize the write and can make the sink step the slowest part of the whole pipeline (or exhaust the driver node's memory as it's collected to one node) — an interviewer will absolutely ask "what's wrong with forcing single-file output on a large dataset?"
- **Upsert/Merge sink options** exist for database sinks (e.g. Azure SQL DB, Synapse) — not applicable to our file-based CSV sink this module, but know it exists: it requires defining "key columns" for the sink to match on. You'll meet this properly once you add a SQL DB sink in later modules.
- **Schema drift on sink + Auto mapping ON** together means new upstream columns automatically get written out — convenient for prototyping, risky in a governed production warehouse where downstream consumers expect a fixed contract.
- A data flow can have **multiple sinks** fed from different branches (e.g., one branch writes "good" rows, another writes "rejected" rows) — this is the standard pattern for data-quality quarantine logic, which you'll build properly in Intermediate modules.

---

## 4. Derived Column transformation

### WHAT
**Derived Column** creates new columns or overwrites existing ones using expressions — ADF's built-in expression language (string functions, math, date functions, conditional logic, type casting).

### WHY
Raw source data is rarely in the exact shape you need downstream: dates come in as text and need casting to a proper date type, amounts need rounding or currency conversion, you need a computed flag column (e.g., "IsHighValue"), or you need to clean/standardize text (trim whitespace, uppercase a code). Derived Column is the single most-used transformation in almost every real data flow because "shape the data" is 80% of ETL work.

### WHERE ELSE it applies
Directly equivalent to Spark's `.withColumn(...)`, SQL's `SELECT col, expr AS new_col`, Databricks notebook feature engineering steps, and even Excel's calculated columns conceptually. Any pipeline tool (Fabric Dataflow Gen2 "Custom Column", SSIS Derived Column component, dbt's `SELECT` model logic) has a near-identical concept.

### HOW — step by step in ADF Studio
1. Select `SourceOrders` → click **+** → **Derived Column**.
2. **Derived column's settings** tab, output stream name e.g. `DerivedOrders`.
3. Click **+ Add** (or the existing column name if overwriting) for each new/changed column:
   - Column: `OrderDateParsed` → Expression (click the expression box to open the full expression builder): `toDate(OrderDate, 'yyyy-MM-dd')` — casts the text date string to a proper date type.
   - Column: `Amount` (overwrite existing) → Expression: `iif(isNull(Amount), 0.0, Amount)` — replaces nulls with 0 so later aggregation doesn't choke or silently skip nulls; demonstrates `iif` (if/else) and `isNull`.
   - Column: `IsHighValue` (new) → Expression: `Amount > 100` — a derived boolean flag column.
4. The **expression builder** (opens when you click into an expression field) gives you: a searchable function list on the left (grouped: String functions, Date functions, Math functions, Conditional, Aggregate, etc.), autocomplete, and a **live preview panel at the bottom** showing the expression's result against real sample rows from your debug cluster — use this constantly rather than guessing syntax.
5. Click **Save and finish**.
6. Open **Data Preview** on the `DerivedOrders` box, confirm: `OrderDateParsed` shows as a proper date, row `1002`'s `Amount` shows `0.0` instead of blank, and `IsHighValue` shows `true`/`false` correctly per row.

### EDGE CASES & gotchas
- **Overwriting a column vs adding a new one**: typing an *existing* column name into the "Column" field overwrites it in place (keeps the same position/name downstream); typing a *new* name adds a new column. Beginners sometimes create `Amount_new` by accident when they meant to overwrite `Amount`, leaving the original null-filled column still present downstream and causing confusing double-columns in the sink.
- **Type mismatches**: `toDate()` on a malformed date string doesn't throw a hard failure by default — it can silently produce `NULL`, which then propagates invisibly into filters/joins downstream. Always Data-Preview immediately after a `toDate`/`toInteger`/`toDecimal` cast to catch silent nulls.
- **Column ordering and dependency**: expressions in one derived column can reference another derived column *defined earlier in the same list*, but not one defined later — order matters top to bottom within the transformation.
- **Expression language is not identical to T-SQL or Python** — e.g., it's `iif(condition, true_value, false_value)` not `CASE WHEN`, though a `case()` function-style equivalent (`case(cond1, val1, cond2, val2, ..., default)`) also exists — an interviewer will check whether you know ADF has its own expression DSL, not literally SQL or Spark SQL syntax (even though it compiles down to Spark under the hood).
- **Common mistake**: forgetting that Derived Column is **not** a filter — it can't drop rows, only add/change columns. Beginners sometimes try to "filter" by setting a column to null and expect rows to disappear; they won't, until you add an actual Filter transformation.

---

## 5. Select transformation

### WHAT
**Select** lets you explicitly choose which columns pass downstream, rename columns, and reorder them — it's a projection/column-pruning step.

### WHY
As a data flow grows (especially after joins, which bring in columns from both sides), you accumulate columns you don't need downstream, columns with awkward or duplicate names (e.g., two `CustomerID` columns from a join), or columns you want renamed to match a target schema's naming convention. Select exists to clean this up deliberately and explicitly rather than relying on Auto Mapping at the sink to guess correctly.

### WHERE ELSE it applies
Directly maps to SQL's `SELECT col1, col2 AS renamed_col`, Spark's `.select()`, and is the same concept as a "Select Columns" step in Power Query / Fabric Dataflow Gen2. Column pruning is also a performance optimization pattern everywhere — dropping unneeded columns early reduces the amount of data shuffled/serialized in later stages.

### HOW — step by step in ADF Studio
1. Select `DerivedOrders` → click **+** → **Select**.
2. Output stream name e.g. `SelectOrders`.
3. In the mapping grid: each incoming column has a checkbox (include/exclude) and an editable "Output column" name field.
4. Uncheck any column you don't need downstream (for this exercise, keep all — you'll trim more aggressively after the Join in Part 2).
5. Rename `OrderDateParsed` → `OrderDate` in the "Output column" box (replacing the original raw string version's name now that it's redundant), so the final schema reads cleanly.
6. **Options** at top of the grid: "Skip duplicate input columns" and "Skip duplicate output columns" — leave both checked (default) to auto-prevent name collisions.
7. Save.

### EDGE CASES & gotchas
- **Select vs "just don't map it at the Sink"**: technically you *could* defer all column pruning to the sink's Mapping tab, but doing it explicitly with a Select transformation earlier in the graph is better practice — it documents intent at the point where it happens and reduces the amount of data physically carried through subsequent Spark stages (join, aggregate) — an interviewer question: "where should column pruning happen and why does it matter for performance?" Answer: as early as possible, to reduce shuffle size in later wide transformations like Join/Aggregate.
- **Renaming collisions after a Join**: after joining Orders and Customers, both may have a `CustomerID` column; Select is exactly where you resolve that (rename one, or drop the duplicate) before it causes an ambiguous-column error at the sink.
- **"Skip duplicate input/output columns" unchecked** can cause the transformation to error out if a rename accidentally collides with an existing column name — a confusing error message for beginners the first time they see it.

---

## 6. Filter transformation

### WHAT
**Filter** removes rows from the stream based on a boolean expression — only rows where the expression evaluates `true` continue downstream.

### WHY
Real datasets contain rows you don't want to process further: cancelled orders, test records, rows with missing required fields, out-of-range dates. Filter is the row-level equivalent of Select's column-level pruning — it's how you enforce business rules about *which records* matter for a given pipeline's purpose.

### WHERE ELSE it applies
Directly equivalent to SQL `WHERE`, Spark `.filter()`/`.where()`, Power Query "Filter Rows". This is one of the most universal concepts in all of data processing, used identically whether you're in ETL, analytics, or general application backends.

### HOW — step by step in ADF Studio
1. Select `SelectOrders` → click **+** → **Filter**.
2. Output stream name e.g. `FilterCompletedOrders`.
3. **Filter on** expression box → open the expression builder → enter: `Status == 'Completed'`.
4. Use the **Data Preview** tab immediately: you should see rows `1001, 1002, 1004, 1005, 1006, 1007` remain (6 rows), and `1003` (Cancelled) and `1008` (Refunded) removed.
5. (Optional practice variant) Change the expression to `Status == 'Completed' && Amount > 0` to also demonstrate compound boolean logic with `&&` — this additionally drops `1002` (Amount forced to 0.0 earlier) — verify in Data Preview, then decide which version you actually want feeding into the Join in Part 2 (keep the simpler `Status == 'Completed'` version for the mini-pipeline so `1002`'s null-handling logic is still visible downstream).

### EDGE CASES & gotchas
- **Filter drops rows silently** — there's no automatic "rejected rows" output unless you explicitly branch the stream beforehand (via a New Branch) and route failing rows to a separate sink. A production interview question: "how do you keep an audit trail of rows a Filter removed?" Answer: branch the stream *before* the filter, apply the *inverse* condition (`!(...)`) on the branch, and sink it separately as a rejects/audit log.
- **Null-safety in boolean expressions**: `Status == 'Completed'` behaves as expected, but comparisons against a column that might be `NULL` (e.g., `Amount > 0` when `Amount` was still null, before you fixed it with Derived Column) can silently evaluate to neither true nor false in three-valued logic and unexpectedly exclude rows — always confirm nulls have been handled (via Derived Column) *before* filtering on that column.
- **Case sensitivity**: string comparisons are case-sensitive by default (`'Completed' != 'completed'`) — a very common source of "why did my filter return zero rows" bugs when source data has inconsistent casing; fix by wrapping in `upper()`/`lower()` on both sides of the comparison.
- **Filter placement affects performance**: place Filter transformations as early as possible in the graph (right after Source/Derived Column, before Join/Aggregate) so you're not wastefully joining or aggregating rows you're going to throw away anyway — another very common interview/performance-tuning question.

---

## Module A7 Progress Tracker (after Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Data flow canvas & debug mode | ✅ Done |
| 2 | Source transformation & source options | ✅ Done |
| 3 | Sink transformation & sink options | ✅ Done |
| 4 | Derived Column transformation | ✅ Done |
| 5 | Select transformation | ✅ Done |
| 6 | Filter transformation | ✅ Done |
| 7 | Sort transformation | ⬜ Remaining — Part 2 |
| 8 | Aggregate transformation | ⬜ Remaining — Part 2 |
| 9 | Join transformation (inner/left/right/outer/cross) | ⬜ Remaining — Part 2 |
| 10 | Union transformation | ⬜ Remaining — Part 2 |
| 11 | Lookup transformation (data flow) | ⬜ Remaining — Part 2 |
| 12 | Exists transformation | ⬜ Remaining — Part 3 |
| 13 | Data flow Integration Runtime (core count, compute type, TTL) | ⬜ Remaining — Part 3 |
| 14 | Data preview & debug cluster (deep dive) | ⬜ Remaining — Part 3 |
| 15 | Data flow activity inside a pipeline | ⬜ Remaining — Part 3 |

Plus still pending (all in Part 3): git export/commit steps, cleanup/pause steps, full mastery check (recap, 10–15 practice questions, mini-pipeline targets, readiness checklist).

**Continuation instruction to paste back to me:**
> Continue Module A7 (Mapping Data Flows Basics), Part 2 of 3. Remaining subtopics: Sort transformation; Aggregate transformation; Join transformation (inner/left/right/outer/cross); Union transformation; Lookup transformation (data flow).
