# Module I4 — Medallion Architecture Orchestration with ADF & Databricks
## Part 3 of 4 — Subtopics 7–9

---

## 7. SUBTOPIC 7 — Triggering a Databricks Job/Workflow from ADF

### 7.1 WHAT
Instead of ADF calling a single notebook/script directly (subtopics 5–6), ADF can instead call a **pre-defined Databricks Job (a "Workflow" in the current Databricks UI naming)** — a multi-task DAG you've already built and configured *inside Databricks* (with its own task dependencies, retry policy, cluster spec, and libraries) — and simply say "run Job X, wait for it, tell me the result." This uses the **Databricks activity's "Job" run type**, which appears alongside Notebook/Jar/Python in the newer ADF activity settings (also documented by Databricks as "Run Job" support inside the Azure Databricks activity).

### 7.2 WHY
This pattern exists because **not everything should be re-modeled as an ADF pipeline dependency graph.** If your Bronze→Silver→Gold transformation logic already has intricate *intra-layer* task dependencies (e.g., "run 5 parallel table-cleaning notebooks, then 1 aggregation notebook that needs all 5 to finish"), it is far simpler and more maintainable to build and own that DAG **natively inside Databricks Workflows** — where Databricks engineers can see Spark-level task graphs, per-task cluster reuse, and Databricks-native retry/alerting — and let ADF's job be reduced to a single, clean "kick off Job X and wait" call. This avoids duplicating a complex DAG's shape in *two* orchestrators (ADF pipeline canvas *and* Databricks Workflow canvas), which is a maintenance trap: change one, forget the other, and they silently drift out of sync.

A subtle but important technical detail confirmed directly from Databricks' current best-practice guidance: **when you configure the linked service's cluster for this activity type, that cluster is never actually created or used** — it's a vestigial field kept only for UI/schema compatibility with the other Databricks activity types. The Databricks Job you're triggering already has its **own** cluster configuration defined inside the Job itself.

### 7.3 WHERE ELSE
- Same "orchestrator triggers a pre-built external DAG" shape as **Airflow triggering an AWS Step Functions state machine**, or **ADF triggering an Azure Synapse Spark Job Definition**. The principle: let the platform closest to the workload own the workload's internal dependency graph.
- This is also exactly the shape you'll reuse in subtopic 12 (Part 4) to trigger a Lakeflow Declarative Pipeline — a DLT pipeline is wrapped in a Databricks Job "Pipeline task," then triggered from ADF the same way.

### 7.4 HOW — Step by step

**Step 1 — Build the Databricks Workflow (Job) that wraps your Bronze notebook, inside Databricks:**
1. Databricks workspace → left nav **Workflows** → **Jobs** tab → **Create Job**.
2. Job name: `job_i4_bronze_load_orders`.
3. **Task 1**: name `bronze_load`, Type: **Notebook**, Path: `/Users/<your-email>/nb_i4_bronze_load_orders`, Cluster: **New Job Cluster** — configure identically to your ADF linked-service spec (Standard_DS3_v2, 0 workers, latest LTS) so cost behavior matches what you've been controlling for.
4. Add **Job parameters** (Job-level, not task/notebook-level) — click **Job parameters** in the job's settings panel: `batch_date` = `2026-01-05`, `raw_path` and `bronze_path` = the same ABFSS URIs from Part 2. These will map to the notebook's `dbutils.widgets` names automatically because Databricks Job parameters are passed to notebook tasks as widget values with matching keys.
5. **Save** the job (don't run it manually yet — you'll trigger it from ADF next; running it manually now would just be an extra billable cold start you don't need).

**Step 2 — Add a Databricks activity in ADF configured as a "Job" run:**
1. In a **new pipeline** `PL_I4_trigger_bronze_job` (kept separate from `PL_I4_land_raw_orders` so you can compare the notebook-direct approach vs. job-triggering approach side by side, per this course's teaching intent), drag a **Databricks** activity.
2. **Azure Databricks** tab: linked service — you can reuse `LS_Databricks_dbwAdfLearningDev`, since (per 7.2) its cluster config is ignored for this run type anyway.
3. **Settings** tab: change the **activity type / "Run type"** dropdown from **Notebook** to **Job** (in current ADF Studio this appears as a selector once the Databricks activity's Settings tab loads — if your ADF Studio version doesn't show this selector directly on the generic "Databricks" activity, use the dedicated **Databricks Job activity** instead, found in the same Databricks activities group).
4. **Job**: from the dropdown, select `job_i4_bronze_load_orders` (ADF queries the workspace via the linked service's credentials and lists Jobs your authenticated principal can see — if it's empty, your PAT's user account doesn't have "Can View" permission on that Job; fix via the Job's **Permissions** tab in Databricks).
5. **Job parameters**: override here if you want this run's `batch_date` to differ from the Job's saved default — e.g., set `batch_date` = `@pipeline().parameters.p_batch_date`.
6. **Publish**, then **Debug**. Watch ADF's Output pane — it returns the **Job Run ID and a URL** directly into Databricks' Job Run UI, and ADF polls that run until it completes, surfacing the final status back into the ADF Monitor tab.

### 7.5 EDGE CASES & GOTCHAS
- **Mistake:** assuming this activity type lets you skip building anything in Databricks — you still must build and maintain the Job/Workflow *inside* Databricks first. ADF only triggers and polls an already-defined thing; it doesn't define the Job's internal task graph for you.
- **Gotcha:** **retry double-counting.** If your Databricks Job has its own retry policy (e.g., "retry failed tasks up to 5 times") **and** the ADF activity that calls it also has retries configured (e.g., "retry 3 times"), a genuinely failing pipeline can be retried up to **15 times total** (3 × 5) before either system gives up — this exact multiplicative-retry trap is explicitly called out in Databricks' own documentation on this pattern. Fix: set the retry count in **only one** of the two systems, typically the Databricks Job (since it's closer to the actual failure), and leave ADF's activity retry at 0 for this call.
- **Interview question:** *"Why would ADF's Databricks-activity cluster configuration field still be visible in the UI for a Job-triggering activity, if it's not used?"* Correct answer: it's retained purely for **schema/UI compatibility** across the Databricks activity family (Notebook/Jar/Python/Job all share an underlying activity type in ADF's JSON definition) — recognizing this is the kind of "know the platform's internals, not just its happy path" depth interviewers probe for.

---

## 8. SUBTOPIC 8 — Passing Parameters into Notebooks

### 8.1 WHAT
"Passing parameters" means making your notebook's behavior **driven by values ADF supplies at runtime** — rather than hard-coded strings inside the notebook — using ADF's **Base parameters** field (Notebook activity) or **Job parameters** field (Job activity, subtopic 7), which map to `dbutils.widgets.get(...)` calls inside the notebook. Crucially, these values can themselves be **ADF dynamic content expressions** — referencing pipeline parameters, trigger metadata, prior-activity outputs, or system variables — not just static text.

### 8.2 WHY
Hard-coded notebooks can only ever process one specific date/path/environment — completely unusable in production, where the same notebook must run daily against a *different* date's data, and must behave differently in dev/test/prod without you hand-editing notebook cells before every promotion. Parameterization is what turns "a notebook I wrote for today" into "a reusable, promotable pipeline component" — this is the same principle you already learned with ADF pipeline parameters in earlier modules (A-series), now extended across the ADF↔Databricks boundary.

### 8.3 WHERE ELSE
- Identical concept to **environment variables** in any CI/CD pipeline, or **Airflow's Jinja templating** (`{{ ds }}` for execution date) — "don't hard-code what changes per run" is a universal engineering principle, and Databricks widgets + ADF base parameters is simply this platform's specific mechanism for it.

### 8.4 HOW — Step by step, making Part 2's example fully dynamic

**Step 1 — Confirm/extend pipeline-level parameters on `PL_I4_land_raw_orders`:**
1. Open the pipeline → canvas background (not an activity) → **Parameters** tab.
2. Ensure `p_batch_date` (string) exists from Part 1. Add two more: `p_raw_container_path` (string, default `abfss://raw@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/`) and `p_bronze_container_path` (string, default `abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/`).

**Step 2 — Rewire the Notebook activity's Base parameters to be fully dynamic:**
1. Select `DBX_bronze_load_orders` → **Settings** tab → **Base parameters**.
2. Set each value using the **Add dynamic content** (lightning-bolt icon) editor:
   - `batch_date` → `@pipeline().parameters.p_batch_date`
   - `raw_path` → `@pipeline().parameters.p_raw_container_path`
   - `bronze_path` → `@pipeline().parameters.p_bronze_container_path`
3. Optionally add a fourth parameter your notebook doesn't use yet but production notebooks commonly do: `pipeline_run_id` → `@pipeline().RunId` (system variable) — this lets your notebook write its own `_pipeline_run_id` metadata column, making every Bronze row traceable back to the exact ADF run that produced it — a genuinely valuable production audit pattern, not busywork.
4. Update the notebook's Cell 1 to also read and use `pipeline_run_id`:
```python
dbutils.widgets.text("pipeline_run_id", "manual-run")
pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
# ... and in Cell 2, add: .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
```
5. **Publish**, then trigger the pipeline (via **Trigger now**, not Debug, so you can pass a real `p_batch_date` value at invocation time through the "Pipeline run" dialog) with `p_batch_date` = `2026-01-06` to process the *second* day's data from your sample CSV set.

### 8.5 EDGE CASES & GOTCHAS
- **Mistake:** passing a **complex object** (JSON array/dictionary) as a base parameter value expecting the notebook widget to receive it as a native Python object — widgets only ever receive **strings**. If you need structured data inside the notebook, pass a JSON *string* and `json.loads()` it inside the notebook yourself.
- **Gotcha:** **widget name mismatches fail silently in a confusing way** — if ADF sends a base parameter named `batchdate` (no underscore) but the notebook's widget is named `batch_date`, ADF does **not** error at pipeline-authoring time; the notebook's `dbutils.widgets.get("batch_date")` will simply throw a runtime `InputWidgetNotDefined` exception when the notebook executes, which then surfaces in ADF as a generic "activity failed" — always double check exact string matches, they are case- and underscore-sensitive.
- **Interview question:** *"Your notebook needs today's date, but the pipeline runs on a schedule at midnight UTC — should the notebook call `datetime.now()` itself, or should ADF pass the date as a parameter?"* Correct production answer: **ADF should pass it**, typically via `@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')` or a scheduling window's logical date — never let the notebook compute "now" itself, because that breaks **reprocessing/backfills** (if you rerun a pipeline for a past date, a notebook calling `datetime.now()` would process the wrong date's logic entirely, while a parameter-driven notebook correctly reprocesses whatever date you tell it to).

---

## 9. SUBTOPIC 9 — Orchestrating Auto Loader Ingestion via an ADF-Triggered Notebook

### 9.1 WHAT
**Auto Loader** is a Databricks-native, incremental file-ingestion feature (`spark.readStream.format("cloudFiles")`) that automatically detects **new files only** as they arrive in a cloud storage path — using either directory listing or (at scale) cloud-native file-notification services — and processes them exactly once via its own managed checkpoint state, without you writing manual "which files have I already seen" bookkeeping logic. "Orchestrating Auto Loader via an ADF-triggered notebook" means: the notebook itself contains an Auto Loader stream (usually run in **`Trigger.AvailableNow`** or `trigger(once=True)` micro-batch mode, *not* an always-on streaming job), and ADF's only job is to **start that notebook on a schedule** and wait for the micro-batch to finish.

### 9.2 WHY
Compare this to subtopic 3's Bronze pattern, which does a **full re-read** of a known file path every time (fine for a toy CSV, wasteful and eventually incorrect at scale — e.g., if the same landing folder accumulates thousands of historical files, a naive `spark.read.csv(folder)` re-reads *all* of them every run). Auto Loader solves the two hardest problems in incremental ingestion — "which files are new" and "exactly-once processing even if the job crashes mid-run and gets retried" — using Databricks' own scalable, checkpoint-backed state, which would be genuinely hard and risky to hand-roll yourself in ADF alone (ADF has no native "seen files" state store suited to this). Combining Auto Loader (Databricks' strength: scalable incremental file state) with ADF (its strength: scheduling/orchestration) instead of picking one tool to do both is the textbook "use each layer for what it's best at" argument that this whole module has been building toward.

### 9.3 WHERE ELSE
- Same incremental-file-detection problem is solved by **AWS DMS/Glue bookmarks**, **Snowpipe** (Snowflake's auto-ingest), and traditional **watermark-column CDC patterns** in classic ETL — Auto Loader is Databricks' specific, most scalable answer to a universal ingestion problem.
- The **`Trigger.AvailableNow`** micro-batch pattern you're using here is the same underlying mechanism Databricks recommends for **any "batch-ify a streaming source" scenario**, including reading from Kafka/Event Hubs in scheduled batches instead of always-on streaming, when you want ADF-style scheduled control rather than a permanently running cluster.

### 9.4 HOW — Step by step

**Step 1 — Create the Auto Loader notebook:**
1. Databricks → new notebook `nb_i4_autoloader_bronze_orders`, attach to `cl-i4-interactive` (start it — active development).
2. Code:

```python
dbutils.widgets.text("source_path", "abfss://raw@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")
dbutils.widgets.text("bronze_path", "abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders_autoloader/")
dbutils.widgets.text("checkpoint_path", "abfss://bronze@stadflearningdev.dfs.core.windows.net/_checkpoints/I4-medallion-orchestration/orders_autoloader/")

source_path = dbutils.widgets.get("source_path")
bronze_path = dbutils.widgets.get("bronze_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")

df_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", checkpoint_path + "_schema")
    .option("header", "true")
    .load(source_path)
)

from pyspark.sql import functions as F
df_stream_bronze = (
    df_stream
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

query = (
    df_stream_bronze.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)   # process everything currently available, then STOP (not always-on)
    .start(bronze_path)
)

query.awaitTermination()   # blocks the notebook cell until this micro-batch finishes, so ADF sees a clean finish
print(f"Auto Loader batch complete. Processed files are now checkpointed at {checkpoint_path}.")
dbutils.notebook.exit('{"status":"success"}')
```

3. Run once manually — first run picks up `orders_raw.csv` under `raw/.../orders/` recursively. Confirm the Bronze Delta table now exists at `orders_autoloader/`.
4. Run the **same notebook a second time** without adding any new files — confirm the streaming query finds **zero new files** and completes almost instantly. This is the exact behavior that proves Auto Loader's checkpointing is working (compare this to subtopic 3's plain `spark.read.csv`, which would re-read and re-append the same file every single time if run twice — a real duplicate-data bug you're now avoiding).
5. Stop `cl-i4-interactive`.

**Step 2 — Schedule it from ADF exactly like subtopic 5's notebook activity:**
1. New pipeline `PL_I4_autoloader_bronze_orders` → **Databricks Notebook** activity → linked service `LS_Databricks_dbwAdfLearningDev` (job cluster — this is meant to run unattended, so job cluster is correct here, not interactive).
2. Notebook path: `/Users/<your-email>/nb_i4_autoloader_bronze_orders`. Base parameters: pass `source_path`, `bronze_path`, `checkpoint_path` exactly as literals or pipeline-parameter references (subtopic 8 technique).
3. **Publish**, **Trigger now**. Because `trigger(availableNow=True)` guarantees the streaming query **terminates** once it drains available files, this is safe to run on a normal ADF schedule trigger (e.g., every 15 minutes) — it will *not* leave a cluster running an infinite stream, which is the #1 misconception beginners have about "isn't Auto Loader a streaming job that never stops?"

### 9.5 EDGE CASES & GOTCHAS
- **Mistake:** using `.trigger(processingTime="10 seconds")` (or no trigger option at all, which defaults to continuous micro-batching) instead of `availableNow=True`/`once=True`. That configuration makes the notebook **never finish on its own** — the ADF activity would then run "forever," never reporting success, and the underlying job cluster would run (and bill) indefinitely until manually killed. This is one of the most expensive mistakes possible in this entire module — always confirm your trigger type before letting ADF schedule an Auto Loader notebook unattended.
- **Gotcha:** **schema drift.** If a future file adds a new column (say `discount_code`), Auto Loader's schema inference (aided by `cloudFiles.schemaLocation`) will detect it and, depending on `cloudFiles.schemaEvolutionMode`, either merge it automatically, or — in the default/`"addNewColumns"` mode — **fail the current micro-batch once, then succeed on retry** with the new column added to the target schema. An ADF alert firing on this "first failure" is actually Auto Loader working as designed, not a bug; know this so you don't chase a phantom incident.
- **Interview question:** *"Why is `checkpointLocation` arguably the single most important line in this notebook?"* Correct answer: it's the **only** thing giving Auto Loader (and Spark Structured Streaming generally) exactly-once, resumable state — delete or change that path and Auto Loader has no memory of what it already processed, silently reprocessing everything from scratch (or, worse, if pointed at a *different* checkpoint accidentally, processing the same files into two separate Bronze tables without any error at all).

---

**End of Part 3.** Continue to **Part 4** for: chaining Bronze→Silver→Gold via Execute Pipeline dependencies, the full end-to-end medallion pipeline with data-quality gates, orchestrating a Lakeflow Declarative Pipeline (DLT) run from ADF, module cleanup, git export, and the full Mastery Check.

### Module I4 Progress Tracker (after Part 3)

| # | Subtopic | Status |
|---|---|---|
| 1–6 | (Parts 1–2) | ✅ Done |
| 7 | Triggering a Databricks Job/Workflow from ADF | ✅ Done |
| 8 | Passing parameters into notebooks | ✅ Done |
| 9 | Orchestrating Auto Loader via ADF-triggered notebook | ✅ Done |
| 10 | Chaining Bronze→Silver→Gold via Execute Pipeline | ⬜ Not started |
| 11 | End-to-end medallion pipeline with DQ gates | ⬜ Not started |
| 12 | Orchestrating a Lakeflow Declarative Pipeline (DLT) run | ⬜ Not started |

**Continuation instruction to paste back:** *"Continue Module I4, Part 4 of 4 (final) — cover subtopics 10–12 (Execute Pipeline chaining, end-to-end medallion pipeline with DQ gates, Lakeflow/DLT orchestration), plus module cleanup steps, git export/PR steps, and the full Mastery Check."*
