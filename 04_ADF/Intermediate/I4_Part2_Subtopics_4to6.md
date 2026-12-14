# Module I4 — Medallion Architecture Orchestration with ADF & Databricks
## Part 2 of 4 — Subtopics 4–6

*(Continuing directly from Part 1. Resources already provisioned: `dbw-adf-learning-dev` workspace, `cl-i4-interactive` cluster (terminated), containers `raw/bronze/silver/gold`, file `orders_raw.csv` landed, pipeline `PL_I4_land_raw_orders` shaped.)*

---

## 4. SUBTOPIC 4 — Databricks Linked Service (Interactive Cluster vs Job Cluster vs SQL Warehouse)

### 4.1 WHAT
The **Azure Databricks linked service** is ADF's connection object to your Databricks workspace — it stores the workspace URL, the authentication method, and (critically) the **compute strategy**: which cluster ADF should use, or create, to actually run the notebook/job. ADF gives you three compute strategy choices when configuring this linked service:

- **New job cluster** — ADF asks Databricks to spin up a brand-new, ephemeral cluster for this run only, using a cluster spec you define inside the linked service (node type, workers, autoscale, runtime version). Terminates automatically when the activity finishes.
- **Existing interactive cluster** (a.k.a. "All-Purpose cluster") — ADF attaches to a cluster you already created and manage yourself in the Databricks UI. It stays running independent of the ADF pipeline's lifecycle.
- **Instance pool** (an optional refinement of either of the above) — ADF pulls pre-warmed VM instances from a pool to reduce the 5–8 minute cold-start time of a brand-new job cluster.

There is **no direct "SQL warehouse" option** inside the standard Azure Databricks linked service's Notebook/Jar/Python activity path — SQL warehouses are a *separate* compute type meant for SQL query workloads (dashboards, BI), and connecting ADF to one requires either the dedicated **Azure Databricks Delta Lake** linked service (which only supports pointing at an **interactive** cluster, not a SQL warehouse, despite the name) or a **Self-Hosted Integration Runtime + ODBC linked service** with the Databricks ODBC driver installed, if you specifically need ADF to run SQL against a SQL warehouse endpoint.

### 4.2 WHY
This three-way choice is one of the most consequential **cost vs. performance** decisions in the entire ADF+Databricks pattern, and it's a near-guaranteed interview topic:

- **Job cluster** is the default for **production scheduled pipelines** because it guarantees a clean, isolated environment per run (no state leakage between runs, no "works on my cluster" drift) and — crucially — **you are not billed a single DBU-second when no pipeline is running**, because the cluster doesn't exist until triggered. The cost is a **5–8 minute cold-start tax** on every single run.
- **Existing interactive cluster** is used for **development/debugging** (you, right now, in this course) and for **latency-sensitive orchestration** (e.g., a chain of 10 small notebooks that each take 30 seconds — paying the 5–8 minute cold start *ten times* would be absurd; you attach once to a warm cluster instead). The cost risk: if you forget to auto-terminate it, you're billed for idle time indefinitely.
- **SQL warehouse** exists for a fundamentally different workload shape (interactive/BI SQL, not notebook orchestration) — recognizing *why* ADF's Databricks linked service doesn't cleanly support it is itself the interview-worthy insight: SQL warehouses run the **Photon/SQL engine**, not general-purpose Spark notebooks, so plugging one into a "run this Python notebook" activity is a category mismatch, not just a missing checkbox.

### 4.3 WHERE ELSE
- The **same job-cluster-vs-warm-cluster cost trade-off** appears in AWS Glue (Glue jobs = ephemeral, similar to job clusters) vs. EMR persistent clusters, and in Snowflake's virtual warehouses (auto-suspend vs. always-on).
- **Instance pools** are conceptually identical to **Azure VM Scale Set warm pools** or **AWS Fargate provisioned concurrency** — pre-warming compute to hide cold-start latency is a universal cloud pattern, not Databricks-specific.

### 4.4 HOW — Step by step in ADF Studio

**Step 1 — Generate a Databricks Personal Access Token (dev-simple auth):**
1. In the Databricks workspace UI → top-right user icon → **Settings** → **Developer** → **Access tokens** → **Manage** → **Generate new token**.
2. Comment: `adf-linked-service-i4`. Lifetime: **30 days** (short-lived is a best practice even in dev). Copy the token now — it's shown only once.

> Production note: in a real environment you would use **Managed Identity** (Azure AD passthrough) instead of a PAT, avoiding a secret entirely. PATs are used here to keep the first pass simple; if your roadmap has a later security-hardening module, that's where you'd swap this out.

**Step 2 — Create the linked service `LS_Databricks_dbwAdfLearningDev`:**
1. ADF Studio → **Manage** → **Linked services** → **+ New** → search **Azure Databricks** → Continue.
2. Name: `LS_Databricks_dbwAdfLearningDev`.
3. **Databricks workspace**: select `dbw-adf-learning-dev` from the "select the workspace" picker — this auto-populates the workspace URL.
4. **Authentication type**: **Access Token** → paste the PAT from Step 1.
5. **Choose cluster** — this is the field with your three (really two, for this linked service type) options:
   - Select **New job cluster** for now (this becomes the linked service used by your *production-style* Bronze/Silver/Gold pipeline in Parts 3–4).
   - Cluster version: latest **LTS** (matches the interactive cluster you already made).
   - Node type: **Standard_DS3_v2**.
   - Workers: **0** (single-node — fixed, not autoscaling, to keep cost predictable for practice).
   - Python version: **3**.
6. **Test connection** → should succeed. **Create**.

**Step 3 — Create a second linked service for interactive-cluster development, `LS_Databricks_Interactive_Dev`:**
1. Repeat Step 2, but at "Choose cluster" select **Existing interactive cluster**.
2. Cluster picker: select `cl-i4-interactive` (the one you created in Part 1's setup — start it first from the Databricks UI if it shows as terminated; picking a terminated cluster here is allowed, ADF will auto-*start* it, but *starting* still takes 3–5 minutes and is billable the moment it starts).
3. Name it clearly so you never confuse it with the job-cluster version — the naming convention `LS_Databricks_Interactive_Dev` vs `LS_Databricks_dbwAdfLearningDev` (job cluster) makes the distinction visible in the Manage tab list.

### 4.5 EDGE CASES & GOTCHAS
- **Common mistake:** using the **interactive cluster** linked service for a *scheduled production* pipeline "because it's faster." This silently creates an always-on billable resource that nobody remembers to stop — one of the single most common sources of Databricks bill shock in real teams.
- **Gotcha:** if you select **New job cluster** but reference **third-party/custom Python libraries** your notebook needs (e.g., `great_expectations`, `prophet`), a brand-new job cluster boots with **no libraries pre-installed** — you must either attach a **cluster policy with init scripts**, use **cluster libraries pinned in the linked service's cluster spec** (Advanced → Libraries), or switch to an existing cluster that already has them installed. This exact failure (`ModuleNotFoundError`) is one of the most common real-world ADF+Databricks support tickets.
- **Gotcha:** the Databricks linked service's cluster configuration fields (node type, worker count) are **only used if you pick "New job cluster."** If you pick "Existing interactive cluster," those fields are grayed out/irrelevant — the linked service is retained for compatibility but not used to configure compute at all in that mode (this is a documented Databricks/Microsoft behavior worth knowing precisely because it trips people up when they change modes and don't understand why their node-type edit "did nothing").
- **Interview question:** *"Your Bronze, Silver, and Gold notebook activities each use a fresh New Job Cluster. What's the visible cost/time impact, and how would you fix it if it becomes a bottleneck?"* Correct answer: you pay the ~5–8 minute cold-start **three separate times** in one pipeline run. Fix: either point all three activities at **one shared "New Job Cluster" definition reused across activities within the same pipeline run** (ADF supports this by referencing the same linked service across multiple activities — Databricks recognizes and reuses the cluster if activities are chained tightly enough in some configurations) or move to an **instance pool** to cut cold-start time, or consolidate the three notebooks into a single multi-task **Databricks Workflow/Job** triggered once from ADF (this is exactly what subtopic 7 teaches).

---

## 5. SUBTOPIC 5 — Databricks Notebook Activity

### 5.1 WHAT
The **Databricks Notebook activity** is an ADF pipeline activity that tells a chosen linked service (subtopic 4) to execute a specific notebook (identified by its workspace path) on the specified cluster, optionally passing **base parameters**, and reports success/failure back to ADF based on the notebook's exit status.

### 5.2 WHAT
*(structure continues — WHY below)*

### 5.3 WHY
This is the **single most common way** real teams wire ADF to Databricks for transformation logic, because it keeps the transformation code (PySpark/SQL) inside Databricks — where data engineers already work, version-control it, and unit test it — while letting ADF remain the thin orchestration shell. It avoids two anti-patterns: (a) writing complex transformation logic *inside ADF Mapping Data Flows* (harder to unit test, harder to code-review, no notebook-native Spark UI for debugging), and (b) writing orchestration/scheduling logic *inside the notebook itself* (couples business logic to scheduling logic, makes the notebook impossible to run standalone for debugging).

### 5.4 WHERE ELSE
- Identical concept to **Synapse Pipelines' Notebook activity** (same underlying mechanism, different portal).
- Conceptually the same as **Airflow's `DatabricksSubmitRunOperator`** or **`NotebookTask`** in a Lakeflow Job — different orchestrator, same "point at a notebook path, pass parameters, wait for completion" contract.

### 5.5 HOW — Step by step

**Step 1 — Create the Bronze-load notebook in Databricks:**
1. Databricks workspace → **Workspace** (left nav) → your user folder → **Create** → **Notebook**.
2. Name: `nb_i4_bronze_load_orders`. Default language: **Python**.
3. Attach to `cl-i4-interactive` (start the cluster if terminated — you're actively developing now, so this cost is expected and short-lived).
4. Paste this code (this satisfies subtopic 3's Bronze pattern *and* sets up the parameter widgets subtopic 8 will use):

```python
# Cell 1 — parameter widgets (defaults let you run this cell interactively too)
dbutils.widgets.text("batch_date", "2026-01-05")
dbutils.widgets.text("raw_path", "abfss://raw@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")
dbutils.widgets.text("bronze_path", "abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")

batch_date = dbutils.widgets.get("batch_date")
raw_path = dbutils.widgets.get("raw_path")
bronze_path = dbutils.widgets.get("bronze_path")

# Cell 2 — read raw CSV, stamp metadata columns, write Delta (append, Bronze convention)
from pyspark.sql import functions as F

df_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{raw_path}{batch_date.replace('-', '/')}/orders_raw.csv")
)

df_bronze = (
    df_raw
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_batch_id", F.lit(batch_date))
)

(
    df_bronze.write
    .format("delta")
    .mode("append")
    .partitionBy("order_date")
    .save(bronze_path)
)

row_count = df_bronze.count()
print(f"Bronze load complete for batch {batch_date}: {row_count} rows written.")

# Cell 3 — exit value ADF can read back (see subtopic 8 for how ADF consumes this)
dbutils.notebook.exit(f'{{"status":"success","rows_written":{row_count},"batch_date":"{batch_date}"}}')
```

5. Run the notebook manually once (Run All) attached to the interactive cluster to confirm it works before wiring ADF to it — debugging inside ADF's activity monitor is slower than debugging directly in the notebook.
6. **Stop/terminate `cl-i4-interactive`** in the Databricks UI once confirmed working (cost control).

**Step 2 — Wire the Databricks Notebook activity into your ADF pipeline:**
1. Back in `PL_I4_land_raw_orders`, delete the placeholder Wait activity from Part 1.
2. Drag a **Databricks Notebook** activity (found under the "Databricks" activity category in the Activities pane) onto the canvas. Name: `DBX_bronze_load_orders`. Connect it from `CP_land_to_bronze_staging`'s **Success** output.
3. **Azure Databricks** tab: select linked service `LS_Databricks_dbwAdfLearningDev` (job cluster — this is now your "production-style" pipeline).
4. **Settings** tab → **Notebook path**: browse and select `/Users/<your-email>/nb_i4_bronze_load_orders`.
5. **Base parameters**: add `batch_date` = `@pipeline().parameters.p_batch_date`, `raw_path` and `bronze_path` as literal strings matching what you hard-coded in the notebook widgets (you'll make these fully dynamic in subtopic 8).
6. **Publish all**.
7. **Debug** the pipeline (⚠️ cost warning: this boots a brand-new job cluster, expect 5–8 minutes before the notebook even starts executing).

### 5.6 EDGE CASES & GOTCHAS
- **Mistake:** forgetting `dbutils.notebook.exit(...)` — without it, ADF only knows the notebook *ran without throwing an exception*, not any structured result. Downstream activities that need the row count or a custom status (like your Silver DQ gate in subtopic 11) have nothing to read.
- **Gotcha:** **notebook path is workspace-relative and environment-specific.** If you promote this pipeline from dev to a test/prod Databricks workspace via your git branch → PR → main flow, the notebook path string in the ADF activity does **not** automatically follow — you must parameterize it (global parameter or pipeline parameter) or your promoted pipeline will point at a path that doesn't exist in the new workspace.
- **Interview question:** *"Your Notebook activity succeeded in ADF's monitor, but the Databricks job run itself shows a Python exception in one of the middle cells before the exit() call. Why did ADF report success?"* — trick scenario testers use to check you understand: this generally **should not** happen if the exception truly propagated (an unhandled exception in a cell fails the whole notebook run, and ADF *would* report failure) — the real gotcha behind this question is usually that the exception was **caught and swallowed** by a `try/except` in the notebook that didn't re-raise, so the notebook completed "successfully" from Databricks' perspective even though a step logically failed. Lesson: never silently catch exceptions in production notebook code without explicitly failing the notebook (`dbutils.notebook.exit` with a status Databricks/ADF's failure condition can check, or re-raising).

---

## 6. SUBTOPIC 6 — Databricks Jar / Python Activity

### 6.1 WHAT
Beyond the Notebook activity, ADF offers two sibling activities for running **compiled/packaged code** instead of a notebook:
- **Databricks Jar activity** — runs a specific class's `main()` method inside a `.jar` file you've already uploaded to DBFS or a cloud storage location Databricks can reach.
- **Databricks Python activity** — runs a standalone `.py` script (not a notebook — no cell structure, no `dbutils.notebook.exit`) uploaded to DBFS/cloud storage, executed via `spark-submit` semantics.

### 6.2 WHY
Notebooks are great for iterative development but are not always how **production Spark applications are packaged** — many enterprise data engineering teams build their transformation logic as proper **Python packages** (with `setup.py`/`pyproject.toml`, unit tests via `pytest`, CI-built wheels) or **Scala/Java JARs**, for the same software-engineering reasons any team prefers packaged, testable, versioned code over notebook cells: dependency management, code review diffs that aren't notebook JSON noise, and the ability to run the exact same code outside Databricks (e.g., in a local test harness) for fast unit tests. The Jar/Python activities exist so ADF can orchestrate *that* style of Spark codebase, not just notebooks.

### 6.3 WHERE ELSE
- This mirrors the general pattern of **"script/binary orchestration"** you'll see across every orchestrator: Airflow's `BashOperator`/`PythonOperator` calling a packaged script, AWS Step Functions invoking a Lambda built from a packaged deployment artifact, Azure Batch running a containerized job. The underlying principle — "orchestrator triggers a versioned artifact, not ad-hoc inline code" — is universal in mature data platforms.

### 6.4 HOW — Step by step (Python activity, since your team's stack in this course is Python/PySpark)

**Step 1 — Convert the Bronze notebook logic into a standalone script:**
1. On your local machine (or Databricks Repos, if connected to git), create `bronze_load_orders.py`:

```python
import sys
from pyspark.sql import SparkSession, functions as F

def main():
    # Databricks Python activity passes CLI-style args, not widgets
    args = dict(arg.split("=", 1) for arg in sys.argv[1:])
    batch_date = args.get("batch_date", "2026-01-05")
    raw_path = args["raw_path"]
    bronze_path = args["bronze_path"]

    spark = SparkSession.builder.getOrCreate()

    df_raw = (
        spark.read.option("header", "true").option("inferSchema", "true")
        .csv(f"{raw_path}{batch_date.replace('-', '/')}/orders_raw.csv")
    )
    df_bronze = (
        df_raw
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_date))
    )
    (df_bronze.write.format("delta").mode("append")
        .partitionBy("order_date").save(bronze_path))

    print(f"Bronze load complete for batch {batch_date}: {df_bronze.count()} rows.")

if __name__ == "__main__":
    main()
```

2. Upload it to DBFS: Databricks UI → **Catalog** (or **Data** in older UI) → **DBFS** → **Upload** → target path `dbfs:/FileStore/i4/scripts/bronze_load_orders.py`. (If DBFS root browsing is disabled by your workspace's Unity Catalog settings, use `databricks fs cp` via the Databricks CLI instead — install with `pip install databricks-cli`, configure with your PAT, then `databricks fs cp bronze_load_orders.py dbfs:/FileStore/i4/scripts/`.)

**Step 2 — Add a Databricks Python activity in ADF (build alongside, not replacing, `DBX_bronze_load_orders` — name it `DBXPY_bronze_load_orders_alt` so you can compare both approaches side by side for this learning exercise):**
1. Drag **Databricks Python** activity onto the canvas (do **not** connect it into the live pipeline flow yet — leave it disconnected so Debug-running the main pipeline doesn't also run this cost-incurring duplicate).
2. **Azure Databricks** tab: `LS_Databricks_dbwAdfLearningDev`.
3. **Settings** tab: **Python file** = `dbfs:/FileStore/i4/scripts/bronze_load_orders.py`. **Parameters**: add as a list of strings: `batch_date=2026-01-05`, `raw_path=abfss://raw@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/`, `bronze_path=abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/`.
4. **Publish**. You can **Debug** this single disconnected activity by right-clicking it → **Debug Until** to test it in isolation without running the whole pipeline (saves cost vs. running everything).

### 6.5 EDGE CASES & GOTCHAS
- **Mistake:** assuming Python activity parameters work like notebook `dbutils.widgets` — they don't. Python activity parameters arrive as **raw command-line arguments** (`sys.argv`), so your script must parse them itself (as shown above), unlike the Notebook activity where ADF's base parameters map directly to named widgets.
- **Gotcha:** the **Jar activity requires the JAR's main class name** to be specified exactly (fully qualified, e.g., `com.company.i4.BronzeLoader`) — a common failure is a JAR that works fine when run manually via `spark-submit` locally but fails from ADF because the main class string has a typo or the JAR wasn't actually uploaded to a location the linked service's cluster can read (DBFS vs. a mounted ADLS path have different access nuances).
- **Interview question:** *"When would you choose the Jar activity over the Python activity, given your team is primarily a Python shop?"* Correct answer: almost never, *unless* a specific library or performance-critical component is written in Scala/Java for reasons unrelated to ADF (e.g., a custom high-performance UDF, or a shared internal Scala transformation library the whole org already maintains) — you wouldn't rewrite that in Python just to use the "matching" activity type; ADF's activity choice should follow your codebase's actual language, not the other way around.
- **Limit to know:** unlike the Notebook activity, neither Jar nor Python activities have a clean equivalent to `dbutils.notebook.exit()` for returning structured JSON output back to ADF — your only "return value" channel is the process exit code (success/failure) and whatever you write to stdout/logs or to a location ADF reads separately (e.g., write a small status file to ADLS that a subsequent Get Metadata/Lookup activity reads). This is a real architectural constraint, not an oversight — plan around it if downstream steps need structured output from a Jar/Python-based transformation.

---

**End of Part 2.** Continue to **Part 3** for: triggering a Databricks Job/Workflow from ADF, passing parameters into notebooks (full dynamic-content treatment), and orchestrating Auto Loader via an ADF-triggered notebook.

### Module I4 Progress Tracker (after Part 2)

| # | Subtopic | Status |
|---|---|---|
| 1–3 | (Part 1) | ✅ Done |
| 4 | Databricks linked service (interactive/job/SQL warehouse) | ✅ Done |
| 5 | Databricks Notebook activity | ✅ Done |
| 6 | Databricks Jar/Python activity | ✅ Done |
| 7 | Triggering a Databricks Job/Workflow from ADF | ⬜ Not started |
| 8 | Passing parameters into notebooks | ⬜ Not started |
| 9 | Orchestrating Auto Loader via ADF-triggered notebook | ⬜ Not started |
| 10 | Chaining Bronze→Silver→Gold via Execute Pipeline | ⬜ Not started |
| 11 | End-to-end medallion pipeline with DQ gates | ⬜ Not started |
| 12 | Orchestrating a Lakeflow Declarative Pipeline (DLT) run | ⬜ Not started |

**Continuation instruction to paste back:** *"Continue Module I4, Part 3 of 4 — cover subtopics 7–9 (triggering a Databricks Job/Workflow, passing parameters into notebooks, orchestrating Auto Loader) with the same depth and structure."*
