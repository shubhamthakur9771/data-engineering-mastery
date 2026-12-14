# D6 — Lakeflow Jobs / Workflows Orchestration
**Databricks Certified Data Engineer Professional — "Working with Lakeflow Jobs" (16% of exam)**

> Note on naming: Databricks rebranded "Jobs" as **Lakeflow Jobs** in 2024–2025. The UI tab is now called **Jobs & Pipelines**, and what used to be called a "Job" is now officially a **Lakeflow Job**. Under the hood, the REST API, CLI (`databricks jobs ...`), and Terraform resource (`databricks_job`) still use the word **"jobs"**, and the exam (older Associate/Professional syllabus text) still says "Jobs" in most places. This doc uses **Job** and **Lakeflow Job** interchangeably, exactly as Databricks docs do.

---

## 0. Before you start — orientation for you specifically

You already know:
- **PySpark** (DataFrame API, transformations, running locally via Jupyter)
- **Azure Data Factory (ADF)**: Pipelines, Activities, Triggers, Linked Services, Integration Runtimes

Lakeflow Jobs is Databricks' equivalent of "ADF Pipelines," so throughout this doc I'll map every Databricks concept to its ADF equivalent to speed up your learning. Quick cheat-sheet (memorize this table — it removes 50% of the "what even is this" confusion):

| ADF concept | Databricks Lakeflow Jobs concept |
|---|---|
| Pipeline | **Job** |
| Activity | **Task** |
| Activity dependency (Success/Failure/Completion/Skipped) | **Task dependency (`depends_on`)** with run-if condition |
| Trigger (Schedule / Tumbling Window / Event / Storage Event) | **Trigger (Scheduled/cron, File arrival, Continuous)** |
| Integration Runtime (Azure IR / Self-hosted IR) | **Job cluster / All-purpose cluster / SQL Warehouse / Serverless compute** |
| Pipeline parameters | **Job parameters** |
| Global parameters | **Job parameters passed at workspace level via widgets/defaults** |
| Activity output referenced by `@activity('name').output` | **Task values (`dbutils.jobs.taskValues`)** |
| If Condition / Switch activity | **Condition (If/else) task / `run_if` on tasks** |
| ForEach / Until activity | **`for_each_task` (loop task, GA)** |
| Web/Webhook activity, alert action group | **Notifications (email/webhook), System destinations** |
| Pipeline run history & "Rerun from activity" | **Job run history & "Repair run"** |
| ADF Monitor tab | **Jobs → Job runs tab / Run details Gantt view** |

### What you have available to practice on
- **Databricks Free Edition** — this is the modern free tier (replaced "Community Edition"). It gives you a real workspace with Jobs UI, serverless compute for jobs/notebooks, Unity Catalog, and Delta Lake. **Almost everything in D6 works fully on Free Edition** because job orchestration is a control-plane feature, not a compute-tier-gated feature. I'll flag the few things that are limited (mainly: no classic all-purpose/job clusters with custom VM types since Free Edition uses serverless-only compute, and some enterprise-only trigger/notification integrations).
- **Local PySpark + Jupyter** — this **cannot** replicate the Jobs *orchestration engine* itself (there's no local "Databricks Jobs scheduler"). What it *can* do is let you understand and rehearse the **logic** each task type would run (e.g., write the actual PySpark transformation that a "notebook task" would execute) before you wire it into a Job. I'll note where this substitution applies.

---

## 1. Jobs UI

### WHAT
The Jobs UI lives under **Workflows → Jobs & Pipelines → Jobs** (left sidebar) in the Databricks workspace. It is the visual designer + monitor for orchestration, structured as:
- **Jobs list page**: every job in the workspace (or "owned by me" / shared), with columns for name, schedule, last run status, next run time, owner.
- **Job details page**, with tabs:
  - **Tasks** tab — the DAG canvas where you add/wire tasks (drag boxes, draw dependency arrows).
  - **Runs** tab — history of every run (scheduled, manual, API-triggered, repaired) with duration, status, trigger type.
  - **Job details** side panel — schedule/trigger, cluster settings, parameters, permissions, tags, email/webhook notifications, "Edit job" JSON view.
- **Job run details page** (click into a specific run): a **Gantt-style DAG view** showing each task's box colored by status (Running=blue, Succeeded=green, Failed=red, Skipped=gray, Pending=white), with start/end time, duration bar, and clickable task boxes that open logs/output/notebook results for that specific task run.

### WHY
Before Jobs existed, the only way to run something on a schedule was an external cron job hitting the REST API, or running a notebook manually. Jobs UI gives Databricks:
1. A **single pane of glass** for all pipeline-like orchestration (replaces needing Airflow for simple-to-medium DAGs).
2. **Compute-cost governance** — because a job can spin up its own ephemeral cluster and tear it down, instead of leaving an interactive cluster running (which is the #1 cost blowout in Databricks shops).
3. **Auditability** — every run is logged with exact parameters, cluster config, and code version used.

### WHERE ELSE
- The same DAG you build in the UI is fully representable as **JSON** (visible via "Edit as JSON" / `GET /api/2.2/jobs/get`) and as **Terraform** (`databricks_job` resource) — this matters for CI/CD (Databricks Asset Bundles / DABs use YAML that compiles to this same JSON).
- **Lakeflow Pipelines** (formerly Delta Live Tables / DLT) are a *task type inside* a Job, not a competitor to Jobs — a common exam trap.
- **Databricks CLI**: `databricks jobs create/run-now/list/get` mirrors everything the UI does.

### EDGE CASES
- A job with **zero tasks** cannot be created/saved — at least one task is mandatory.
- Deleting a job **does not** delete its run history immediately in the UI list, but historical run data is eventually not retrievable via UI beyond a retention window (60 days by default for job run history in most workspaces) — for anything you need long-term, log run metadata externally (e.g., write to a Delta "audit" table from within the job).
- Renaming a job **does not** change its `job_id` — any external system (ADF Web Activity calling Databricks, or CI/CD) referencing the job by ID is unaffected, but references by name will need updates.
- Job UI shows **only jobs you have at least "Can View" permission on** — this is a common confusion when a teammate says "I don't see the job you built." Permissions must be explicitly shared (Jobs use ACLs: Can View / Can Manage Run / Can Manage / Is Owner).

---

## 2. Task Types

Every task in a Lakeflow Job is one "box" in the DAG. The **Type** dropdown when adding a task offers:

### 2.1 Notebook task
**WHAT**: Runs a Databricks notebook (`.py`, `.sql`, `.scala`, `.r` source stored as notebook, or a Git-linked notebook file) on the assigned compute. You pick the notebook path, optionally pass **base parameters** (key-value pairs surfaced as widgets inside the notebook via `dbutils.widgets.get()`).

**WHY**: This is the single most common task type — it's the direct equivalent of "run my PySpark script." Because notebooks support mixed languages per cell (`%sql`, `%python`, `%md`), it's the most flexible task type for data engineering logic: read source → transform with PySpark → write to Delta table.

**WHERE ELSE**: You already do this locally in Jupyter without parameters/scheduling — a notebook task is exactly your Jupyter notebook's logic, minus the manual "Run All" click, plus `dbutils.widgets` for parameter injection instead of hardcoding variables in a cell.

**EDGE CASES**:
- If the notebook has an interactive `display()` at the end with no error, the task is marked Succeeded even if the *business logic* silently produced wrong/empty output — Jobs only track **exit status**, not data-quality correctness. You must add your own assertions/`dbutils.notebook.exit()` with a failure signal if you want data-quality-based failure.
- `dbutils.notebook.exit(value)` sets the **task's return value**, retrievable by downstream tasks via task values — but a notebook task that never calls `exit()` returns `None`.
- Notebooks referencing **relative `%run` or `dbutils.notebook.run()` to other notebooks** inside a scheduled job still work, but nested `dbutils.notebook.run()` calls (as opposed to actual Job tasks) do **not** show up as separate boxes in the Job DAG — they appear as a single opaque task, losing per-step visibility. Best practice (and what the exam expects) is to convert such nested calls into real Job tasks with `depends_on` instead.
- Widget parameter values are always passed as **strings** — a notebook task parameter `top_n: "10"` must be cast with `int()` inside the notebook.

### 2.2 Python script task
**WHAT**: Runs a standalone `.py` file (from Workspace files, a Git repo, DBFS, S3/ADLS/Volumes path, or a wheel) as `python myscript.py --arg1 val1`, **not** as a notebook. No `dbutils.widgets`; parameters are passed as a list of **CLI-style arguments** parsed with `sys.argv` or `argparse`.

**WHY**: Preferred for production-grade code that should be testable outside Databricks (unit-testable with `pytest` locally, packaged, versioned) — this is the "software engineering best practice" path versus notebooks (which are harder to unit test and diff in git).

**WHERE ELSE**: This is exactly how you'd run a script locally: `python my_etl.py --date 2026-09-23` — same script, same argparse code, Databricks just supplies the cluster and injects `--date 2026-09-23` from the Job's parameter definition.

**EDGE CASES**:
- Needs `argparse`/`sys.argv` handling explicitly — there is no automatic widget-style injection like notebooks get.
- If the script imports local sibling modules, those must be present via a Git-repo-based task source (Databricks Repos / Git folders) or packaged into the cluster's environment — a lone `.py` file with `import my_utils` will fail if `my_utils.py` isn't also deployed alongside it.
- Cannot use `display()` (no notebook rendering context) — output goes to stdout/stderr logs only.

### 2.3 SQL task
**WHAT**: Runs one of: a **SQL query** (saved query object), a **SQL file** (from a repo/workspace path), a **dashboard refresh**, or an **Alert** check — executed against a **SQL Warehouse** (not an all-purpose/job cluster).

**WHY**: Lets SQL-first analytics engineers build/schedule pipelines without touching PySpark, and lets you schedule dashboard refreshes and alert evaluations natively (e.g., "refresh this dashboard every morning at 7am" or "check this alert query every 15 min and page on-call if row count = 0").

**WHERE ELSE**: Equivalent to ADF's "Lookup"/"Script" activity against a SQL pool, or a scheduled SQL job in a traditional warehouse (e.g., a cron-triggered `stored procedure` call).

**EDGE CASES**:
- A SQL task **cannot** run against an all-purpose or job cluster — only a **SQL Warehouse**. If your workspace/Free Edition tier has no warehouse running or the warehouse is set to auto-stop and takes time to resume, the task's *start* is delayed by warehouse warm-up time — this appears as unexpectedly long task duration, not a failure, and is a common exam edge case.
- SQL task parameters use `:param_name` named-parameter syntax inside the query, distinct from notebook widgets or CLI args.
- An "Alert" type SQL task's "success" just means *the alert evaluated without error* — the alert firing/not firing is a separate concept from task success/failure, another common trap.

### 2.4 dbt task
**WHAT**: Runs `dbt run` (or `dbt build`, `dbt test`, custom dbt commands) against a dbt project stored in a Git repo, executed against a SQL Warehouse or cluster, with Databricks handling the dbt profile/connection automatically.

**WHY**: Lets you orchestrate dbt-based transformation pipelines from within the same Job DAG as your ingestion notebook tasks — e.g., Task 1: PySpark ingest raw data → Task 2: dbt run to build marts, all in one job with one schedule/alerting setup.

**WHERE ELSE**: Directly analogous to running `dbt run` from your terminal locally — the task just wraps `dbt` CLI invocation.

**EDGE CASES**:
- Requires the dbt project's `dbt_project.yml` and a Databricks-compatible profile; **dbt-databricks** adapter version compatibility issues are a real, common runtime failure mode (task fails with adapter/version mismatch, not with a dbt model error).
- dbt task failures surface **dbt's own test/model failure output** in the task log — need to actually open the dbt run log to see *which* model/test failed, the Job UI only shows overall pass/fail.

### 2.5 Pipeline task (Lakeflow Declarative Pipelines, formerly DLT)
**WHAT**: Triggers a run/update of an existing **Lakeflow Declarative Pipeline** (the STREAMING TABLE / MATERIALIZED VIEW-based declarative ETL framework, formerly branded Delta Live Tables).

**WHY**: Lets a DLT/Declarative Pipeline (which is itself a mini-DAG of tables) be **one node** inside a bigger orchestration Job — e.g., Job = [Task 1: land files from external system] → [Task 2: trigger DLT pipeline to process bronze→silver→gold] → [Task 3: send Slack notification].

**WHERE ELSE**: Conceptually like ADF's "Execute Pipeline" activity calling a *different* pipeline as a sub-step, or dbt's `dbt run --select` as a self-contained transformation unit invoked from outside.

**EDGE CASES**:
- The pipeline task only has two real outcomes at the *task* level (triggered pipeline update succeeded/failed) — granular per-table failure inside the DLT pipeline must be inspected in the **Pipeline's own event log/UI**, not the Job DAG view.
- If the target pipeline is already running (e.g., continuous mode or a concurrent trigger), the Job's pipeline task behavior depends on the pipeline's concurrency settings — it may queue, skip, or fail depending on config, which is a subtle exam trap.

### 2.6 JAR task
**WHAT**: Runs a compiled Java/Scala JAR's main class on the cluster, with a specified main class name and parameters passed as a string array (like `spark-submit`).

**WHY**: For teams with existing Spark JAR-based Scala/Java jobs (common in older enterprise Spark shops migrating to Databricks) who don't want to rewrite everything as notebooks/Python.

**WHERE ELSE**: Equivalent to running `spark-submit --class com.company.MainClass myjar.jar arg1 arg2` — Databricks is just hosting the cluster and scheduling the submit.

**EDGE CASES**:
- JAR must be uploaded to a workspace library location (Volumes, DBFS, or cloud storage path) accessible to the cluster; **classpath/dependency conflicts** between the JAR's bundled libraries and cluster runtime's pre-installed libraries (e.g., different Jackson/Guava versions) are the #1 real-world failure mode — this is a genuinely famous Spark pain point, not Databricks-specific.
- JAR tasks require a **classic (non-serverless) job cluster** in most configurations — serverless compute has more restrictions on custom JAR class loading. On Free Edition (serverless-only), JAR tasks may not be usable — this is a real Free Edition limitation to know for practicing (theory-only for you unless your workspace permits classic clusters).

### 2.7 Condition (If/else) task
**WHAT**: A **branching** task with no compute execution of its own — it evaluates a boolean expression (comparing a task value, job parameter, or literal) and the DAG then follows either the "true" branch or "false" branch of downstream dependencies.

**WHY**: Enables dynamic branching logic without needing a full scripting task just to decide "should I run the expensive downstream task or not" — e.g., "if row_count == 0, send an alert and stop; else, continue to transform."

**WHERE ELSE**: Directly equivalent to ADF's **If Condition activity**.

**EDGE CASES**:
- The condition task itself **cannot reference arbitrary Python** — only a constrained comparison expression syntax (`{{tasks.task_a.values.my_value}} > 100`), referencing **task values** or **job/task parameters**. If you need complex logic, compute the boolean in a prior notebook/script task via `taskValues.set()` and just compare it here.
- Both true and false paths must be **explicitly wired**; an unwired branch simply means "nothing runs on that path" (not an error).

### 2.8 Run Job task
**WHAT**: Triggers another, separate Job as a task inside the current Job's DAG (job-calling-job), optionally waiting for its completion before continuing.

**WHY**: Enables **modular, reusable sub-pipelines** — e.g., a shared "send_notification" job or a shared "ingest_customer_data" job that multiple parent jobs call, instead of duplicating tasks across many jobs. Also used to work around DAG complexity limits by splitting a huge DAG into linked smaller jobs.

**WHERE ELSE**: Exactly ADF's **Execute Pipeline activity**.

**EDGE CASES**:
- Parameters can be passed from the parent job into the child job's parameters at trigger time, but **task values do not automatically flow across job boundaries** — you must explicitly pass what you need as a job parameter into the child, and if the child needs to pass something back, it must write to an external store (Delta table, workflow state file) since cross-job task-value passing isn't native.
- Circular job references (Job A "Run Job" tasks Job B, which "Run Job" tasks Job A) will fail/be rejected — the platform detects this, but only at the *direct* level in some versions; deep circular chains (A→B→C→A) are a known trickier edge case worth being aware of conceptually.

### Local PySpark equivalence for task types
Locally in Jupyter, you're really only ever doing the **Notebook task / Python script task** logic (writing the PySpark transformation itself). SQL, dbt, Pipeline, JAR, Condition, and Run Job tasks are **orchestration-layer constructs with no direct 1:1 local Jupyter equivalent** — you can only simulate their *decision logic* locally (e.g., writing the branching `if` logic in a cell), not the actual scheduler behavior. This is expected and fine for exam prep — understand the *concept*, practice the *notebook logic* locally, then wire the *orchestration* using Free Edition's real Jobs UI.

---

## 3. Task Dependencies (DAG of tasks)

### WHAT
Each task can declare `depends_on: [task_a, task_b, ...]`. In the UI, you draw an arrow from an upstream task's box to a downstream task's box. A downstream task only starts once **all** of its declared upstream dependencies have finished, subject to each dependency's **run condition** (this is the exact ADF "dependency condition" concept):
- **All succeeded** (default) — downstream runs only if every upstream dependency succeeded.
- **All done** — downstream runs regardless of upstream success/failure, as long as they finished (didn't skip).
- **At least one succeeded**
- **At least one failed**
- **All failed**
- **None failed**
(exact list of "run if" conditions available per task, configurable in the task's **"Run if dependencies"** dropdown)

### WHY
This is what turns a flat list of tasks into an actual **DAG (Directed Acyclic Graph)** — enabling parallel branches (two independent ingestion tasks can run simultaneously, then converge into one downstream transform task), conditional error-handling branches (a "send_failure_alert" task with run-if = "At least one failed"), and fan-out/fan-in patterns.

### WHERE ELSE
This is precisely ADF's activity dependency conditions (Succeeded / Failed / Skipped / Completed) drawn as arrows on the pipeline canvas — same mental model, different vocabulary.

### EDGE CASES
- **Cycles are rejected** at save/validation time — the DAG must be acyclic; Databricks validates this when you try to save the job.
- A task with **no dependencies** is a **root task** and starts immediately when the job is triggered — a job can have multiple root tasks that run in parallel from the start.
- If an upstream task is **skipped** (see §12 conditional execution) rather than failed, "All succeeded" downstream dependencies will generally **not** run (skipped ≠ succeeded) — but "All done" will run. This succeeded-vs-skipped distinction is a frequent exam gotcha.
- Deleting a task that other tasks depend on **breaks those tasks' dependency references** — Databricks will flag/require you to fix the orphaned `depends_on` list before saving.
- There's a **maximum number of tasks per job** (varies by workspace tier, historically around 1000) — extremely large DAGs should be split using **Run Job tasks** (§2.8) rather than one giant flat DAG.

---

## 4. Job Clusters vs All-Purpose Clusters (for Jobs) — and Serverless

### WHAT
When you assign compute to a task, you choose between:
1. **New Job Cluster** — an ephemeral cluster defined *inline* in the job/task config, created fresh when the run starts and **automatically terminated** when the run (or all tasks sharing it) finishes.
2. **Existing All-Purpose Cluster** — a cluster that was created interactively (e.g., for notebook development) and stays running/autoscaling independent of any specific job; the job just attaches to it for the duration of the task.
3. **Serverless compute** — no cluster config at all; Databricks manages compute transparently, sized automatically, billed per-second of actual usage. **This is the default (and often only) option in Free Edition.**
4. **SQL Warehouse** — required specifically for SQL tasks (§2.3), separate concept from all-purpose/job clusters.

### WHY
- **Job clusters** are cheaper for scheduled/production workloads because they only exist for the run's duration — no idle billing. They also guarantee **environment isolation**: every run gets a clean cluster, avoiding "works on my cluster because of leftover state/cached data from someone else's session" bugs.
- **All-purpose clusters** are better for **interactive development** (fast iteration, shared team cluster, notebook attach/detach) but are **more expensive** for scheduled production jobs because you're paying for idle time and it's shared/contended with other users' interactive work, and job runs on it can be blocked/slowed by others' notebook usage.
- **Serverless** removes the "should I use job or all-purpose" decision entirely and is Databricks' recommended default for new work: near-instant startup (no multi-minute cluster spin-up), fully managed autoscaling, and simplified billing.

### WHERE ELSE
Maps to ADF's **Azure Integration Runtime, scaled per pipeline run** (ephemeral, like a job cluster) vs. keeping a **long-running self-hosted IR / pre-provisioned compute** (like an all-purpose cluster staying warm).

### EDGE CASES
- **Multiple tasks can share one job cluster** by referencing the same `job_cluster_key` — this saves the multi-minute cluster startup cost between sequential tasks, but means all those tasks also **share the same failure domain**: if the shared cluster crashes (e.g., OOM from one task), **every task depending on that cluster fails**, even ones logically unrelated to the crashing task's code.
- Job cluster **startup time** (several minutes for classic clusters, pulling container images + installing libraries) is counted as part of the task's run duration and **billed** — a very short actual task (30 seconds of real work) can show 5+ minutes total duration/cost due to spin-up, a classic exam and real-world cost-optimization trap. Serverless avoids most of this via pre-warmed pools.
- On **Free Edition**, you generally cannot configure classic job/all-purpose clusters with custom instance types, spot instances, autoscaling min/max workers, or custom init scripts — it is **serverless-only**. For exam purposes you must still know classic cluster config options (autoscaling, spot/on-demand mix, instance pools, cluster policies) even though you can't hands-on practice all of them on Free Edition — treat those as **theory-only** items.
- A task pointed at an **all-purpose cluster that is terminated/not running** will attempt to **start it** (if auto-start is allowed) — this adds startup latency, and if the cluster fails to start (quota limits, etc.), the task fails with a cluster-launch error, not a code error — easy to misdiagnose.

---

## 5. Job Parameters and Widgets

### WHAT
- **Job parameters**: key-value pairs defined at the **Job level** (Job details → Parameters), with default values. At trigger time (scheduled or manual "Run now with different parameters"), you can override these defaults. Job parameters are referenced inside tasks using `{{job.parameters.param_name}}` syntax and automatically become available to every task (notebook widgets, script CLI args, SQL named parameters) without needing to redeclare them per task.
- **Task parameters ("base parameters")**: key-value pairs set **per task**, which can hardcode a value, reference a job parameter (`{{job.parameters.x}}`), or reference dynamic values (`{{job.start_time}}`, `{{job.trigger.time}}`, `{{job.id}}`, `{{job.run_id}}`, task values via `{{tasks.task_name.values.key}}`).
- **Widgets**: the notebook-side mechanism (`dbutils.widgets.text("param", "default")` then `dbutils.widgets.get("param")`) that *receives* whatever a notebook task's base parameters injected — same widgets you'd manually click/type into if running the notebook interactively.

### WHY
Parameterization is what makes **one job definition reusable** across environments/dates/entities instead of hardcoding e.g. a specific `run_date` or `environment=dev` inside the code — critical for promoting the same job from dev→staging→prod (just override the parameter value per environment) and for backfills (`Run now with different parameters` to reprocess a specific historical date).

### WHERE ELSE
Directly equivalent to ADF **pipeline parameters** and **global parameters**, and to notebook widgets you already understand from interactive Databricks notebook usage. Locally, this is equivalent to `argparse`/environment variables you'd pass into your Jupyter-derived script (`python etl.py --run_date 2026-09-23`).

### EDGE CASES
- Job parameters and task base-parameters are **always strings** at the injection layer — even a "numeric-looking" parameter must be explicitly cast in the receiving code.
- If a **task base parameter** and a **job parameter** have the *same key*, the **task-level value wins** (more specific scope overrides less specific) — same precedence pattern you'd expect from ADF pipeline vs. activity-level parameters.
- Dynamic value references (`{{job.start_time}}` etc.) are resolved **at run time**, not at job-definition time — so the *displayed* JSON always shows the literal `{{...}}` template, and you must check an actual **run's** "Parameters" panel to see the resolved value for that specific run.
- Changing a job's parameter **default** does not retroactively change historical runs' recorded parameter values — run history always reflects what was actually used for that run.
- Widgets created by `dbutils.widgets.text()` **persist in the notebook's UI state** even after the job run — if you manually open that notebook interactively afterward, old widget values from the last run may linger until you `dbutils.widgets.removeAll()` or the notebook re-declares them.

---

## 6. Triggers

### WHAT
A job's **Trigger** (Job details → Schedule/Trigger) determines *when* it runs automatically (independent of manual "Run now"):

1. **Scheduled (cron)**: A cron expression (Quartz cron syntax under the hood, though the UI offers a friendly "every day at 7:00 AM" builder) plus a **timezone**. Supports simple ("every X minutes/hours/days/weeks") and advanced (raw cron string) modes.
2. **File arrival**: Triggers when a **new file lands** in a specified cloud storage location (Volumes / external location path). Databricks polls the location (not truly event-push in all cases, though it's optimized to be near-real-time) and fires the job when new files are detected, with a configurable **minimum time between triggers** (to batch/debounce many files arriving close together) and optional **wait after last change** setting.
3. **Continuous**: The job **restarts itself immediately** after each run completes (with a brief pause), effectively running "forever" until manually stopped — used for near-real-time/streaming-style workloads that aren't full Structured Streaming pipelines but need constant reprocessing.
4. **Manual / API-triggered only**: No trigger configured — the job only runs via "Run now" button, REST API `run-now` call, or as a "Run Job" task from another job.

### WHY
- **Scheduled** covers the vast majority of batch ETL needs (nightly loads, hourly refreshes) — same as any traditional cron/ADF tumbling window trigger.
- **File arrival** solves the classic "I don't know exactly when the source system will drop the file, but I want to process it ASAP after it lands" problem, without you having to build your own polling Lambda/Function — directly comparable to **ADF's Storage Event Trigger**.
- **Continuous** covers "I need this running basically all the time, reacting quickly" without paying for/building full Spark Structured Streaming if the workload doesn't need sub-minute latency.

### WHERE ELSE
| Databricks Trigger | ADF Equivalent |
|---|---|
| Scheduled (cron) | Schedule Trigger |
| File arrival | Storage Event Trigger |
| Continuous | (no direct ADF equivalent — closest is a Tumbling Window Trigger with 0 delay, or an always-on Azure Function) |

### EDGE CASES
- **Cron + timezone + DST**: a job scheduled "daily at 2:30 AM" in a timezone that observes Daylight Saving Time can **run twice or not at all** on the two DST transition days of the year (spring-forward "missing" 2:30 AM, fall-back "duplicate" 2:30 AM) — a genuinely famous scheduling gotcha across all cron-based systems, and a realistic exam scenario question.
- **File arrival triggers require Unity Catalog External Locations or Volumes** with proper permissions configured on the storage path — a job silently *never* triggering is very often a permissions/path-registration issue, not a "no new files" issue. Also, file arrival triggers have a **minimum debounce interval** (can't fire more than once within a short window even with rapid-fire file drops) — many small files landing in quick succession can trigger just **one** job run covering all of them, not one run per file, which is usually desired but must be understood.
- **Continuous jobs and cluster costs**: because the job restarts immediately after completion, if the underlying compute is a **job cluster** (not serverless with pooling), each restart may re-incur cluster startup latency/cost unless configured to reuse — a common cost trap; serverless or long-running all-purpose clusters mitigate this.
- If you **pause** a trigger (Job details has a Pause/Unpause toggle), previously scheduled runs that would have fired during the pause window are simply **skipped**, not queued up to run later.
- Manual "Run now" **always works regardless of trigger/pause state** — pausing a trigger only stops *automatic* firing.
- Local Jupyter equivalence: none directly — you'd simulate a "schedule" locally with OS cron/Task Scheduler calling `jupyter nbconvert --execute`, and simulate "file arrival" with a folder-watcher script (e.g., `watchdog` library) — useful for understanding the *concept*, but this isn't something the exam expects you to build locally.

---

## 7. Retries and Timeout Policies

### WHAT
Per-task (and job-level default) settings:
- **Timeout**: maximum duration (seconds) a task is allowed to run before Databricks forcibly kills it and marks it **Failed** (or specifically "Timed Out").
- **Retries**: number of automatic retry attempts if a task fails, plus **Retry interval** (minimum time to wait between attempts, e.g., "retry after 60 seconds"), with retries executing on a **fresh cluster instance** if the task uses a job cluster (not a resumed/patched version of the crashed one).
- These are configurable at the **task level** (overrides) and there's a **job-level default** applied to all tasks unless overridden.

### WHY
Real-world pipelines fail transiently all the time — a source API rate-limits you for 30 seconds, a cloud storage call has a momentary blip, a cluster node gets preempted (especially on spot instances). **Automatic retries with backoff** turn many of these into invisible non-events instead of paging an on-call engineer at 3 AM. **Timeouts** protect against runaway tasks (e.g., an accidental infinite loop, or a query stuck waiting on a lock) consuming compute budget indefinitely and blocking downstream SLAs.

### WHERE ELSE
Directly equivalent to ADF's **Activity "Retry" and "Retry interval" policy**, and to `timeout` settings you'd add around a local script (e.g., wrapping a function call with a timeout decorator, or `subprocess.run(..., timeout=...)`).

### EDGE CASES
- Retries apply **per task**, not per job — if Task 3 of 5 fails and retries succeed, Tasks 1–2 are **not** re-run (they already succeeded); only the failed task retries. This is different from some legacy ADF "rerun whole pipeline" mental models and worth being explicit about.
- If a task exhausts all retries and still fails, the **task is marked Failed**, and downstream tasks follow their configured "run if" dependency logic (§3) — they don't automatically retry the whole chain from the top.
- **Timeout counts wall-clock time including queue/cluster-startup wait**, not just "active execution time" in some configurations — a task stuck waiting for a busy shared cluster to free up capacity can burn through its timeout budget before its actual code even starts, another realistic exam trap.
- A **non-idempotent** task (e.g., one that does `INSERT` without dedup logic, rather than `MERGE`/`INSERT OVERWRITE`) that gets automatically retried after a **partial** failure can **double-write data** — retries are only safe to enable broadly if task logic is written to be idempotent (a very commonly tested professional-level concept: MERGE/upsert patterns, `INSERT OVERWRITE` with partition predicates, or writing based on a deterministic checkpoint, rather than blind `append`).
- Manually canceling a run is treated as **Cancelled**, distinct from Failed/Timed Out, and by default does **not** consume/trigger a retry attempt.

---

## 8. Alerts / Notifications

### WHAT
Configurable at **job level** and **task level** (Job/task details → "Edit notifications"):
- **Email notifications**: sent to specified addresses on events: **On start**, **On success**, **On failure**, **On duration warning threshold exceeded** (you set an expected duration; exceeding it fires a warning email without failing the run), and **On streaming backlog exceeded** (for streaming-source tasks).
- **Webhook / System destination notifications**: sends a payload to an external system (Slack, PagerDuty, Microsoft Teams, generic webhook/HTTP endpoint, or a workspace-registered "Notification Destination") on the same event types.
- Notification destinations are typically pre-registered by a workspace admin (Settings → Notification destinations) and then selected by name inside individual jobs, rather than re-entering a webhook URL every time.

### WHY
Someone needs to know **immediately** when a production pipeline fails (or is running suspiciously long) rather than discovering it hours later when a downstream dashboard shows stale/missing data — this is core to any production data-engineering SLA/on-call practice, mirroring ADF's **Alerts & Metrics / Action Groups** and general DevOps alerting philosophy (Slack/PagerDuty pages).

### WHERE ELSE
Directly equivalent to ADF's pipeline-level **"Add alert"** in Monitor → Alerts & Metrics, wired to an Azure Monitor Action Group (email/SMS/webhook/Logic App).

### EDGE CASES
- **Task-level "On failure" notifications fire per task**, so a job with 10 tasks where 3 fail can generate **3 separate failure emails** unless you deliberately configure notifications only at the **job level** ("On failure" at the job level typically fires once, summarizing, depending on configuration/version) — a real "alert fatigue" trap teams hit in practice.
- **"On duration warning" does not fail or stop the task** — it's purely informational; a genuinely runaway task will still need the **Timeout** setting (§7) to actually be killed.
- Notifications configured for **"On success"** on *every scheduled run* of a frequently-running job (e.g., every 5 minutes) is a classic new-engineer mistake that floods inboxes — best practice is success notifications only on infrequent/critical jobs, and failure/duration-warning notifications on everything.
- If the **notification destination itself is misconfigured or down** (e.g., Slack webhook URL revoked), the job run's actual success/failure status is **unaffected** — notification delivery failures are logged separately and do not fail the pipeline task itself.
- Free Edition note: basic **email** notifications work; some enterprise-grade system destinations (e.g., certain SIEM integrations) may be limited/unavailable — treat any such advanced integration as theory-only if you can't test it directly.

---

## 9. Job Run History and Repair Run

### WHAT
- **Runs tab**: chronological list of every run of the job — trigger type (Scheduled/Manual/API/Retry/Repair), start time, duration, status, and the parameter values actually used for that run.
- **Repair run**: available on a run that had **at least one failed/skipped task**. Clicking "Repair run" lets you **re-run only the failed and downstream-dependent tasks**, while **reusing the successful upstream tasks' outputs/state** (it does not literally replay their execution — it treats them as already-satisfied dependencies) — you can optionally override parameters for just this repair attempt.

### WHY
For a long multi-task job (say, 20 tasks, 45 minutes total) where only the 18th task failed due to a transient issue, **re-running the entire job from scratch** wastes significant compute/time re-doing 17 tasks that already succeeded. Repair run gives you a **surgical, cost-and-time-efficient re-run** of just the broken branch — directly analogous to ADF's **"Rerun from failed activity"** feature, and conceptually similar to Airflow's "clear task and downstream" pattern.

### WHERE ELSE
ADF Monitor → pipeline run → **"Rerun from failed activity"** is the exact equivalent concept and UI pattern.

### EDGE CASES
- Repair run **creates a new entry in run history** but is linked/nested under the original run as a "repair attempt" (you'll see attempt numbers) — it's not a silent in-place mutation of the original run record; both the original failed state and the repair outcome are auditable.
- If you change **job-level configuration** (e.g., edit the notebook path, or the cluster config) **between** the original failed run and the repair, the repair run uses the **current** job definition for the tasks it re-executes, **not** a frozen snapshot of what the definition looked like at original trigger time — meaning a repair can behave differently than you expect if the job was edited in between (a subtle, realistic exam scenario: "I fixed a bug in the notebook and then repaired the run — did it use the old or new code?" → **new code**, because repair pulls current definitions).
- **Successful upstream tasks are not literally re-executed**, so if their *side effects* (e.g., an external API call, a file write) are not idempotent and you needed them to genuinely re-run for some reason, repair run is the **wrong tool** — you'd need a full "Run now" instead.
- Repair run is only available while original run's task-level output/state is still retained (subject to workspace retention settings) — a very old run past retention may no longer offer "Repair," only fresh "Run now."
- Run history retention (default around 60 days, configurable to some extent) means long-term audit/lineage should not rely on the Jobs UI run history alone — production-grade practice (and a Professional-exam-favorite point) is to **write your own run metadata to a Delta audit/log table** from within tasks for durable, queryable lineage beyond the UI's retention window.

---

## 10. Multi-Task Workflows (putting it together)

### WHAT
A "multi-task workflow" is simply a Job with **more than one task wired together via dependencies** — this isn't a separate feature from §2/§3, it's the *emergent result* of combining task types + dependencies + shared/task-specific compute + parameters into one coherent DAG that accomplishes an end-to-end pipeline (e.g., Bronze ingest → Silver transform → Gold aggregate → dbt mart build → SQL alert check → Slack notification).

### WHY
Real production data engineering is never "one script" — it's a chain of distinct, independently-monitorable, independently-retriable steps, often mixing languages/tools (a Python ingestion step, a SQL transformation step, a dbt build step). Multi-task workflows are what let all of that live under **one schedule, one parameter set, one alerting configuration, one audit trail**, instead of N separate disconnected jobs you have to manually sequence.

### WHERE ELSE
This is the direct equivalent of a full **ADF Pipeline containing many chained/branched Activities** of different types (Copy Activity, Databricks Notebook Activity, Stored Procedure Activity, Web Activity) — same "orchestrate heterogeneous steps as one graph" concept.

### EDGE CASES
- **Fan-out/fan-in**: multiple independent root tasks converging into one downstream task is fully supported and a common pattern (e.g., ingest from 3 independent sources in parallel, then one "combine" task depends on all 3).
- **Shared job clusters across many tasks** (§4) in a large multi-task workflow is a double-edged optimization: saves cost/startup time, but as noted, creates a **shared failure blast radius** — professional-level design guidance (and testable content) is to share clusters for *logically related, similarly-sized* tasks and isolate heavy/risky tasks onto their own cluster.
- A multi-task workflow's overall "job run status" is typically **Failed if any task ultimately fails** (after retries/repair-eligibility) even if 90% of tasks succeeded — status rollup is "worst task wins," not a percentage/partial-success concept, unless you've explicitly built alert-only branches with "run if" logic to treat certain failures as non-fatal to the overall reported status.

---

## 11. Environment / Task Values

### WHAT
`dbutils.jobs.taskValues.set(key="my_key", value=my_value)` — called **inside** a notebook/script task — stores a small piece of data (numbers, strings, small lists/dicts — must be JSON-serializable and size-limited, not for large datasets) that becomes readable by **downstream tasks in the same job run** via `dbutils.jobs.taskValues.get(taskKey="upstream_task_name", key="my_key")`, or referenced directly in task parameters / condition tasks via the templated syntax `{{tasks.upstream_task_name.values.my_key}}`.

Separately, **"Environment"** in the Job/task context can refer to:
- **Job/Task environment (serverless environment version)**: the Python/library environment spec (base environment version + additional pip packages) that a serverless notebook/script task runs in — configurable per task so different tasks can use different library sets without needing separate clusters.
- **Environment variables** injectable into script/JAR tasks' runtime process (distinct from task values — plain OS-level env vars, not a Databricks-specific mechanism for cross-task communication).

### WHY
Tasks need to **pass small control-flow/metadata signals downstream** — e.g., Task 1 (ingest) computes `row_count = 5000` and needs Task 2 (a Condition task, §2.7) to branch based on whether `row_count > 0`. Since each task can run on a **different, isolated cluster/environment**, there's no shared Python process/memory to just "return a variable" the normal programmer way — task values are the explicit, Databricks-native mechanism for this hand-off.

### WHERE ELSE
Directly equivalent to ADF's `@activity('ActivityName').output.someField` pattern for referencing a prior activity's output in a downstream activity's expression.

### EDGE CASES
- Task values are **size-limited** (small metadata only, historically a few KB) — this is **not** a mechanism for passing datasets/DataFrames between tasks; large data must go through **persistent storage** (write to a Delta table/Volume in Task 1, read it back by path/table name in Task 2 — the path/table name itself is a perfectly fine thing to pass *as* a task value).
- Task values **do not persist/are not visible across separate job runs** — each run's task values are scoped to that run only; they also (as noted in §2.8) **do not automatically cross a "Run Job" task boundary** into a called child job.
- If an upstream task **fails before calling `taskValues.set()`**, any downstream task/condition referencing that value will error out on the missing key (not silently default to `None`) — defensive coding (setting a default/sentinel value early in the task, before risky logic, and overwriting it on success) is a real pattern worth knowing.
- `taskValues.get()` requires the exact **task key** (the task's name in the DAG, which can differ from the notebook's file name) — a common beginner error is referencing the notebook name instead of the task's configured name in the DAG.

---

## 12. Conditional Execution

### WHAT
Two related-but-distinct mechanisms, both already touched on above — worth explicitly separating because the exam tests the distinction:
1. **Condition (If/else) task type** (§2.7): a dedicated DAG node that evaluates an expression and routes to true/false downstream branches.
2. **"Run if dependencies" setting on any task** (§3): every task (regardless of type) has a **run condition** relative to its upstream dependencies (All succeeded / All done / At least one failed / etc.) — this is *conditional execution baked into the dependency itself*, not a separate node.

Both result in some tasks being marked **Skipped** rather than Succeeded/Failed when their condition isn't met, and skipped tasks' own downstream dependents then evaluate *their* run-if condition against a mix of succeeded/failed/skipped upstream states.

### WHY
Real pipelines need **branching logic**, not just linear/fan-out-fan-in chains — "only send the expensive notification if something actually failed," "only proceed to the heavy aggregation if the ingest task found new data," "run a cleanup/rollback task specifically when something upstream failed." This is standard control-flow (`if/else`) translated into DAG semantics.

### WHERE ELSE
Combines ADF's **If Condition activity** *and* ADF's **per-activity dependency conditions (Succeeded/Failed/Skipped/Completed)** into these two Databricks mechanisms respectively.

### EDGE CASES
- A **Skipped** task is neither Succeeded nor Failed — and (repeating the important point from §3) counts as **not succeeded** for any downstream "All succeeded" condition, but **as finished** for any "All done" condition.
- Chained conditionals (Condition task → another Condition task → ...) are fully supported and can build fairly complex branching trees, but each condition task still only evaluates the **simple expression syntax** (no arbitrary code) — complex boolean logic should be pre-computed as a single value via `taskValues.set()` in a real code task, then just compared in the Condition task.
- A common design mistake: relying on task run-if conditions ("At least one failed") to build an alerting branch, but forgetting that if the **alerting task itself** also depends on the failed task's *output* (via task values) rather than just its *status*, the alerting task will error trying to read a value that was never set (§11's edge case) — you must design failure-branch tasks to **not** depend on values only success-path tasks produce.

---

## HANDS-ON LAB — Build it end-to-end

> Do this entirely on **Databricks Free Edition** (Jobs UI is fully usable there). Local Jupyter is used only in Step 0 to author/validate the PySpark logic before wiring it into a Job.

### Step 0 (local Jupyter) — write and validate the notebook logic
In Jupyter, write a small PySpark script that: reads a small CSV/Delta sample, counts rows, and writes a Delta table. Confirm it runs correctly locally. This is the same logic you'll paste into a Databricks notebook — you're validating **transformation correctness** before dealing with orchestration.

### Step 1 — create the notebooks in the Databricks workspace
Create two notebooks: `nb_ingest` (reads source, writes a bronze Delta table, then `dbutils.widgets` for a `run_date` param, and ends with `dbutils.jobs.taskValues.set("row_count", df.count())`), and `nb_transform` (reads the bronze table, does a simple aggregation, writes a silver Delta table).

### Step 2 — build the Job
1. Workflows → Jobs & Pipelines → **Create Job**.
2. Add **Task 1** (`ingest`): type = Notebook, point at `nb_ingest`, add a base parameter `run_date = {{job.parameters.run_date}}`.
3. At **Job details**, add a **Job parameter**: `run_date`, default = today's date string.
4. Add **Task 2** (`check_rows`): type = Condition, expression `{{tasks.ingest.values.row_count}} > 0`, `depends_on: [ingest]`.
5. Add **Task 3** (`transform`): type = Notebook → `nb_transform`, `depends_on: [check_rows]` with run-if = "true" branch of the condition.
6. Add **Task 4** (`alert_no_data`): type = Notebook (a trivial notebook that just logs a message) or leave as a placeholder, `depends_on: [check_rows]` wired to the "false" branch.

### Step 3 — configure schedule/trigger
Job details → Schedule → **Add trigger** → Scheduled → pick a daily cron time and your timezone. (Optionally, also try **File arrival** pointed at a Volume path to see the alternate trigger type.)

### Step 4 — configure retries and alerting
On `ingest`: set **Retries = 2**, **Retry interval = 60 seconds**, **Timeout = 600 seconds**. On Job details → Notifications: add your email for **On failure** (job level) and **On duration warning** if you want to try that too.

### Step 5 — run it, then break it, then repair it
Click **Run now**. Once succeeded, deliberately edit `nb_ingest` to introduce an error (e.g., reference a non-existent column), **Run now** again to watch it fail (and retry per your policy), then use **Repair run** after fixing the bug back — observe that repair re-runs only `ingest` and its downstream chain.

---

## MASTERY CHECK

### Recap (one line per subtopic)
- **Jobs UI**: DAG canvas + run history + Gantt-style run detail view, all editable also as JSON/Terraform/CLI.
- **Task types**: Notebook, Python script, SQL, dbt, Pipeline, JAR, Condition, Run Job — each with distinct parameter mechanisms and failure modes.
- **Dependencies**: `depends_on` + run-if condition builds the DAG; skipped ≠ succeeded ≠ failed.
- **Compute**: Job cluster (ephemeral, cheap, isolated) vs All-purpose (shared, warm, costlier for scheduled work) vs Serverless (managed, fast-start, Free-Edition default).
- **Parameters/widgets**: job-level parameters flow down to task base-parameters; task-level overrides win; everything is a string.
- **Triggers**: Scheduled (cron+timezone+DST risk), File arrival (debounced, needs storage permissions), Continuous (restarts forever), Manual.
- **Retries/timeout**: per-task; retries need idempotent logic; timeout counts queue+run time.
- **Alerts**: email/webhook per event type; task-level failure alerts can spam; duration-warning doesn't kill the task.
- **Run history/Repair**: repair re-runs only failed+downstream using **current** job definition, not a frozen snapshot.
- **Task values**: small JSON-serializable cross-task metadata within one run only; not for datasets, not cross-job.
- **Conditional execution**: Condition task (explicit branch node) + run-if dependency settings (implicit branch via status).

### Scenario practice questions
1. A job scheduled at 2:30 AM local time didn't run on the day clocks moved forward for DST. What's the most likely cause?
2. Task B depends on Task A with "All succeeded," and Task A was skipped (not failed) due to an upstream condition. Does Task B run?
3. You need Task 2 to receive the row count computed by Task 1. Which mechanism, and what's the size/scope limitation?
4. A SQL task is taking much longer than expected to even start. What's a likely non-code explanation?
5. Why might enabling automatic retries on a task actually cause a data-correctness bug?
6. You fixed a bug in a notebook after a job run failed, then clicked "Repair run." Which version of the notebook executes for the repaired task — the one from the original failed run, or the current saved version?
7. Ten tasks share one job cluster; one task causes an OOM crash. What happens to the other nine?
8. You want Task C to run only if Task A OR Task B (of two parallel tasks) failed, but not if both succeeded. Which run-if condition matches this?
9. Why can't `dbutils.jobs.taskValues` be used to pass a 500MB DataFrame between two tasks — what should you do instead?
10. A "Run Job" task calls a shared child job. The parent needs a value the child computed. Why won't `taskValues.get()` work here, and what's the correct pattern?
11. A job has "On success" email notifications enabled and runs every 5 minutes. What operational problem does this likely cause?
12. What's the practical difference between a Python script task and a Notebook task in terms of how parameters are received?
13. Why is a JAR task potentially unusable on Databricks Free Edition, and what compute concept explains it?
14. A file-arrival-triggered job fires only once even though 200 files landed within one minute of each other. Is this a bug?
15. Why does the exam/real practice recommend writing your own audit/log Delta table from within job tasks rather than relying solely on the Jobs UI run history?

*(Answers deliberately omitted — work through them using the sections above; ask me to check your answers when ready.)*

### Readiness checklist
- [ ] I can explain every task type's parameter-passing mechanism from memory (widgets vs CLI args vs SQL named params vs condition expressions).
- [ ] I can predict Succeeded/Failed/Skipped propagation through a DAG given arbitrary run-if conditions.
- [ ] I can explain job cluster vs all-purpose vs serverless trade-offs in cost and failure-isolation terms.
- [ ] I can explain the DST/cron edge case and the file-arrival debounce behavior without looking it up.
- [ ] I can explain why retries require idempotent task design, with a MERGE/INSERT OVERWRITE example.
- [ ] I can explain exactly what Repair run does and does not re-execute, including the "current definition vs frozen snapshot" nuance.
- [ ] I can explain task values' scope limits (size, run-scope, no cross-job propagation) and when to use a Delta table/Volume path instead.
- [ ] I built the hands-on lab job on Free Edition and successfully triggered a Repair run.
