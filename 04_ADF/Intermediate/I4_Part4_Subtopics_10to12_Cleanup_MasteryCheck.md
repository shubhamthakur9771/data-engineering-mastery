# Module I4 — Medallion Architecture Orchestration with ADF & Databricks
## Part 4 of 4 (Final) — Subtopics 10–12, Cleanup, Git Export, Mastery Check

---

## 10. SUBTOPIC 10 — Chaining Bronze → Silver → Gold via Execute Pipeline Dependencies

### 10.1 WHAT
The **Execute Pipeline activity** lets one ADF pipeline call another ADF pipeline as a single activity, waiting for it to finish (success/failure) before continuing. Chaining Bronze → Silver → Gold via Execute Pipeline means you build **three separate, independently-testable pipelines** (`PL_I4_bronze_orders`, `PL_I4_silver_orders`, `PL_I4_gold_orders`) and one **master/orchestrator pipeline** (`PL_I4_master_medallion_orders`) that calls each in sequence, each gated on the previous one's success.

### 10.2 WHY
Splitting by layer instead of building one giant pipeline matters for three production reasons: (1) **independent testability** — you can Debug-run just the Silver pipeline against an already-loaded Bronze table without re-paying the Bronze cold-start cost every time you're iterating on Silver logic; (2) **independent scheduling** — in real systems, Gold aggregation sometimes runs on a different cadence than Bronze ingestion (e.g., Bronze every 15 minutes, Gold once nightly), which is only possible if they're separate pipelines; (3) **blast-radius control** — if Silver has a bug, you can fix and rerun *only* Silver without re-triggering (and re-paying for) Bronze. The **`waitOnCompletion`** setting on Execute Pipeline (true by default) is what makes the gate real — without it, ADF would fire Silver immediately without waiting for Bronze, defeating the entire purpose of layered dependency.

### 10.3 WHERE ELSE
- This is structurally identical to **Airflow's `TriggerDagRunOperator`** (one DAG triggering another) or **Step Functions nested state machines** — "compose smaller orchestrated units into a larger one" is a universal orchestration pattern, not ADF-specific.

### 10.4 HOW — Step by step

**Step 1 — Refactor into three standalone pipelines** (reusing what you already built):
1. `PL_I4_bronze_orders` = essentially `PL_I4_land_raw_orders` from Parts 1–2 (landing check → copy → Databricks Notebook Bronze load), parameterized with `p_batch_date`.
2. `PL_I4_silver_orders` — **new pipeline**. Add a **Databricks Notebook** activity `DBX_silver_load_orders` pointing at a new notebook `nb_i4_silver_load_orders` (you'll write the DQ-gate logic for this notebook in subtopic 11 — for now, stub it to just copy Bronze → Silver with a `dropDuplicates()` and a `filter(col("customer_id").isNotNull())`). Parameter: `p_batch_date`.
3. `PL_I4_gold_orders` — **new pipeline**. Add a **Databricks Notebook** activity `DBX_gold_load_orders` pointing at `nb_i4_gold_load_orders`, which aggregates Silver into a daily `gold_daily_revenue_by_country` table (`groupBy("order_date","country").agg(sum(quantity*unit_price))`). Parameter: `p_batch_date`.

**Step 2 — Build the master pipeline:**
1. New pipeline `PL_I4_master_medallion_orders`. Add pipeline parameter `p_batch_date`.
2. Drag **Execute Pipeline** activity #1, name `EP_run_bronze`. **Invoked pipeline**: `PL_I4_bronze_orders`. **Parameters**: `p_batch_date` = `@pipeline().parameters.p_batch_date`. **Wait on completion**: ✅ checked (default, keep it).
3. Drag **Execute Pipeline** activity #2, name `EP_run_silver`. Connect from `EP_run_bronze`'s **Success** output (green arrow). Invoked pipeline: `PL_I4_silver_orders`, same parameter passthrough.
4. Drag **Execute Pipeline** activity #3, name `EP_run_gold`. Connect from `EP_run_silver`'s **Success** output. Invoked pipeline: `PL_I4_gold_orders`, same parameter passthrough.
5. **Publish all**, then **Trigger now** with `p_batch_date` = `2026-01-05`. Watch the Monitor tab — you should see the master pipeline plus three nested child pipeline runs, each viewable by clicking into the Execute Pipeline activity's run.

### 10.5 EDGE CASES & GOTCHAS
- **Mistake:** connecting Execute Pipeline activities using the canvas's **default (Success-only)** arrows for everything, then being surprised when a Silver failure still lets you manually re-trigger Gold in isolation and get garbage output. Execute Pipeline chaining protects the *automated* flow; it does not prevent someone from manually running `PL_I4_gold_orders` directly against a stale/incomplete Silver table. If that risk matters in production, add a **Get Metadata/Lookup check inside Gold itself** that verifies Silver's latest `_batch_id` matches what Gold was asked to process, and fails fast if not.
- **Gotcha:** **nested pipeline depth limits.** ADF enforces a maximum nesting depth for Execute Pipeline calls (currently documented as up to 40 levels, but practically you should treat anything beyond 3–4 levels as a sign your architecture needs rethinking, not a limit to push against) — a 3-level Bronze/Silver/Gold chain like this is well within normal, healthy use.
- **Interview question:** *"Why use Execute Pipeline instead of just putting all three Databricks Notebook activities directly in one pipeline, chained by Success dependencies, without any child pipelines at all?"* Correct answer: both work functionally for a simple linear chain like this one — the real justification for splitting into child pipelines is **reusability and independent scheduling/testing** (10.2), not a hard technical requirement. For a genuinely trivial 3-step linear chain, some teams *do* keep it as one flat pipeline; recognizing that this is a **design trade-off, not a rule**, is itself the depth an interviewer is checking for.

---

## 11. SUBTOPIC 11 — End-to-End Medallion Pipeline with Data-Quality Gates

### 11.1 WHAT
A **data-quality (DQ) gate** is a checkpoint between layers (most commonly Bronze→Silver) that programmatically validates rows against explicit rules (not-null checks, range checks, referential checks, schema checks) and — critically — makes the **ADF activity's success/failure status depend on the DQ result**, so that a Silver layer full of bad data does **not** silently flow into Gold and downstream BI dashboards. This is where your deliberately-dirty sample rows (`order_id 1004` missing `customer_id`, `order_id 1005` with negative `quantity`, from Part 1's dataset) finally get used.

### 11.2 WHY
Without an enforced DQ gate, "medallion architecture" is just three folders with no actual quality guarantee — the entire *point* of a Silver layer is that downstream consumers can trust it more than Bronze. In real incidents, the most damaging data outages are not pipeline *failures* (those are loud and get fixed fast) but pipelines that **succeed while quietly producing wrong numbers** — a negative-quantity order flowing untouched into a "total units sold" Gold metric is exactly this failure mode. A DQ gate converts a silent data-correctness bug into a loud, alertable pipeline failure — which is a strictly better outcome in production, even though it feels like "more friction" while building it.

### 11.3 WHERE ELSE
- This is the same underlying idea as **Great Expectations**, **dbt tests**, **Databricks' own Lakeflow Declarative Pipelines `@dlt.expect` constraints** (which you'll meet properly in subtopic 12), and **AWS Deequ** — every major data platform has converged on "declare rules, gate the pipeline on them" as the standard DQ pattern.

### 11.4 HOW — Step by step

**Step 1 — Write the real Silver notebook with an explicit DQ gate and quarantine path:**

```python
# nb_i4_silver_load_orders
dbutils.widgets.text("batch_date", "2026-01-05")
dbutils.widgets.text("bronze_path", "abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")
dbutils.widgets.text("silver_path", "abfss://silver@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")
dbutils.widgets.text("quarantine_path", "abfss://silver@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders_quarantine/")

batch_date = dbutils.widgets.get("batch_date")
bronze_path = dbutils.widgets.get("bronze_path")
silver_path = dbutils.widgets.get("silver_path")
quarantine_path = dbutils.widgets.get("quarantine_path")

from pyspark.sql import functions as F

df_bronze = spark.read.format("delta").load(bronze_path).filter(F.col("_batch_id") == batch_date)

# --- DQ RULES ---
dq_customer_id_not_null = F.col("customer_id").isNotNull()
dq_quantity_positive = F.col("quantity") > 0
dq_price_non_negative = F.col("unit_price") >= 0

all_rules = dq_customer_id_not_null & dq_quantity_positive & dq_price_non_negative

df_clean = df_bronze.filter(all_rules).dropDuplicates(["order_id"])
df_bad = df_bronze.filter(~all_rules)

clean_count = df_clean.count()
bad_count = df_bad.count()
total_count = df_bronze.count()
bad_ratio = bad_count / total_count if total_count > 0 else 0

print(f"Silver DQ check for batch {batch_date}: {clean_count} clean, {bad_count} quarantined, ratio={bad_ratio:.2%}")

# Always write quarantined rows for investigation, regardless of gate outcome
if bad_count > 0:
    (df_bad.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta").mode("append").save(quarantine_path))

# --- THE GATE: fail the notebook (and therefore the ADF activity) if bad-row ratio is too high ---
DQ_FAIL_THRESHOLD = 0.30   # if >30% of the batch is bad, something is systemically wrong upstream — halt

if bad_ratio > DQ_FAIL_THRESHOLD:
    dbutils.notebook.exit(
        f'{{"status":"failed","reason":"dq_threshold_exceeded","bad_ratio":{bad_ratio}}}'
    )
    raise Exception(f"DQ gate failed: {bad_ratio:.2%} of batch {batch_date} was bad (threshold {DQ_FAIL_THRESHOLD:.0%}).")

(df_clean.write.format("delta").mode("append").partitionBy("order_date").save(silver_path))

dbutils.notebook.exit(f'{{"status":"success","clean_count":{clean_count},"bad_count":{bad_count}}}')
```

> With your sample data (6 rows, 2 bad = 33% bad ratio for the Jan-05/Jan-06 combined batch, or check per-day — `2026-01-06`'s 3 rows include both bad ones = 66% bad), this **deliberately trips the 30% threshold** for the `2026-01-06` batch specifically — you should see it *fail* when run for that date, and *succeed* for `2026-01-05` (0% bad). This is intentional: you need to see both outcomes to trust that the gate actually works, not just read about it.

**Step 2 — Wire ADF to react to the gate, not just "activity succeeded/failed":**
1. In `PL_I4_master_medallion_orders`, the `EP_run_silver` → `EP_run_gold` **Success**-only connection from subtopic 10 *already* gives you the coarse-grained protection: if the Silver notebook raises the exception above, the whole `PL_I4_silver_orders` child pipeline fails, `EP_run_silver` fails, and Gold **never runs**. Confirm this by running the pipeline with `p_batch_date` = `2026-01-06` and watching Gold get skipped in the Monitor tab (grayed out / not run).
2. Add a **Failure**-path branch for better operability: connect a **Web activity or Teams/Email notification activity** (whichever your earlier modules set up — if this is your first module needing alerting, a simple **Web activity** calling a Teams Incoming Webhook URL is the standard low-cost pattern) from `EP_run_silver`'s **Failure** output, so a DQ-gate failure pages/notifies a human instead of silently sitting in the Monitor tab.

### 11.5 EDGE CASES & GOTCHAS
- **Mistake:** setting the bad-ratio threshold to `0` (fail on *any* bad row). In production this is almost always too brittle — a handful of genuinely messy source rows is normal and expected; the threshold should reflect "this looks like a systemic upstream problem," not "zero tolerance for any imperfection," or you'll have constant false-alarm pipeline failures that train your team to ignore alerts.
- **Gotcha:** quarantining bad rows (writing them to `orders_quarantine`) is not optional busywork — without it, a failed DQ gate gives you **no way to diagnose what was actually wrong** without re-reading raw Bronze data by hand. Always persist what you rejected, not just a pass/fail count.
- **Interview question:** *"Your DQ gate is implemented as a Python `raise Exception()` inside the notebook. What's a more 'production-grade' way real teams often implement this same guarantee, and why?"* Correct answer: dedicated data-quality frameworks like **Great Expectations** or **Databricks' native `@dlt.expect_or_fail`** constraints (subtopic 12) express rules **declaratively** (a list of named expectations) rather than **imperatively** (hand-rolled boolean masks and manual counting) — this gives you automatic DQ *reporting dashboards*, rule reuse across tables, and clearer audit trails of exactly which named rule failed, versus a single opaque "DQ gate failed" exception. The hand-rolled version you just built is pedagogically correct and production-*viable* at small scale, but a declarative framework is what most mature teams converge on as rule count grows.

---

## 12. SUBTOPIC 12 — Orchestrating a Lakeflow Declarative Pipeline (DLT) Run from ADF

### 12.1 WHAT
**Lakeflow Declarative Pipelines** (the current Databricks product name — this is the same underlying technology historically called **Delta Live Tables / DLT**; Databricks renamed and folded it into the broader "Lakeflow" product family) is a framework where you write **declarative** table definitions (`@dlt.table`, `@dlt.expect_or_fail`, in Python or SQL) describing *what* each table should contain and what quality rules it must satisfy, and Databricks' own engine automatically figures out *how* to execute them in the correct dependency order, handle incremental processing, and manage the underlying compute — you do not write imperative `read → transform → write` code or manage clusters yourself the way you did in subtopics 5, 9, and 11. To run one from ADF, you wrap the Lakeflow pipeline inside a **Databricks Job "Pipeline task"** (a specific task type in Databricks Workflows, distinct from a Notebook task), and then trigger *that Job* from ADF using the exact same "Databricks Job" activity pattern you already learned in subtopic 7.

### 12.2 WHY
This closes the loop on the entire module's central theme (ADF = orchestrator, Databricks = transform engine) at its most declarative extreme: Lakeflow pipelines already handle *intra-pipeline* orchestration (table dependency order, incremental logic, retries of individual table updates) entirely inside Databricks, so ADF's job shrinks to the absolute minimum — "start this Lakeflow pipeline run on my schedule, and tell me if it succeeded." Microsoft's own official guidance is explicit that ADF is a **first-class supported orchestrator** for Lakeflow pipelines (alongside Databricks' own Lakeflow Jobs and Apache Airflow), which is why this earns a dedicated subtopic rather than being folded into subtopic 7 — the *wrapping* mechanism (Job → Pipeline task) is a distinct, DLT-specific detail worth knowing on its own.

### 12.3 WHERE ELSE
- Directly comparable to **dbt Cloud jobs triggered externally** (dbt is also "declarative transformation," orchestrated externally by something like Airflow or, in dbt's case, its own scheduler) — Lakeflow Declarative Pipelines and dbt solve a very similar problem (declare transformations, let the engine figure out execution order) for two different ecosystems (Spark/lakehouse vs. warehouse SQL).

### 12.4 HOW — Step by step

**Step 1 — Write a minimal Lakeflow Declarative Pipeline (Python) reproducing your Silver DQ gate, declaratively:**
1. Databricks → **Workspace** → new notebook `dlt_i4_orders_pipeline` (this notebook's code is never *run* directly — Lakeflow executes it as pipeline source, so don't attach it to a normal cluster the way you did for subtopics 5/9/11).
2. Code:

```python
import dlt
from pyspark.sql import functions as F

@dlt.table(
    comment="Bronze layer for orders, ingested from raw landing zone"
)
def orders_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load("abfss://raw@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/")
        .withColumn("_ingested_at", F.current_timestamp())
    )

@dlt.table(
    comment="Silver layer for orders, DQ-gated"
)
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_quantity", "quantity > 0")
@dlt.expect_or_fail("valid_price", "unit_price >= 0")
def orders_silver():
    return dlt.read_stream("orders_bronze").dropDuplicates(["order_id"])

@dlt.table(
    comment="Gold layer: daily revenue by country"
)
def gold_daily_revenue_by_country():
    return (
        dlt.read("orders_silver")
        .groupBy("order_date", "country")
        .agg((F.sum(F.col("quantity") * F.col("unit_price"))).alias("total_revenue"))
    )
```

   Note the direct, explicit contrast with subtopic 11: `@dlt.expect_or_drop` silently drops offending rows into Lakeflow's own built-in **event log/metrics UI** (no manual quarantine-write code needed), while `@dlt.expect_or_fail` halts the whole pipeline update the instant one row violates it — both behaviors you hand-coded manually in subtopic 11 are **one-line declarations** here.

**Step 2 — Create the Lakeflow pipeline in Databricks:**
1. Databricks → left nav **Pipelines** (or **Jobs & Pipelines** → **Pipelines** tab, depending on your workspace's current nav layout) → **Create Pipeline** → **ETL Pipeline**.
2. Name: `pl_dlt_i4_orders`. Source code: point at `dlt_i4_orders_pipeline` notebook.
3. **Destination**: choose a Unity Catalog catalog/schema if your workspace has Unity Catalog enabled (`main.i4_medallion` for example), or a Hive Metastore target database if not.
4. **Pipeline mode**: **Triggered** (runs once per invocation, matches ADF's scheduling model — this is the Lakeflow equivalent of the `availableNow=True` choice from subtopic 9; do **not** choose "Continuous" for this exercise, same cost reasoning as subtopic 9's gotcha).
5. Compute: smallest available (1 worker minimum or serverless if your workspace supports Lakeflow serverless — check current availability, as this varies by region/workspace tier).
6. **Create**, do **not** run yet from this screen.

**Step 3 — Wrap it in a Databricks Job "Pipeline task":**
1. Databricks → **Workflows** → **Jobs** → **Create Job**. Name: `job_i4_dlt_orders`.
2. **Task 1**: name `run_dlt_pipeline`, **Type: Pipeline** (not Notebook) → select `pl_dlt_i4_orders`. No cluster config needed here — Lakeflow manages its own compute independently of this Job task's settings.
3. Save.

**Step 4 — Trigger from ADF (identical mechanism to subtopic 7):**
1. In ADF, new pipeline `PL_I4_trigger_dlt_orders` → **Databricks** activity, run type **Job**, linked service `LS_Databricks_dbwAdfLearningDev`, **Job** = `job_i4_dlt_orders`.
2. **Publish**, **Trigger now**. Watch ADF poll until the wrapped Lakeflow pipeline update finishes; then go inspect the **Lakeflow pipeline's own graph/event-log UI** in Databricks to see the declarative DAG, DQ metrics (dropped-row counts per named expectation), and lineage — a materially richer observability picture than anything subtopics 5/9/11's imperative notebooks gave you "for free."

### 12.5 EDGE CASES & GOTCHAS
- **Mistake:** trying to call the Lakeflow pipeline **directly** from ADF's Databricks activity as if it were a Notebook — there is no "Pipeline" run type on the ADF Databricks activity itself; the **Job → Pipeline task wrapping in Step 3 is mandatory**, not an alternative approach.
- **Gotcha:** **retry double-counting, again — but worse here.** Lakeflow pipelines have their **own** default update-retry behavior (documented as up to 5 automatic retries on failure) independent of both the wrapping Job's retry policy *and* ADF's activity retry policy — meaning a genuinely broken pipeline could be retried by **three independent layers** if you're not careful. Databricks' own guidance (confirmed directly from current documentation) explicitly recommends tuning `pipelines.numUpdateRetryAttempts` down and setting ADF's activity retry to 0, exactly the same discipline as subtopic 7's gotcha, now compounded by a third layer.
- **Interview question:** *"Given everything in this module, when would you choose imperative notebooks (subtopics 5/9/11) over a Lakeflow Declarative Pipeline (subtopic 12) for a new Bronze/Silver/Gold build?"* Strong answer: Lakeflow shines when your transformations map cleanly onto **table-dependency DAGs with straightforward per-table DQ rules** — it eliminates huge amounts of boilerplate (streaming state management, DQ bookkeeping, dependency ordering) for that shape of problem. Imperative notebooks remain the better choice when transformation logic needs **complex custom branching, external API calls mid-transform, non-tabular outputs, or integration with existing non-DLT-aware code/libraries** that don't fit Lakeflow's declarative table model cleanly. Recognizing this as a **workload-shape decision, not "old way vs. new way,"** is the senior-level framing interviewers want to hear.

---

## END-OF-MODULE: Cleanup / Pause Steps (Conventions File Section 5)

⚠️ Do these **now**, in order, to stop all billing from this module before you close your laptop.

1. **Terminate any running Databricks cluster:** Databricks UI → **Compute** → select `cl-i4-interactive` (and any ad-hoc clusters) → **Terminate** if not already auto-terminated. Confirm status shows "Terminated," not just "Idle."
2. **Delete completed job-cluster artifacts:** job clusters (from `LS_Databricks_dbwAdfLearningDev` runs) auto-terminate on their own — nothing to do, but verify in **Compute** → job clusters list that none show "Running" from a stuck/hung pipeline run.
3. **Pause/disable any ADF triggers** you created for this module (you likely only used manual "Trigger now"/Debug in this module, but double-check): ADF Studio → **Manage** → **Triggers** → confirm none are in **Started** state unless you intend them to keep running unattended.
4. **Delete practice quarantine/test data** if you don't need it for review: `silver/I4-medallion-orchestration/orders_quarantine/` — optional, low storage cost, but good hygiene.
5. **Decide on the Databricks workspace itself:** unlike a cluster, the **workspace** (`dbw-adf-learning-dev`) itself is **not** billable while idle — you may leave it provisioned for the next module (I5+ will very likely reuse it) rather than deleting and re-provisioning. Only delete it if you're pausing your learning long-term and want zero residual Azure footprint.
6. **Revoke the PAT** if this was meant to be short-lived beyond this session: Databricks → **Settings** → **Developer** → **Access tokens** → revoke `adf-linked-service-i4` if you generated a fresh one you don't plan to keep using next module (or simply let its 30-day expiry from Step 4.4 handle it).

---

## END-OF-MODULE: Git Export, Commit, and PR Steps

```bash
# From your local clone, still on feature/I4-medallion-orchestration

# 1. Export ADF pipeline JSON (if not using Git-mode direct publish):
#    ADF Studio > Manage > ARM Template > Export ARM Template
#    Save the downloaded zip's contents into:
mkdir -p modules/I4-medallion-orchestration/arm
# unzip the exported ARM template files into that folder

# 2. Export/copy Databricks notebook source files
mkdir -p modules/I4-medallion-orchestration/notebooks
# Databricks Workspace > right-click each notebook > Export > Source File (.py)
# Save each of: nb_i4_bronze_load_orders.py, nb_i4_silver_load_orders.py,
#   nb_i4_gold_load_orders.py, nb_i4_autoloader_bronze_orders.py,
#   dlt_i4_orders_pipeline.py, bronze_load_orders.py (the standalone script)
# into modules/I4-medallion-orchestration/notebooks/

# 3. Add a README summarizing the module (recommended, matches your conventions file's intent)
cat > modules/I4-medallion-orchestration/README.md << 'EOF'
# Module I4 — Medallion Architecture Orchestration with ADF & Databricks
Pipelines: PL_I4_land_raw_orders, PL_I4_bronze_orders, PL_I4_silver_orders,
PL_I4_gold_orders, PL_I4_master_medallion_orders, PL_I4_trigger_bronze_job,
PL_I4_autoloader_bronze_orders, PL_I4_trigger_dlt_orders
Databricks: job_i4_bronze_load_orders, job_i4_dlt_orders, pl_dlt_i4_orders (Lakeflow)
EOF

# 4. Stage, commit, push
git add modules/I4-medallion-orchestration/
git commit -m "I4: medallion orchestration - ADF + Databricks Bronze/Silver/Gold with DQ gates and Lakeflow DLT"
git push origin feature/I4-medallion-orchestration

# 5. Open PR into main (GitHub CLI, or do this in the GitHub UI)
gh pr create \
  --base main \
  --head feature/I4-medallion-orchestration \
  --title "I4: Medallion Architecture Orchestration with ADF & Databricks" \
  --body "Covers all 12 I4 subtopics: linked service, Notebook/Jar/Python activities, Job triggering, parameter passing, Auto Loader, Execute Pipeline chaining, DQ gates, and Lakeflow Declarative Pipeline orchestration."

# 6. After review/merge, clean up locally
git checkout main
git pull origin main
git branch -d feature/I4-medallion-orchestration
```

---

## MASTERY CHECK

### Full Recap — All 12 Subtopics Covered

1. ✅ Medallion architecture: ADF's role as ingestion/orchestration layer
2. ✅ Landing zone design & raw file ingestion pipeline
3. ✅ Bronze layer load pipeline pattern
4. ✅ Databricks linked service (interactive cluster vs job cluster vs SQL warehouse)
5. ✅ Databricks Notebook activity
6. ✅ Databricks Jar / Python activity
7. ✅ Triggering a Databricks Job/Workflow from ADF
8. ✅ Passing parameters into notebooks
9. ✅ Orchestrating Auto Loader ingestion via an ADF-triggered notebook
10. ✅ Chaining Bronze → Silver → Gold via Execute Pipeline dependencies
11. ✅ End-to-end medallion pipeline with data-quality gates
12. ✅ Orchestrating a Lakeflow Declarative Pipeline (DLT) run from ADF

### Practice Target Artifact (from your roadmap)
**Build: 1 full medallion pipeline (raw → bronze → silver → gold) orchestrating ADF + Databricks.**

You already built this across Parts 1–4 as `PL_I4_master_medallion_orders` (Execute Pipeline-chained) — as your self-check, rebuild it **once more from memory**, end-to-end, without re-reading these files, using `p_batch_date = 2026-01-07` (the untested third day in your sample CSV, which is fully clean data) to confirm the whole chain runs green with zero quarantined rows.

### 15 Unseen Scenario-Based Practice Questions (no answers shown — self-test)

1. Your `PL_I4_master_medallion_orders` pipeline shows Bronze and Silver succeeded, but Gold is grayed out and never ran, even though there's no visible error anywhere. What are the two most likely causes, and how would you check for each?
2. A teammate proposes eliminating the Silver layer entirely — writing DQ-gated data straight from Bronze into Gold aggregates — to "save a step." What production risks does this introduce?
3. You need this pipeline to process 5 different source tables (orders, customers, products, returns, payments), each with its own Bronze/Silver/Gold notebooks. Would you build 5 separate master pipelines, or 1 parameterized master pipeline with a metadata-driven loop? Justify your choice.
4. Your Databricks linked service is configured with "New job cluster," and you notice every pipeline run takes at least 7 minutes even when there's only 1 new row to process. Name two distinct ways to reduce this without switching to an always-on interactive cluster.
5. How would you modify the Silver DQ-gate notebook so that instead of a hard fail/pass threshold, it sends a warning-level Teams notification at 10% bad-ratio but only hard-fails at 30%?
6. Explain, in your own words, why the Databricks linked service's "cluster" configuration is functionally irrelevant when the ADF activity's run type is set to "Job."
7. You promote this pipeline from dev to a production Databricks workspace. List every hard-coded value in the notebooks and ADF pipelines from this module that would break if not properly parameterized/environment-aware.
8. A file lands in the raw zone with a completely different schema (missing the `country` column). Trace exactly what happens at each layer: Bronze, Silver, Gold — where does this most likely surface as a visible failure, and where might it fail silently instead?
9. What is the specific difference between how `@dlt.expect_or_drop` and `@dlt.expect_or_fail` would each handle the same bad row, and when would you choose one over the other for a real "negative quantity" rule?
10. Your ADF activity retry is set to 3, and the Databricks Job it triggers has its own retry set to 5. Walk through the worst-case number of actual Databricks runs that could occur for one genuinely persistent failure, and explain why this matters for cost.
11. Why is `checkpointLocation` alone not sufficient to guarantee correctness if two different Auto Loader notebooks (by mistake) are both configured to write to the same Bronze Delta table using two different checkpoint paths?
12. Describe how you would backfill 30 days of historical data through this entire medallion chain without manually triggering the master pipeline 30 times by hand.
13. Where exactly would you add a step to alert your team the moment a Silver DQ gate fails, and why does connecting it to the Execute Pipeline's Failure path (rather than the individual notebook) matter?
14. You're asked in an interview: "Why not just use Databricks Workflows for everything and skip ADF entirely?" Give a genuine, non-dismissive answer that acknowledges when that alternative is actually reasonable.
15. Your Gold table `gold_daily_revenue_by_country` shows a revenue number that seems too low for `2026-01-06`. Walk through, layer by layer, exactly where you'd look first to diagnose whether this is a DQ-gate artifact (rows correctly quarantined) versus an actual pipeline bug.

### "You Are Ready for the Next Module If…" Checklist

- [ ] You can explain, without notes, why ADF orchestrates and Databricks transforms — and can name one production risk of blurring that line.
- [ ] You have personally watched a pipeline run **fail** because of the DQ gate (not just succeed) — if you haven't seen `p_batch_date = 2026-01-06` actually fail in your own Monitor tab, go trigger it now before moving on.
- [ ] You can explain the difference between New Job Cluster and Existing Interactive Cluster well enough to justify which one belongs in a production nightly pipeline vs. your own dev loop.
- [ ] You understand why retry settings must be coordinated across ADF, Databricks Jobs, and (if used) Lakeflow pipelines — not set independently in each.
- [ ] You can sketch, from memory, the shape of `PL_I4_master_medallion_orders` (three Execute Pipeline activities, Success-chained) on a whiteboard.
- [ ] You have run the full cleanup checklist above and confirmed (in the Azure Portal cost view or Databricks Compute tab) that nothing from this module is still running/billing.
- [ ] Your `feature/I4-medallion-orchestration` branch is merged into `main`, and your local `main` is up to date.

---

**Module I4 complete.** When ready, provide the next module's roadmap details (module code, purpose, subtopics, practice target) and I'll begin I5 following the exact same structure.
