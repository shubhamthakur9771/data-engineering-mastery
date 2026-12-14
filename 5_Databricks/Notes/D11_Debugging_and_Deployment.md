# D11. Debugging & Deployment (Advanced)
### Complete Guide — Beginner to Databricks Certified Data Engineer Professional Level

> **How to use this doc:** Each subtopic follows **What → Why → Where else (ADF/PySpark reference) → How (code/config) → Edge Cases → Exam Traps**. Everything is runnable/practiceable on **Databricks Free Edition** or **local PySpark + Jupyter** unless explicitly marked `[PAID/WORKSPACE-ONLY]`, in which case a theory walkthrough with example is given instead.

---

## Table of Contents
1. [Debugging Failing Spark Jobs on Databricks](#1)
2. [Handling Skewed Joins in Production](#2)
3. [Deploying via Databricks Asset Bundles (DABs) Across Environments](#3)
4. [Staged / Blue-Green Rollout Concepts for Pipelines](#4)
5. [Rollback Strategies](#5)
6. [Production Testing Strategies](#6)
7. [Handling Schema Drift in Production](#7)
8. [10 Debugging Case Studies (Logs → Diagnosis → Fix)](#8)
9. [Worked Scenario: Safe Rollout/Rollback Plan Design](#9)
10. [Free Edition vs Local — What Works Where](#10)
11. [Master Edge-Case Cheat Sheet](#11)
12. [Exam Traps Summary](#12)

---

<a name="1"></a>
## 1. Debugging Failing Spark Jobs on Databricks

### 1.1 Reading Stack Traces & the Spark UI

**What:** A failed Databricks job/notebook cell surfaces a **Python traceback wrapping a JVM exception**
(most commonly `Py4JJavaError`). The real cause is buried inside the JVM stack trace, not the top Python line.

**Why:** PySpark is a thin Python wrapper around the JVM-based Spark engine — your DataFrame code is lazily
translated into a physical execution plan that runs on the JVM; errors during **execution** (as opposed to
**plan construction**) surface as Java exceptions wrapped by Py4J.

**How to read one (structure, top to bottom of a typical error):**
```
Py4JJavaError: An error occurred while calling o123.collectToPython.
: org.apache.spark.SparkException: Job aborted due to stage failure:
Task 45 in stage 12.0 failed 4 times, most recent failure: Lost task 45.3 in stage 12.0
(executor 7): org.apache.spark.memory.SparkOutOfMemoryError: Unable to acquire 65536 bytes of memory...
    at org.apache.spark.memory... (JVM internals — usually not useful)
    ...
Caused by: java.lang.OutOfMemoryError: Java heap space
```
**Reading order that matters:**
1. **"Job aborted due to stage failure"** → tells you it's a genuine execution failure, not a driver-side coding bug.
2. **"Task X in stage Y failed N times"** → `N` retry attempts happened (default `spark.task.maxFailures=4`); repeated failure across different executors = **systemic** issue (data skew, bad record, resource limit), not a one-off transient issue.
3. **The innermost `Caused by:`** → the actual root exception (`OutOfMemoryError`, `NullPointerException`, a UDF's Python exception, etc.) — always scroll to the bottom-most "Caused by" chain first.
4. **Spark UI → Stages tab → click the failed stage → check the "failure reason" + task duration/shuffle-read skew histogram** — this visually confirms skew vs OOM vs bad-record issues far faster than reading raw logs.

**Where else (ADF reference):** ADF's "Error" tab on a failed pipeline run gives a single high-level error message with limited internals; Spark's stack trace + Spark UI is far more granular — think of the Spark UI as the equivalent of drilling into an ADF activity's "Input/Output/Details" JSON, but with live task-level metrics, DAG visualization, and per-executor logs.

**Edge Cases:**
- The **line number in the Python traceback** often points to the `.collect()`/`.show()`/`.write()` call that **triggered** execution (an action), not the transformation that actually caused the failure — because of **lazy evaluation**, the buggy `.withColumn()` or `.filter()` from 10 cells earlier only executes when an action is finally called.
- A UDF's internal Python exception is wrapped **twice** — once by the JVM executor catching the Python worker's failure, and again by Py4J on the driver — read past both wrapper layers to find your actual Python `Traceback (most recent call last)` embedded inside.
- `AnalysisException` (thrown at **query-plan** time, before any job runs — e.g., a missing column) is fundamentally different from `SparkException`/`Py4JJavaError` (thrown at **execution** time) — the exam tests this distinction: analysis errors mean your code/schema is wrong; execution errors mean data/resources caused a runtime failure.

**Exam Trap:** Given a stack trace, identify whether the failure is a **driver-side** issue (e.g., `collect()` bringing too much data to the driver → driver OOM) vs an **executor-side** issue (task-level OOM on a specific stage/skewed partition) — the fix differs completely (see §1.2 vs §1.3).

---

### 1.2 Driver Out-Of-Memory (OOM)

**What:** The **driver JVM** runs out of heap memory. The driver holds: the SparkContext, the DAG scheduler,
broadcast variables staged for distribution, and the result of any action that pulls data to a single machine
(`.collect()`, `.toPandas()`, `driver.get()` in notebooks, `display()` on very large results).

**Common Causes (ranked by frequency in real production incidents):**
1. `.collect()` / `.toPandas()` on a large DataFrame — pulls the **entire** result set into driver memory.
2. Broadcasting a table that's larger than expected (`broadcast()` hint or auto-broadcast threshold misconfigured) — broadcast payload is staged in driver memory before distribution.
3. Accumulating too many small objects on the driver across a long-running loop (e.g., appending to a Python list inside a `for` loop over thousands of DataFrame partitions).
4. Very large **query plans** — thousands of chained transformations/unions build an enormous logical plan the driver must optimize/serialize.

**Diagnosis:**
```
Caused by: java.lang.OutOfMemoryError: Java heap space
    at ... org.apache.spark.sql.execution.SparkPlan.executeCollect ...
```
The presence of `executeCollect` (or `toPandas`/`collect` in the trace) strongly signals a **driver-side** OOM, as opposed to a task-level `SparkOutOfMemoryError` inside a `Task X in stage Y` context (executor-side, §1.3).

**Fix:**
- Avoid `.collect()`/`.toPandas()` on large data — use `.write` to persist results, or sample (`.limit(n)`) before collecting for inspection.
- Increase driver memory (`spark.driver.memory`) only as a last resort — treat it as a symptom fix, not a root-cause fix.
- Explicitly disable/limit auto-broadcast: `spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)` if broadcasting an unexpectedly large table, or use `.hint("broadcast")` only on genuinely small tables.
- Use `spark.sql.execution.arrow.pyspark.enabled=true` for more memory-efficient `.toPandas()` conversions (still not a substitute for avoiding large collects).

**Edge Cases:**
- On **Databricks single-node / serverless / Free Edition clusters**, driver and executor share the SAME machine, so a driver OOM and an executor OOM can look deceptively similar in symptoms — always check the stack trace's origin (`executeCollect` vs a `Task` reference) rather than assuming based on cluster type.
- `display()` in a Databricks notebook internally limits result rows (default ~1000), so it rarely causes driver OOM the way raw `.collect()` does — but chaining `display(df.toPandas())` defeats this protection entirely.

**Exam Trap:** "A job fails with OOM only when a specific action is called, and the stack trace mentions `collect`" → **driver OOM**, fix = avoid the collect / write to storage instead, not "add more executors."

---

### 1.3 Executor Loss / Executor OOM

**What:** A **task** running on an executor exceeds its allotted memory (execution + storage memory within
the JVM heap, per Spark's unified memory model) and either the task fails with `SparkOutOfMemoryError`, or the
entire executor JVM crashes/is killed by YARN/the cluster manager (`ExecutorLostFailure`).

**Common Causes:**
1. **Data skew** — one partition/task processes far more data than others (see §2 in depth).
2. Insufficient `spark.executor.memory` for the partition sizes being processed (especially after a wide shuffle).
3. A UDF (especially a Python UDF) with a memory leak or that materializes large intermediate Python objects per row.
4. Too few partitions for the data volume (large partitions overload individual tasks) — often from insufficient `.repartition()` after a heavy filter/union, or reading a small number of very large source files.
5. Cluster autoscaling removing executors mid-job (spot/preemptible instance eviction) — shows as `ExecutorLostFailure (executor X exited caused by one of the running tasks) Reason: Executor heartbeat timed out` or a cloud-provider preemption reason.

**Diagnosis:**
```
org.apache.spark.SparkException: Job aborted due to stage failure: Task 212 in stage 8.0 failed 4 times,
most recent failure: Lost task 212.3 in stage 8.0 (executor 14): ExecutorLostFailure (executor 14 exited
caused by one of the running tasks) Reason: Container killed by YARN for exceeding memory limits.
12.4 GB of 12 GB physical memory used.
```
Key signals: **"Container killed... exceeding memory limits"** = executor OOM (as opposed to `SparkOutOfMemoryError`
inside the Spark JVM heap itself, which is a slightly different flavor — Spark ran out of its own managed memory
before the container limit was even hit, often due to too little `spark.executor.memory` relative to `spark.executor.memoryOverhead`).

**Fix:**
- **Increase executor memory** (`spark.executor.memory`) and/or **`spark.executor.memoryOverhead`** (off-heap overhead — a very common professional-exam knob, default ~10% of executor memory, often needs bumping for Python UDF-heavy or shuffle-heavy workloads).
- **Increase partition count** — `spark.sql.shuffle.partitions` (default 200) is frequently too low/high for actual data volume; use `.repartition(n)` strategically, or enable **Adaptive Query Execution (AQE)** (`spark.sql.adaptive.enabled=true`, default `true` on recent Databricks Runtimes) which dynamically coalesces/splits shuffle partitions at runtime.
- **Fix data skew** at the source (see §2).
- For Python UDFs: prefer **Pandas UDFs (vectorized UDFs)** over row-at-a-time Python UDFs — far more memory- and CPU-efficient because they operate on Arrow-backed batches instead of one Python object per row.

**Edge Cases:**
- `Lost task X in stage Y (executor Z)` repeated across **different** executor IDs for the **same task index** strongly implicates the **specific partition's data** (skew or a poison-pill record) rather than a generic cluster resource shortage — if it were a resource shortage, you'd expect random tasks to fail, not consistently the same task index.
- **Spot/preemptible instance loss** (`ExecutorLostFailure ... caused by one of the running tasks` combined with cloud-provider-specific preemption messages) is often **not a code problem at all** — mitigated by configuring on-demand instances for driver + a portion of executors, or increasing `spark.task.maxFailures` tolerance, not by "optimizing the query."
- Executor loss due to **long GC pauses** (visible in Spark UI's executor GC time metric) suggests memory pressure from too many small objects or an inefficient caching strategy — check `.cache()`/`.persist()` usage; unnecessary or overly broad caching is a common root cause.

**Exam Trap:** Differentiate "Container killed by YARN for exceeding memory limits" (fix: raise `memoryOverhead`/`executor.memory`, or reduce partition size) from "SparkOutOfMemoryError: Unable to acquire memory" (fix: reduce partition size via more partitions/AQE, or address skew) — both are memory issues but point to different config knobs.

---

<a name="2"></a>
## 2. Handling Skewed Joins in Production

### What
**Data skew** occurs when one or a few partition keys have disproportionately more rows than others (e.g., a
`customer_id` that appears in 40% of all rows due to a "default"/"unknown" placeholder value). During a
`groupBy` or `join` that shuffles data by key, the task(s) handling that key become massive stragglers —
often causing the symptoms in §1.3 (executor OOM, one task running far longer than all others).

### Why It Happens in Joins Specifically
A standard **sort-merge join** or **shuffle-hash join** redistributes both sides of the join by the join key's
hash — if a key is skewed, **all** rows for that key land in the **same** reducer task on both sides, no matter
how many partitions you configure overall.

### Diagnostic Signals
- Spark UI → Stage detail → task duration/shuffle-read-size histogram shows one or a few tasks taking
  **10-100x longer** or reading **10-100x more shuffle data** than the median task.
- Job "hangs" at "99% complete" for a very long time — classic skew symptom (all tasks finish except 1-2 stragglers).

### Fixes (in order of preference for the professional exam)

**1. Adaptive Query Execution (AQE) Skew Join Optimization — the modern, preferred fix**
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")               # default true on recent DBR
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")      # default true when AQE is on
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
```
**Why:** AQE detects skewed partitions **at runtime** (using actual shuffle statistics, not static estimates)
and automatically **splits** the oversized partition into smaller sub-partitions, processed by multiple tasks in
parallel — with zero code changes needed. This is the professional-exam's "default correct answer" for most
skew scenarios on modern Databricks Runtimes.

**2. Broadcast Join (when one side is genuinely small)**
```python
from pyspark.sql.functions import broadcast
result = large_df.join(broadcast(small_df), on="key")
```
**Why:** Eliminates the shuffle entirely for the small side — no skew possible since there's no shuffle-based
key redistribution for that side. Only viable when the smaller table fits comfortably in each executor's memory
(default auto-broadcast threshold: `spark.sql.autoBroadcastJoinThreshold = 10MB`, configurable).

**3. Salting (manual technique — still tested even though AQE reduces the need for it)**
```python
from pyspark.sql.functions import concat, lit, floor, rand

SALT_BUCKETS = 10

# Salt the skewed side: spread the hot key across N synthetic sub-keys
salted_large = large_df.withColumn("salt", floor(rand() * SALT_BUCKETS)) \
                        .withColumn("salted_key", concat("join_key", lit("_"), "salt"))

# Explode the small side: replicate each row N times, once per possible salt value
from pyspark.sql.functions import explode, array
salted_small = small_df.withColumn("salt", explode(array([lit(i) for i in range(SALT_BUCKETS)]))) \
                        .withColumn("salted_key", concat("join_key", lit("_"), "salt"))

result = salted_large.join(salted_small, on="salted_key")
```
**Why:** Manually distributes a hot key's rows across multiple synthetic sub-keys so no single reducer task gets
overloaded. **Trade-off:** the smaller side must be replicated `SALT_BUCKETS` times, increasing its shuffle size —
only worth it when the "small" side is small enough that replication is cheap.

**4. Isolate and handle the skewed key(s) separately**
```python
skewed_keys = ["UNKNOWN", "DEFAULT_CUST"]
skewed_part = large_df.filter(col("join_key").isin(skewed_keys))
normal_part = large_df.filter(~col("join_key").isin(skewed_keys))

# Broadcast join (or salted join) just for the skewed keys; regular join for the rest
result_skewed = skewed_part.join(broadcast(small_df.filter(col("join_key").isin(skewed_keys))), "join_key")
result_normal = normal_part.join(small_df, "join_key")
final = result_skewed.unionByName(result_normal)
```
**Why:** Useful when only a handful of specific keys (often known "junk"/placeholder values) cause skew —
targeted handling avoids the overhead of salting the entire dataset.

### Where else (ADF reference)
ADF has no direct equivalent concept (it doesn't execute distributed joins itself — it orchestrates, and any
skew would occur *inside* whatever compute engine — e.g., a Databricks activity — it calls). This is a
Spark-execution-engine-specific concern.

### Edge Cases
- AQE's skew-join optimization only triggers for **sort-merge joins** on **shuffled** data — it does not apply
  to broadcast joins (which have no shuffle skew concern by nature) or to skew in a plain `groupBy` without a
  join (a related but separate AQE feature, "coalesce shuffle partitions," handles some `groupBy` imbalance).
- Salting requires you to salt **and later un-salt/re-aggregate** correctly if the operation is a `groupBy`
  after the join — forgetting to strip the salt column before final aggregation is a common bug.
- Skew caused by **NULL** keys is a special, very common case in production — NULLs often hash to the same
  partition and can dominate a join; consider filtering/handling NULL keys separately before joining.
- Increasing `spark.sql.shuffle.partitions` alone does **not** fix skew (all the skewed key's rows still land in
  one task regardless of total partition count) — a very common wrong-answer distractor on the exam.

### Exam Trap
"Job hangs at 99% with one very long-running task; `spark.sql.shuffle.partitions` was already increased to 800
with no improvement" → correct diagnosis is **data skew**, and the correct fix is **AQE skew join handling or
salting**, NOT further increasing partition count.

---

<a name="3"></a>
## 3. Deploying via Databricks Asset Bundles (DABs) Across Environments

### What
**Databricks Asset Bundles (DABs)** are a YAML-based, source-controlled framework (built on Terraform under the
hood) for defining and deploying Databricks resources — jobs, pipelines (DLT), notebooks, ML models — as code,
across multiple environments (dev/staging/prod) with a single CLI-driven workflow. This is Databricks' answer
to "infrastructure as code" for data/ML workloads.

### Why
- Eliminates manual, click-through configuration of jobs/pipelines per environment (error-prone, not version-controlled).
- Enables **CI/CD**: bundle definitions live in Git, get code-reviewed, and are deployed via pipelines (GitHub Actions, Azure DevOps, etc.) — directly analogous to how you'd manage ADF's ARM templates / Bicep for promoting pipelines across dev/test/prod.
- Supports **environment-specific overrides** (different cluster sizes, schedules, catalogs per target) from one shared base definition — reducing config drift.

### Where else (ADF reference)
DABs ≈ **ADF's ARM template / Azure DevOps release pipeline** promotion pattern (parameterized deployment across
Dev → Test → Prod resource groups/data factories), but scoped to Databricks resources and using YAML + the
`databricks` CLI instead of ARM JSON + Azure DevOps release definitions.

### Core File Structure
```
my_project/
├── databricks.yml              # root bundle config: name, targets, includes
├── resources/
│   ├── ingestion_job.yml       # job definition (tasks, cluster, schedule)
│   └── dlt_pipeline.yml        # DLT pipeline definition
├── src/
│   └── ingestion_notebook.py
└── tests/
    └── test_transformations.py
```

**`databricks.yml` (simplified example):**
```yaml
bundle:
  name: sales_analytics_pipeline

include:
  - resources/*.yml

variables:
  catalog:
    description: "Unity Catalog name for this environment"

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-dev-workspace.azuredatabricks.net
    variables:
      catalog: dev_catalog
    run_as:
      user_name: me@company.com

  staging:
    mode: production
    workspace:
      host: https://adb-staging-workspace.azuredatabricks.net
    variables:
      catalog: staging_catalog

  prod:
    mode: production
    workspace:
      host: https://adb-prod-workspace.azuredatabricks.net
    variables:
      catalog: prod_catalog
    run_as:
      service_principal_name: sp-prod-pipeline
```

**`resources/ingestion_job.yml`:**
```yaml
resources:
  jobs:
    sales_ingestion_job:
      name: "sales_ingestion_job_${bundle.target}"
      tasks:
        - task_key: ingest
          notebook_task:
            notebook_path: ../src/ingestion_notebook.py
            base_parameters:
              catalog: ${var.catalog}
          new_cluster:
            spark_version: "15.4.x-scala2.12"
            node_type_id: "Standard_DS3_v2"
            num_workers: 2
      schedule:
        quartz_cron_expression: "0 0 3 * * ?"
        timezone_id: "UTC"
```

### Key CLI Commands
```bash
databricks bundle validate -t dev          # validate config (schema/reference checks) for a target
databricks bundle deploy -t dev            # deploy resources to the "dev" target workspace
databricks bundle run sales_ingestion_job -t dev   # trigger a run in that environment
databricks bundle deploy -t prod           # promote the SAME source-controlled definition to prod
databricks bundle destroy -t dev           # tear down dev resources
```

### `[PAID/WORKSPACE-ONLY]` Note
DABs require CLI access to a **real Databricks workspace** with appropriate permissions (and typically a
**service principal** for prod deployments) — this cannot be meaningfully practiced with plain local PySpark.
**On Databricks Free Edition**, you *can* install the `databricks` CLI locally, authenticate to your Free
Edition workspace, and practice `bundle validate`/`bundle deploy`/`bundle run` against a single-target
("dev"-only) bundle — multi-environment promotion (dev→staging→prod) is a **theory-only** concept for Free
Edition users since it typically provides only one workspace.

### Edge Cases
- `mode: development` vs `mode: production` in a target changes DAB's default behavior significantly:
  development mode prefixes resource names with the deploying user and pauses schedules/triggers by default
  (so iterating in dev doesn't spam production-like runs); production mode does not.
- Variables (`${var.catalog}`) allow the **same YAML job definition** to point at different Unity Catalog
  catalogs/schemas per environment — a core professional-exam pattern for environment promotion without
  duplicating job logic.
- `run_as` differs meaningfully between dev (your own user identity) and prod (a **service principal**) — using
  a personal identity for production deployments is an anti-pattern the exam may test you to identify and correct.
- Bundle deployments are **idempotent** — re-running `bundle deploy` against the same target with unchanged
  YAML makes no changes; this is what enables safe, repeatable CI/CD promotion.
- Secrets (DB passwords, API keys) should **never** be hardcoded in `databricks.yml` — reference Databricks
  **Secret Scopes** instead (`{{secrets/scope/key}}` syntax in job configs).

### Exam Trap
"How do you promote the exact same pipeline logic from dev to prod with different cluster sizes and catalog
names, without duplicating YAML?" → Use **bundle `targets`** with environment-specific **variable overrides**,
not separate copies of the job definition file.

---

<a name="4"></a>
## 4. Staged / Blue-Green Rollout Concepts for Pipelines

### What
Deployment strategies that reduce the risk of a pipeline change breaking production by **not** switching 100%
of traffic/processing to the new version all at once.

| Strategy | How it works | Data-pipeline analogy |
|---|---|---|
| **Staged rollout (canary)** | Deploy the new pipeline version to process a **subset** first (e.g., one partition, one region, or a % of incoming data), validate results, then gradually expand to 100%. | Run the new transformation logic against yesterday's data (or one table partition) into a **shadow/parallel output table**, compare row counts/aggregates against the current production output before cutting over fully. |
| **Blue-Green deployment** | Two fully separate, parallel environments ("blue" = current production, "green" = new version) run **simultaneously**; traffic/consumption is switched from blue to green only after green is fully validated; blue is kept warm for instant rollback. | Maintain two Delta tables (or two DLT pipelines) — `sales_gold_v1` (blue, currently used by BI dashboards) and `sales_gold_v2` (green, new logic) — run both in parallel, validate `v2`'s output against `v1` and business expectations, then repoint downstream consumers (dashboards, `MERGE` jobs, other pipelines) from `v1` to `v2` only once confident. |

### Why
- Data pipeline bugs are often **silent** (wrong numbers, not a crash) — a staged/blue-green approach gives you
  a validation window with **real production data** before the bug reaches BI dashboards/downstream ML models,
  which a simple "deploy and hope" approach doesn't provide.
- Enables **instant rollback** (in blue-green) by simply repointing consumers back to the still-running "blue"
  environment — much faster than redeploying old code.

### Where else (ADF reference)
Conceptually similar to maintaining **two versions of an ADF pipeline** publishing to two different sink tables,
validating the new one's output via a data-comparison pipeline, then repointing downstream Power BI datasets —
the underlying principle (parallel-run-then-cutover) is identical; only the tooling differs.

### Databricks-Specific Implementation Techniques
1. **Delta table shadow-write + compare:**
```python
# Write new logic's output to a shadow table
new_output_df.write.format("delta").mode("overwrite").saveAsTable("catalog.schema.sales_gold_v2_shadow")

# Compare against production
prod_df = spark.table("catalog.schema.sales_gold_v1")
shadow_df = spark.table("catalog.schema.sales_gold_v2_shadow")

diff_count = prod_df.exceptAll(shadow_df).count() + shadow_df.exceptAll(prod_df).count()
print("Row-level differences:", diff_count)
```
2. **DAB `targets` per rollout stage** — deploy the new pipeline version first to a "canary" target/job that
   processes a limited scope, validated separately from the full-production job.
3. **DLT pipeline "development" mode + a separate "production" pipeline** — Delta Live Tables natively supports
   running the same pipeline definition in `development` mode (faster iteration, no retries) vs `production`
   mode (full retries, table-level protections) — a lightweight staged-validation pattern before promoting.
4. **Views as an abstraction layer for instant cutover:** point a stable **view name** (`sales_gold`) that BI
   tools query at whichever underlying table (`sales_gold_v1` or `sales_gold_v2`) is currently "live" —
   switching the view's definition is a single, near-instant `CREATE OR REPLACE VIEW` statement, giving you
   blue-green cutover without touching every downstream consumer's connection string.

### Edge Cases
- Shadow/parallel runs **double compute cost** for the validation period — a deliberate, temporary trade-off
  for safety, not a permanent architecture; the exam may test whether you correctly identify this cost trade-off.
- Blue-green for **stateful streaming pipelines** is harder than for batch: you generally cannot "replay" a
  stream from two different checkpoint states cheaply — practical approach is running the new streaming version
  against a **fresh checkpoint on historical/replayed data** first (e.g., via Auto Loader re-pointed at an
  archival copy of source files) before cutting the live stream over.
- Canary rollout on a **subset of partitions** requires your pipeline logic to be safely re-runnable on just
  that subset without side effects on the rest of the table (favor `MERGE`/partition-overwrite patterns over
  full-table overwrites for this reason).

### Exam Trap
"How do you validate a new transformation logic against production data with zero risk to current BI dashboards,
and allow instant rollback if needed?" → **Blue-green via a shadow table + view-based cutover**, not "just
deploy the new logic directly to the existing production table."

---

<a name="5"></a>
## 5. Rollback Strategies

### 5.1 Delta Lake Time Travel — Data Rollback

**What:** Every write to a Delta table creates a new, immutable **transaction log version**. You can query — or
**restore** — any prior version.

```python
# Query a prior version (read-only inspection)
spark.read.format("delta").option("versionAsOf", 42).table("catalog.schema.sales_gold").show()
spark.read.format("delta").option("timestampAsOf", "2026-09-20").table("catalog.schema.sales_gold").show()

# Full rollback: restore the table itself to a prior version
spark.sql("RESTORE TABLE catalog.schema.sales_gold TO VERSION AS OF 42")
```

**Why:** If a bad job run corrupts/overwrites a production table with wrong data, `RESTORE TABLE` reverts the
table's current state to a known-good version **almost instantly** (it's a metadata operation referencing
existing data files, not a full data rewrite) — dramatically faster than restoring from an external backup.

**Edge Cases:**
- Time travel is bounded by **data retention settings** (`delta.deletedFileRetentionDuration`, default 7 days)
  and whether **`VACUUM`** has already permanently deleted old data files — `VACUUM`-ed versions **cannot** be
  restored even though the transaction log entry might still reference them. A very common exam trap: "why did
  `RESTORE TABLE TO VERSION AS OF X` fail?" → likely because `VACUUM` already removed the underlying files for
  that version.
- `RESTORE` itself creates a **new** transaction log version (it doesn't "delete history") — so you can restore
  forward again to undo a bad restore, too.
- Time travel via `versionAsOf`/`timestampAsOf` works for **reads only**; `RESTORE TABLE` is what actually
  changes the table's current live state — don't confuse read-only historical queries with an actual rollback.

### 5.2 Job/Code Rollback (via Git + DABs)

**What:** Because DAB definitions and notebook/pipeline source code live in **Git**, code rollback is simply:
`git revert`/checkout the previous known-good commit, then `databricks bundle deploy -t prod` again — DABs'
idempotent deployment model means redeploying an older commit's bundle **overwrites** the job/pipeline
definitions back to that prior state.

```bash
git revert <bad-commit-sha>
databricks bundle deploy -t prod
```

**Edge Cases:**
- Rolling back **code** does not automatically roll back **data** already written by the bad code — the two
  rollback strategies (§5.1 data, §5.2 code) are usually needed **together** for a full incident recovery.
- If the bad deployment also changed **schema** (e.g., added/renamed columns downstream jobs depend on), simply
  reverting code without also handling the schema mismatch (see §7) can cause the "rolled-back" pipeline to fail
  against data written under the new schema.

### 5.3 Job Run History / Manual Re-run
Databricks Jobs retains **run history** — for a bad run that processed a batch job (not overwriting via
`RESTORE`-able Delta operations, e.g., a job that called an external API or wrote to a non-Delta sink), you may
need to manually **re-run** a specific historical job run or re-trigger with corrected parameters — this is a
more manual, slower rollback path used when Delta time travel doesn't apply (e.g., non-Delta sinks).

### Exam Trap
"A bad job run overwrote a production Delta table with incorrect aggregates 2 hours ago; how do you recover
fastest?" → `RESTORE TABLE ... TO VERSION AS OF <last good version>` — **not** "re-run the entire historical
pipeline from source data," which is slower and only necessary if time travel data has already been vacuumed.

---

<a name="6"></a>
## 6. Production Testing Strategies

### 6.1 Unit Testing PySpark Transformations

**What:** Testing individual transformation functions in isolation, using a local/small SparkSession and small
sample DataFrames — run in CI **before** deployment.

```python
# src/transformations.py
def add_full_name(df):
    from pyspark.sql.functions import concat_ws
    return df.withColumn("full_name", concat_ws(" ", "first_name", "last_name"))
```
```python
# tests/test_transformations.py  ✅ [RUNS LOCALLY WITH plain pytest + pyspark]
import pytest
from pyspark.sql import SparkSession
from src.transformations import add_full_name

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("unit-tests").getOrCreate()

def test_add_full_name(spark):
    input_df = spark.createDataFrame([("Jane", "Doe")], ["first_name", "last_name"])
    result_df = add_full_name(input_df)
    row = result_df.collect()[0]
    assert row["full_name"] == "Jane Doe"
```
Run with: `pytest tests/` — works identically locally or in a CI runner (GitHub Actions/Azure DevOps), **no
Databricks workspace needed** for pure transformation unit tests.

**Why:** Catches transformation logic bugs (wrong column, wrong join condition, off-by-one aggregation errors)
**before** they ever touch production data — analogous to unit testing a Mapping Data Flow's expression logic in
ADF, but with a real, runnable test framework instead of ADF's more limited "Data Flow Debug" preview.

### 6.2 Data Quality Tests

**What:** Assertions about the **data itself**, not just the code — e.g., "no nulls in `customer_id`",
"`order_amount` is always ≥ 0", "row count didn't drop by more than 10% vs yesterday."

**Approach A — Delta Live Tables (DLT) Expectations `[Partially Free Edition / DLT feature]`:**
```python
import dlt
from pyspark.sql.functions import col

@dlt.table
@dlt.expect_or_drop("valid_amount", "order_amount >= 0")
@dlt.expect_or_fail("has_customer_id", "customer_id IS NOT NULL")
@dlt.expect("reasonable_row_count", "1=1")   # tracked/reported but doesn't drop or fail
def orders_silver():
    return dlt.read_stream("orders_bronze")
```
- `expect` → violating rows are kept, but metrics are tracked in the pipeline's event log.
- `expect_or_drop` → violating rows are silently **dropped** from output, metrics still tracked.
- `expect_or_fail` → violating rows **fail the entire pipeline run** — used for truly critical invariants.

**Approach B — Manual DataFrame Assertions (works anywhere, including local):**
```python
def validate_no_nulls(df, column):
    null_count = df.filter(df[column].isNull()).count()
    assert null_count == 0, f"Found {null_count} nulls in {column}"

def validate_row_count_within_range(df, expected_min, expected_max):
    n = df.count()
    assert expected_min <= n <= expected_max, f"Row count {n} outside expected range"
```

**Approach C — Great Expectations `[External library, works locally & on Databricks]:`**
```python
# pip install great_expectations
import great_expectations as gx
context = gx.get_context()
# define an Expectation Suite: expect_column_values_to_not_be_null, expect_column_values_to_be_between, etc.
```
Provides a more structured, reusable framework for defining, versioning, and reporting on data-quality rules
across many tables — commonly referenced conceptually in professional-exam questions even if not deeply
hands-on tested.

### 6.3 Schema Tests
```python
expected_schema_cols = {"order_id", "customer_id", "order_amount", "order_date"}
actual_schema_cols = set(df.columns)

missing = expected_schema_cols - actual_schema_cols
extra = actual_schema_cols - expected_schema_cols
assert not missing, f"Missing expected columns: {missing}"
```
**Why:** Catches upstream schema changes (a column renamed/dropped by a source system) **before** downstream
jobs fail with a confusing `AnalysisException` deep in a transformation chain — fail fast, at the ingestion
boundary, with a clear error message.

### 6.4 Integration into CI/CD
Typical flow (GitHub Actions/Azure DevOps): on pull request → run `pytest` (unit tests) → on merge to main →
`databricks bundle deploy -t staging` → run data-quality/schema tests against staging → on manual approval →
`databricks bundle deploy -t prod`. This mirrors an **ADF CI/CD release pipeline** (build → deploy to test
factory → validate → approval gate → deploy to prod factory) closely enough to reason about directly.

### Edge Cases
- Unit tests using a local `SparkSession` **cannot** test Databricks-only features (Auto Loader, DLT decorators
  outside the DLT runtime, Unity Catalog governance) — those require **integration tests run against an actual
  Databricks workspace** (e.g., via a DAB target dedicated to CI, or Databricks' `nutter`/`pytest`-based
  workspace testing patterns).
- `expect_or_fail` in DLT should be reserved for truly critical invariants — overusing it turns every minor data
  hiccup into a full pipeline outage; `expect_or_drop`/`expect` are usually preferred for routine data-quality
  monitoring so the pipeline stays resilient.
- Data-quality thresholds (e.g., "row count within 10% of yesterday") need a **baseline/historical comparison
  table** — a common production pattern is a small metrics table tracking daily row counts/key aggregates over
  time, queried by the test step.

### Exam Trap
"Which DLT expectation type should be used for an invariant so critical that any violation must halt the entire
pipeline immediately?" → **`expect_or_fail`**, not `expect_or_drop` (which silently continues, just dropping bad
rows) or `expect` (tracks only, no data action at all).

---

<a name="7"></a>
## 7. Handling Schema Drift in Production

### What
**Schema drift** = upstream source data's structure changes over time (new columns added, columns renamed,
types changed) without coordinated downstream changes — a near-universal reality in production data engineering.

### Techniques

**1. Auto Loader Schema Evolution (revisit from D9, applied here to production operations):**
```python
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")   # intentional one-time fail + auto-resume
```
In production, teams often build **automated restart logic** (a Databricks Job's built-in retry policy) around
this expected one-time failure, so the pipeline self-heals without manual intervention when a new column safely
appears — while still generating an **alert** on that restart event so the team is aware a schema change occurred.

**2. Delta `mergeSchema` (for batch/MERGE writes, not just Auto Loader):**
```python
new_data_df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
```
Allows a batch write with **extra columns** (not present in the target table) to succeed, automatically adding
those columns to the table schema, instead of throwing a schema-mismatch error.

**3. `overwriteSchema` (dangerous — full schema replacement):**
```python
new_data_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path)
```
Completely replaces the target table's schema to match the incoming DataFrame — used deliberately for planned
schema migrations, **never** as a routine drift-handling mechanism (it will silently drop columns not present in
the new DataFrame if combined carelessly).

**4. Explicit Schema Contracts + Alerting (governance-first approach):**
Define an expected schema (e.g., a JSON/YAML schema contract file in the repo), validate incoming data against
it at ingestion (schema test, §6.3), and **alert** (not silently auto-evolve) when drift is detected for
critical/regulated tables — appropriate for domains where silent auto-evolution is too risky (financial,
compliance-sensitive pipelines).

**5. `_rescued_data` column (Auto Loader `rescue` mode):**
Columns that don't fit the expected/inferred schema are captured in a side column instead of breaking the
pipeline or being silently dropped — useful for **auditing** what drifted without stopping ingestion, at the
cost of needing a follow-up process to periodically inspect and formally incorporate rescued fields.

### Where else (ADF reference)
ADF's Mapping Data Flows / Copy Activity with "auto mapping" have a much cruder version of this (columns not
explicitly mapped are simply dropped or cause a failure depending on settings) — Delta/Auto Loader's schema
evolution options are considerably more granular and production-hardened.

### Edge Cases
- **Type changes** (e.g., a column changes from `INT` to `STRING` upstream) are **NOT** handled by
  `mergeSchema`/Auto Loader's `addNewColumns` — these only handle **new columns**, not incompatible type changes
  to **existing** columns; a genuine type change typically **fails** ingestion (correctly — silently
  reinterpreting a type change is dangerous) and requires an explicit, reviewed schema migration.
- **Column renames** look like a drop + an add to schema-evolution tooling — it cannot infer "this is the same
  column, just renamed" — production pipelines need either upstream coordination (a heads-up before renames) or
  a mapping/aliasing layer to handle renames gracefully.
- Schema evolution interacting with **downstream consumers** (BI dashboards, ML feature pipelines) that assume a
  fixed schema is a common, underestimated risk — a "successfully evolved" upstream table can silently break a
  hardcoded `SELECT col1, col2` downstream that doesn't expect (or need) the new column, but might break on a
  now-differently-ordered/typed result if code isn't using named column references defensively.
- For **streaming** pipelines specifically, schema evolution triggers a **stream restart** (Auto Loader's
  intentional-fail-then-resume pattern) — teams must ensure their orchestration (Databricks Job retry policy)
  is configured to handle this expected restart, or the "self-healing" behavior effectively becomes "the
  pipeline is stuck failed until someone manually restarts it."

### Exam Trap
"A new column appears in source files feeding a Delta MERGE-based batch job (not Auto Loader) — what must you do
for the write to succeed without manual DDL?" → Add `.option("mergeSchema", "true")` to the write — Auto
Loader's `schemaEvolutionMode` options are specific to **Auto Loader as a source**, not to generic Delta writes
(a commonly confused distinction on the exam).

---

<a name="8"></a>
## 8. Ten Debugging Case Studies — Logs → Diagnosis → Fix

Each case study gives a realistic **log/symptom excerpt**, walks through the **diagnostic reasoning**, states the
**root cause**, the **fix**, and a **prevention/exam-trap note** — practice reading each log BEFORE reading the
diagnosis to simulate exam scenario questions.

---

### Case Study 1 — Driver OOM from a Debugging Habit
**Symptom / Log:**
```
Py4JJavaError: An error occurred while calling o842.collectToPython.
: java.lang.OutOfMemoryError: Java heap space
    at org.apache.spark.sql.execution.SparkPlan.executeCollect(SparkPlan.scala:...)
```
Job had been running fine for months; today it fails right after a new line was added:
`df_joined.toPandas().to_csv("/tmp/debug_output.csv")` (a debug line accidentally left in production code).

**Diagnosis:** `executeCollect` in the trace + failure timing right after a `.toPandas()` call = classic
**driver-side OOM** from pulling a large distributed DataFrame entirely onto the driver.

**Root Cause:** A debug/troubleshooting line (`toPandas()`) was accidentally committed and deployed to production.

**Fix:** Remove the `.toPandas()` call; if CSV export is genuinely needed, use
`df_joined.write.format("csv").save(path)` (distributed write, no driver bottleneck) or `.limit(n).toPandas()`
if a small sample is truly all that's needed.

**Prevention / Exam Trap:** Code review checklist / CI lint rule flagging `.collect()`/`.toPandas()` calls
outside of explicitly-sampled contexts; the exam tests recognizing `executeCollect` as the driver-OOM signature.

---

### Case Study 2 — Executor Loss from Data Skew Misdiagnosed as "Need More Workers"
**Symptom / Log:**
```
Lost task 187 in stage 14.0 (executor 22): ExecutorLostFailure (executor 22 exited caused by one of the
running tasks) Reason: Container killed by YARN for exceeding memory limits. 14.9 GB of 14 GB physical memory used.
```
Team's first response: doubled the cluster's worker count. Job still fails, same task index (187) each retry,
now on a different executor.

**Diagnosis:** The failure consistently targets the **same task index** across different executors even after
adding workers — this rules out a generic cluster-capacity shortage (which would show random task failures) and
points to **data skew**: task 187 is handling a disproportionately large partition (a hot join key).

**Root Cause:** A `customer_id` value of `NULL` (used as a placeholder for guest checkouts) represented 35% of
all rows, all routed to the same shuffle partition during a join.

**Fix:** Filter/handle NULL keys separately (broadcast join just for the NULL-key subset, or exclude and
re-attach guest-checkout rows via a separate, non-joined path), combined with enabling AQE skew-join handling
(`spark.sql.adaptive.skewJoin.enabled=true`).

**Prevention / Exam Trap:** Adding more workers does NOT fix skew (a single hot key still lands on one task
regardless of total cluster size) — the exam frequently uses "we doubled the cluster and it still fails
identically" as the signal pointing away from a capacity issue and toward skew.

---

### Case Study 3 — Silent Data Loss from Kafka Offset Expiry
**Symptom / Log:**
```
org.apache.spark.sql.streaming.StreamingQueryException: Query [id = ...] terminated with exception:
Some data may have been lost because they are not available in Kafka any more; either the data was aged out
by Kafka or the topic may have been deleted before all the data in the topic was processed.
```
Occurred after a 3-day cluster maintenance window during which the streaming job was paused.

**Diagnosis:** Classic Kafka retention-vs-checkpoint-age mismatch (D9 §3.2 revisited in a production incident
context) — the topic's `retention.ms` (72 hours) was shorter than the pause duration.

**Root Cause:** Checkpointed offsets pointed to Kafka positions that had already been deleted by Kafka's own
retention policy.

**Fix (immediate):** Set `.option("failOnDataLoss", "false")` to allow the query to skip the gap and resume
(accepting the data loss for that gap) — OR, if the data must not be lost, restore from an upstream
archival/replay source if one exists (e.g., a cloud storage archive of raw Kafka messages) instead of Kafka
itself.
**Fix (structural, prevention):** Increase topic retention to comfortably exceed the longest expected pipeline
downtime, and/or add alerting on streaming query staleness so extended outages are caught and addressed well
before retention expiry.

**Prevention / Exam Trap:** `failOnDataLoss=true` (default) exists specifically to surface this class of
incident loudly rather than silently proceeding with gaps — recognize this as intended, protective behavior, not
a bug to "just disable" without understanding the trade-off.

---

### Case Study 4 — Broken Production Job After a "Harmless" Column Rename Upstream
**Symptom / Log:**
```
pyspark.sql.utils.AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function
parameter with name `cust_id` cannot be resolved. Did you mean one of the following? [customer_id, cust_name, order_id].
```
A downstream MERGE job failed overnight; the upstream source team had renamed `cust_id` → `customer_id` in their
export the previous day, with no heads-up to the data engineering team.

**Diagnosis:** `AnalysisException` (query-plan-time error, D11 §1.1) referencing a specific missing column name
= a schema mismatch, not a runtime/resource issue. The "Did you mean" suggestion strongly hints at a rename.

**Root Cause:** Uncoordinated upstream schema change; no schema contract/validation step existed between
ingestion and the transformation job to catch the rename before it broke downstream logic.

**Fix (immediate):** Update the transformation code to reference `customer_id`; backfill/re-run the failed batch.
**Fix (structural):** Add a schema test (§6.3) at the ingestion boundary that explicitly checks for expected
column names and fails fast with a clear message ("expected `cust_id`, found `customer_id` — likely a rename")
rather than letting the failure surface deep in a downstream MERGE job.

**Prevention / Exam Trap:** Column renames are NOT handled by Auto Loader's `addNewColumns` schema evolution
(that only handles net-new columns) — the exam tests recognizing that renames require either upstream
coordination or an explicit mapping/aliasing layer.

---

### Case Study 5 — Job Succeeds But Produces Wrong Numbers (Silent Logic Bug)
**Symptom / Log:**
No error at all — job completes "successfully," but the finance team reports the daily revenue total is 15%
higher than expected.

**Diagnosis:** No stack trace to read — this requires **data validation**, not log analysis. Comparing the new
job's output against the prior day's logic (a shadow/parallel-run comparison, D11 §4) reveals the discrepancy is
isolated to orders with a `refunded` status.

**Root Cause:** A recent code change to the revenue aggregation query dropped a `WHERE status != 'refunded'`
filter that existed in the previous version, so refunded orders were now double-counted (once as a sale, once —
incorrectly — again in a "reprocessing" join).

**Fix:** Restore the missing filter; use `RESTORE TABLE ... TO VERSION AS OF <last good version>` (§5.1) to
immediately revert the production revenue table to the last correct state while the fix is developed and tested.

**Prevention / Exam Trap:** This case illustrates exactly why **data-quality tests** (§6.2) — e.g., "daily
revenue should not deviate more than X% from a 7-day rolling average" — matter as much as code-level unit tests:
a "successful" job run is not proof of correctness.

---

### Case Study 6 — DAB Deployment Fails Only in Prod, Works Fine in Dev
**Symptom / Log:**
```
Error: cannot create job: User does not have permission to use policy 'restricted-prod-cluster-policy'
databricks bundle deploy -t prod
```
`databricks bundle deploy -t dev` works perfectly for the same engineer.

**Diagnosis:** This is a **permissions/identity** issue tied to the deployment target, not a code/YAML syntax
issue (deploy to dev succeeds with the identical bundle definition).

**Root Cause:** The `prod` target's `run_as` was correctly configured to use a **service principal**
(`sp-prod-pipeline`), but the engineer's personal account (used to run the `databricks bundle deploy` CLI
command itself) lacked the workspace permission to **deploy on behalf of** that service principal / use the
prod cluster policy.

**Fix:** Grant the engineer's identity (or, better, route deployment exclusively through a CI/CD service
identity) the correct "Can Manage" / service-principal-impersonation permission for the prod target, following
least-privilege principles (ideally, humans never deploy to prod directly — only CI/CD pipelines with their own
scoped service principal do).

**Prevention / Exam Trap:** The exam tests understanding that `run_as` + target-level permissions are a
deliberate **governance control**, not an accidental obstacle — the "fix" is correct permission delegation via
CI/CD, not loosening prod permissions for individual engineers' personal accounts.

---

### Case Study 7 — Streaming Job "Stuck" After a Well-Intentioned Code Change
**Symptom / Log:**
```
StreamingQueryException: Query [id = 8f2a...] terminated with exception: Failed to load state for state store
provider... state schema version mismatch.
```
Occurred immediately after deploying a change that added a new aggregation column to an existing windowed
`groupBy`.

**Diagnosis:** The error explicitly references **state schema mismatch** — directly maps to D9/D11's
checkpoint-compatibility edge case: changing a stateful operator's structure is incompatible with the existing
checkpoint's saved state.

**Root Cause:** The team reused the **same checkpoint location** for a structurally different aggregation query
(new grouping/aggregation column), which the existing checkpoint's saved state format didn't support resuming.

**Fix:** Deploy the new query logic pointed at a **new checkpoint location** (accepting that the stream restarts
its stateful aggregation from scratch / reprocesses source data as needed based on the source's replay
capability) — never attempt to force-reuse an incompatible checkpoint.

**Prevention / Exam Trap:** This is the practical, production-incident version of the D9 checkpoint-compatibility
edge case — reinforces that **checkpoint location should be versioned/changed deliberately whenever a stateful
query's structure changes**, ideally as a documented step in the deployment runbook for streaming pipelines.

---

### Case Study 8 — Blue-Green Cutover Reveals a Timezone Bug Before It Reached Production
**Symptom / Log:**
No failure — this is a **successful catch**, illustrating the value of staged rollout (§4). A shadow-table
comparison job reports:
```
Row-level differences between sales_gold_v1 and sales_gold_v2_shadow: 48,213
```
for a table expected to match almost exactly.

**Diagnosis:** A large but not total mismatch (not 100% different, not 0%) suggested a **systematic** bug
affecting a subset of records rather than a total logic rewrite gone wrong. Drilling into the diff showed
mismatches concentrated in the last 2-3 hours of each day's data.

**Root Cause:** The new pipeline version (`v2`) introduced a `date_trunc` on a raw UTC timestamp without first
converting to the business's local reporting timezone, shifting late-day transactions into the wrong day's
bucket versus `v1`'s (correct) logic.

**Fix:** Correct the timezone conversion in `v2` before promoting it; re-run the shadow comparison until diffs
are at expected/acceptable levels (e.g., only true logic-improvement differences remain, not bugs).

**Prevention / Exam Trap:** This case is the direct pay-off of the blue-green/staged-rollout pattern (§4) — the
bug was caught via **shadow-table comparison before cutover**, never reaching the live `sales_gold` view that
BI dashboards query, which is precisely the risk-reduction value the exam expects you to articulate.

---

### Case Study 9 — `mergeSchema` Used as a Band-Aid, Causing a Downstream Type Error
**Symptom / Log:**
```
pyspark.sql.utils.AnalysisException: Failed to merge fields 'discount_pct' and 'discount_pct'. Failed to merge
incompatible data types DoubleType and StringType
```
Occurred during a nightly batch `MERGE` job with `.option("mergeSchema", "true")` already enabled "just in case."

**Diagnosis:** `mergeSchema` handles **new** columns gracefully but explicitly fails (correctly) on a **type
conflict** for an **existing** column — the error confirms this is a type mismatch, not a missing-column issue.

**Root Cause:** An upstream source system started emitting `discount_pct` as a formatted string (`"15%"`)
instead of a numeric `DOUBLE` (`0.15`), an incompatible type change that no schema-evolution setting is designed
to silently paper over.

**Fix:** Add explicit upstream validation/casting logic (e.g., parse and validate the string format, or reject
and alert) **before** the write — this must be a reviewed, intentional schema migration decision, not an
automatic merge.

**Prevention / Exam Trap:** Reinforces the D11 §7 edge case that `mergeSchema` is scoped to **additive** schema
changes only — the exam tests recognizing that blanket-enabling `mergeSchema` "to avoid errors" does not (and
should not) silently absorb genuine type-incompatible upstream changes; failing loudly here is correct behavior.

---

### Case Study 10 — Rollback Attempt Fails Due to VACUUM
**Symptom / Log:**
```
AnalysisException: Cannot time travel Delta table to version 118. Available versions are [125, 126, 127, ...].
```
Team attempts `RESTORE TABLE sales_gold TO VERSION AS OF 118` (the last known-good version before an incident)
two weeks after the incident.

**Diagnosis:** The table's data files for version 118 no longer exist — this is a data-retention issue, not a
syntax or permission problem.

**Root Cause:** A scheduled maintenance job runs `VACUUM sales_gold RETAIN 168 HOURS` (7 days) weekly; by the
time the rollback was attempted (2 weeks later), the underlying files for version 118 had already been
permanently deleted, even though the transaction log still logically "remembers" version 118 existed.

**Fix:** No clean rollback via time travel is possible at this point — recovery requires either (a) restoring
from an external backup/archive of the table if one exists, or (b) reconstructing the correct state from
upstream source data by re-running the original ingestion/transformation pipeline for the affected date range,
if the raw source data is still available.

**Prevention / Exam Trap:** Directly reinforces the D11 §5.1 edge case: **`VACUUM` retention period defines the
practical rollback window** for Delta time travel — the exam frequently tests the trade-off between storage cost
(longer retention = more storage) and rollback safety window, and expects you to recommend setting
`deletedFileRetentionDuration`/`VACUUM` schedules deliberately, factoring in how quickly production incidents
are typically detected and how much rollback buffer the business needs.

---

<a name="9"></a>
## 9. Worked Scenario: Designing a Safe Rollout/Rollback Plan for a Pipeline Change

**Scenario:** You need to change the core join logic in a critical `sales_gold` Delta table's nightly batch
pipeline (adding a new dimension join that affects aggregate revenue figures used by executive dashboards).

**Step-by-step plan (this is the shape of a professional-exam free-response/scenario answer):**

1. **Develop & unit test locally/in dev** — write the new join logic, add/update unit tests (§6.1) covering the
   new join's expected behavior including edge cases (nulls in the new dimension key, unmatched rows).
2. **Deploy to a `staging`/`dev` DAB target** (§3) pointing at a staging catalog with production-like (but
   non-production) data, or a sampled copy of production data.
3. **Run a shadow/parallel comparison** (§4): execute the new logic into `sales_gold_v2_shadow`, compare
   row counts and key aggregate metrics (total revenue, row-level diffs) against current production
   `sales_gold_v1` for a representative historical date range.
4. **Add/verify data-quality tests** (§6.2) specific to this change — e.g., "total revenue in `v2` should not
   deviate more than 2% from `v1` for the same date, unless the new dimension join is expected to materially
   change totals" — run these as an automated gate, not just a manual eyeball check.
5. **Canary/staged rollout**: promote to prod but initially write to `sales_gold_v2` (not yet the table BI
   dashboards query), running in parallel with the existing `v1` pipeline for a defined validation window
   (e.g., 3-5 days) to catch any issues that only manifest with full-scale production data/volume.
6. **Cutover via a view abstraction**: once validated, switch a stable `sales_gold` view definition from
   pointing at `v1` to `v2` in a single atomic `CREATE OR REPLACE VIEW` statement — dashboards and downstream
   consumers referencing the view name see zero disruption in connection configuration.
7. **Keep `v1`'s pipeline warm (not decommissioned) for a defined grace period** (e.g., 1-2 weeks) — if an issue
   is discovered post-cutover, **rollback = repoint the view back to `v1`**, an near-instant operation.
8. **Establish a data rollback safety net regardless**: confirm `sales_gold`'s `VACUUM` retention window
   comfortably covers the validation + grace period, so `RESTORE TABLE` (§5.1) remains available as a secondary
   safety net even after the view-based rollback, in case `v1`'s own more recent data also needs reverting.
9. **After the grace period with no issues**, decommission the `v1` pipeline and archive/rename
   `sales_gold_v2` → `sales_gold` for long-term clarity, updating the DAB job definitions accordingly and
   removing the now-unneeded shadow-comparison job.
10. **Document the change and the validation evidence** (shadow-comparison results, data-quality test results)
    as part of the change record — critical for regulated/audited environments and for future incident
    postmortems.

**Why this plan is "correct" for the exam:** it combines every D11 subtopic — testing (§6), deployment via DABs
across environments (§3), staged/blue-green rollout (§4), and a rollback strategy with a defined data-retention
safety net (§5) — into one coherent, low-risk change-management workflow, which is exactly the kind of synthesis
the Professional exam's scenario questions reward.

---

<a name="10"></a>
## 10. Free Edition vs Local — What Works Where

| Feature | Databricks Free Edition | Local PySpark + Jupyter |
|---|---|---|
| Reading/interpreting stack traces, Spark UI | ✅ Full Spark UI available | ✅ Spark UI available at `localhost:4040` while a local session runs |
| Driver/executor OOM reproduction & tuning | ✅ Works, though Free Edition cluster sizing may be limited | ✅ Works — easiest to reproduce driver OOM locally with small heap settings |
| AQE skew-join handling | ✅ Enabled by default on recent runtimes | ✅ Works with `delta-spark`/plain PySpark locally |
| Salting technique | ✅ | ✅ |
| Databricks Asset Bundles (DABs) | ✅ CLI usable against Free Edition workspace (single-target practice) | ⚠️ CLI can be installed, but requires a real Databricks workspace to `deploy`/`run` against — no local-only equivalent |
| Multi-environment (dev/staging/prod) DAB promotion | 💰 Typically requires multiple workspaces — theory-only on Free Edition (single workspace) | ❌ N/A |
| Blue-green via shadow Delta tables + views | ✅ Fully practiceable | ✅ Fully practiceable with `delta-spark` |
| Delta `RESTORE TABLE` / time travel | ✅ | ✅ |
| `VACUUM` and retention trade-offs | ✅ | ✅ |
| DLT pipelines & `@dlt.expect*` decorators | ✅ Available (DLT is part of Free Edition's feature set at time of writing — verify current availability) | ❌ DLT is a Databricks-managed runtime feature, not available in open-source PySpark |
| pytest-based unit testing of transformation functions | ✅ | ✅ Ideal environment — fast local iteration |
| Great Expectations | ✅ (installable as a library) | ✅ `pip install great_expectations` |
| CI/CD (GitHub Actions/Azure DevOps) deploying via DABs | 💰 Requires workspace + service principal credentials configured as CI secrets | ❌ N/A locally beyond writing/testing the pipeline YAML syntax |

**Practical advice:** Practice stack-trace reading, OOM tuning, skew fixes, testing, and Delta rollback fully
locally or on Free Edition — these are 100% transferable. Treat **multi-environment DAB promotion** and
**CI/CD-driven prod deployment** as concepts to understand deeply via the example YAML and CLI commands above,
even if you can only practice the single-target `deploy`/`run` flow yourself on Free Edition.

---

<a name="11"></a>
## 11. Master Edge-Case Cheat Sheet

| Situation | What Happens | Fix / Correct Understanding |
|---|---|---|
| Stack trace shows `executeCollect` | Driver-side OOM | Avoid `.collect()`/`.toPandas()` on large data; write to storage instead |
| Same task index fails repeatedly across different executors | Data skew (not a capacity issue) | Enable AQE skew join handling, salt the key, or isolate the hot key |
| "Container killed by YARN for exceeding memory limits" | Executor OOM (container-level) | Increase `executor.memory`/`memoryOverhead`, increase partitions, fix skew |
| Adding more workers doesn't fix a specific-task failure | Confirms skew, not capacity | Do not scale cluster size as the fix; address the skewed key directly |
| `AnalysisException` mentioning a specific missing/renamed column | Schema mismatch (plan-time), not resource issue | Update code to match new schema; add schema tests upstream to catch early |
| DAB deploy fails only in prod target | Identity/permission issue tied to `run_as`/target policy | Fix service-principal/CI permissions; don't relax prod policy for personal accounts |
| Streaming query fails with "state schema mismatch" after a code change | Checkpoint incompatible with new stateful query structure | Use a new checkpoint location for structurally different stateful logic |
| `mergeSchema=true` write fails with a type-conflict error | Working as intended — type changes aren't auto-merged | Requires explicit reviewed migration/casting, not blanket schema merge |
| `RESTORE TABLE ... TO VERSION AS OF X` fails, "version not available" | `VACUUM` already deleted the underlying files for that version | Plan `VACUUM`/retention windows around realistic incident-detection time; use external backups if beyond retention |
| Kafka streaming query fails after extended downtime | Checkpointed offsets expired past topic retention | `failOnDataLoss=false` to accept the gap, or replay from an archival source; increase retention to prevent recurrence |
| Job "succeeds" but numbers are wrong | Silent logic bug — no stack trace will reveal this | Requires data-quality tests / shadow-table comparisons, not log analysis |
| Blue-green shadow comparison shows a partial (not total) mismatch | Systematic bug affecting a subset of records | Drill into the specific pattern of mismatched rows (e.g., time-of-day, key range) rather than assuming full logic failure |

---

<a name="12"></a>
## 12. Exam Traps Summary (Quick Revision)

- `executeCollect` in a stack trace = **driver** OOM; `Task X in stage Y` / "Container killed by YARN" = **executor** OOM — different root causes, different fixes.
- The **same task index** failing repeatedly across different executors, even after scaling the cluster, is the signature of **data skew**, not a capacity shortage.
- AQE (`spark.sql.adaptive.skewJoin.enabled`) is the modern, preferred first-line fix for skewed joins; salting is a manual fallback technique still worth knowing.
- Increasing `spark.sql.shuffle.partitions` alone does **not** fix skew.
- DABs use **`targets`** + **variables** to promote the same pipeline definition across dev/staging/prod without duplicating YAML; production deployments should run via a **service principal**, not a personal identity.
- Blue-green/staged rollout for data pipelines = shadow tables + comparison + view-based atomic cutover, giving near-instant rollback by repointing the view.
- `RESTORE TABLE` is bounded by **`VACUUM`/retention settings** — a version can "exist" in the log but be unrestorable if its files were already vacuumed.
- `mergeSchema` handles new/additive columns only — **never** silently resolves type-incompatible changes to existing columns (and correctly fails loudly when it encounters one).
- Auto Loader's `addNewColumns` schema evolution handles new columns, not renames or type changes — renames require explicit coordination/mapping.
- `expect_or_fail` (DLT) halts the pipeline for critical invariants; `expect_or_drop` silently drops bad rows while continuing; `expect` only tracks metrics — know which is appropriate for which severity of data-quality rule.
- A "successful" job run with no errors is not proof of correctness — data-quality tests and shadow comparisons catch silent logic bugs that no stack trace ever will.
