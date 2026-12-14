# D8 — Monitoring, Troubleshooting & Cost/Performance Optimization on Databricks
## Part 1 of 5: Spark UI on Databricks & Query History for SQL Warehouses

> **How to use this series**: Files are numbered D8_01 → D8_05. Read in order for exam prep.
> Every subtopic follows: **What → Why → Where else (Azure/PySpark parallels) → How on Free Edition / Locally → Edge Cases**.
> Certification relevance tags: `[ASSOC]` = Associate Data Engineer exam, `[PROF]` = Professional Data Engineer exam.

---

## 1. Spark UI on Databricks `[ASSOC][PROF]`

### 1.1 What it is
The Spark UI is the built-in web interface exposed per Spark application (per cluster / per SQL warehouse / per job run) that shows how your code was translated into a Directed Acyclic Graph (DAG) of **jobs → stages → tasks**, and how each of those executed physically (time, memory, shuffle, I/O). On Databricks it is reachable from:
- A running/terminated **cluster's** "Spark UI" tab, or
- A specific **job run's** page → "Spark UI" link (this scopes the UI to *just that run*, which is far more useful than the cluster-wide UI when many jobs share a cluster).

### 1.2 Why it matters
Every performance question ("why is this slow", "why did this fail", "why is this expensive") is answered by reading the Spark UI *before* guessing. It is the primary diagnostic instrument for both certification exams — Associate tests basic navigation/interpretation, Professional tests using it to root-cause skew, spill, spill-to-disk, shuffle explosion, broadcast join failures, etc.

### 1.3 The Tabs — What each one tells you

| Tab | What it Shows | Key Use |
|---|---|---|
| **Jobs** | One entry per Spark *action* (`.count()`, `.write()`, `.collect()`, a SQL statement that triggers execution). Shows duration, stages, tasks succeeded/failed. | Find *which action* is slow/failing. |
| **Stages** | Each job breaks into stages at **shuffle boundaries** (wide transformations: `groupBy`, `join`, `repartition`, `distinct`, `sort`). Shows tasks, input/output/shuffle read/write size, and a **task duration distribution (min/25%/median/75%/max)**. | The single most important tab for skew detection — a huge gap between median and max task time = skew. |
| **Storage** | RDDs/DataFrames that are `.cache()`/`.persist()`-ed, with size in memory vs. disk, and fraction cached. | Detect ineffective caching (spilled to disk, not fully cached, cached-but-never-reused). |
| **Environment** | All effective Spark configs (`spark.conf`), JVM info, classpath. | Confirm a config you set actually took effect (e.g., AQE, shuffle partitions, Photon flags). |
| **Executors** | Per-executor summary: cores, memory used, disk used, active/failed/killed tasks, shuffle read/write, GC time. | Spot a "hot" executor (heavy GC = memory pressure), dead/lost executors (spot eviction), skewed task distribution across executors. |
| **SQL / DataFrame** | For SQL / DataFrame API jobs — shows the **physical query plan** as a visual DAG with per-node metrics (rows, size, time) — this is essentially `.explain()` made visual with *actual runtime numbers*, not just estimates. | Best place to see if a broadcast join actually happened, if a filter got pushed down, if AQE changed the plan at runtime (look for "coalesced shuffle partitions" nodes). |
| **Structured Streaming** | Only appears when a streaming query runs. Shows batch duration, input rate vs. processing rate, and state-store metrics. | Detect backlog growth (input rate > processing rate) in a streaming/DLT-adjacent pipeline. |

### 1.4 Reading the DAG — Jobs → Stages → Tasks hierarchy
```
Job 3 (triggered by df.write.saveAsTable(...))
 ├─ Stage 5 (reads Parquet, applies filter)   -> narrow transformations, no shuffle
 └─ Stage 6 (groupBy aggregation)             -> shuffle boundary
      ├─ Task 0 ... Task 199 (one task per shuffle/input partition)
```
- **Stage boundary = shuffle**. Count stages to estimate shuffle count in your pipeline; fewer shuffles is (usually) faster.
- **Task count per stage** ≈ number of partitions being processed. If task count = 1 for a big stage → data isn't partitioned (common beginner mistake after a `.coalesce(1)` or reading a single small file).

### 1.5 Where else this concept shows up
- **Plain OSS PySpark locally** (Jupyter): same UI at `http://localhost:4040` while a `SparkSession` is active. Identical tabs, identical concepts — Databricks just adds job-run scoping, cluster-level aggregation, and links from the Jobs UI.
- **Azure Data Factory (ADF)** has no equivalent "task-level" introspection — ADF monitoring shows pipeline/activity run status and duration only, because ADF activities (e.g., a Databricks notebook activity, a Copy activity) are black boxes at the orchestration layer. **Spark UI is one level "deeper"** than ADF monitoring: ADF tells you *that* an activity took 40 minutes; Spark UI tells you *why* (skew in stage 6, spill in stage 9).
- **Databricks Workflows (Jobs)** monitoring page sits *between* ADF-level (task success/failure/duration) and Spark UI-level (task-by-task execution) — it's the orchestration layer for a single workspace.

### 1.6 Running/Practicing on Databricks Free Edition
Free Edition (serverless-only, replaced the old Community Edition) gives you a real Spark UI per job/notebook run — fully usable for this topic. No cluster config screen (serverless is managed), but the Spark UI tabs, DAG visualization, and SQL plan tab all work identically. Practice: run a notebook cell with a `groupBy().count()` on a moderately sized dataset (e.g., a Databricks sample dataset like `samples.nyctaxi.trips`), then open the linked Spark UI from the cell's run status.

### 1.7 Running Locally (PySpark + Jupyter)
```python
from pyspark.sql import SparkSession
spark = (SparkSession.builder
         .appName("SparkUIDemo")
         .config("spark.ui.port", "4040")
         .getOrCreate())
# UI available at http://localhost:4040 while this cell/session is alive
```
- If port 4040 is busy, Spark auto-increments to 4041, 4042... watch the driver log line: `Bound SparkUI to ..., and started at http://...`.
- **Edge case**: the UI disappears the moment `spark.stop()` runs or the kernel restarts, because it's served by the driver's embedded Jetty server, not persisted. To review *after* the session ends, you need the **History Server** (see §2.6).

### 1.8 Edge Cases — Spark UI
1. **UI shows nothing / "Application not found"**: cluster/session has terminated; the live UI is driver-memory-backed and disappears on termination. Use **Event Log / History Server** (Databricks retains job-run Spark UI snapshots automatically for a retention window even after cluster termination — this is a Databricks-specific convenience OSS doesn't have out of the box).
2. **Task count is much lower than cluster core count**: under-partitioned data → cores sit idle. Symptom: Stages tab shows e.g. 4 tasks on a 32-core cluster.
3. **One task takes 100x longer than the rest (long tail in task duration histogram)**: classic **data skew** — one partition/key has disproportionate rows. See Part 3 for full skew diagnosis workflow.
4. **"Shuffle Read" size >> "Input" size**: shuffle explosion, often from a join that should have been broadcast but wasn't (check SQL tab plan for `SortMergeJoin` vs `BroadcastHashJoin`).
5. **High "GC Time" percentage per executor** (visible in Executors tab): memory pressure — either under-provisioned executor memory or a skewed partition causing one executor to hold too much data.
6. **Killed/black-listed executors mid-job**: on Databricks with **spot instances**, this is expected — check Executors tab for "removed" executors and cross-reference with cluster event log timestamps to confirm spot reclamation vs. an actual OOM crash (very different remediations).
7. **SQL tab plan shows `WholeStageCodegen` boxes**: this is expected/good — Spark fuses multiple narrow operators into one generated Java function for CPU efficiency; it's not an error, it's an optimization marker.
8. **Photon-enabled clusters show different (simpler-looking, vectorized) SQL plan nodes** — operators prefixed differently and no per-row Java codegen boxes; see Part 3 §3 (Photon).

---

## 2. Query History for SQL Warehouses `[ASSOC][PROF]`

### 2.1 What it is
**Query History** (Databricks SQL persona → "Query History" in the left nav) is a searchable, filterable log of every query executed against a **SQL Warehouse** (classic, pro, or serverless SQL warehouse) — not against all-purpose/job clusters. Each row records: query text, submitter, start/end time, duration, rows produced, bytes read, warehouse used, status (Finished/Failed/Cancelled), and a link to a **query profile** (a Spark-UI-like visual plan specific to Photon/Databricks SQL execution).

### 2.2 Why it matters
For **BI/SQL workloads** (dashboards, ad-hoc analyst SQL, scheduled SQL alerts) this is the equivalent of Spark UI — it's how you find "which dashboard query is expensive," "who ran a `SELECT *` that scanned 4 TB," or "why did this scheduled query fail last night." Professional exam explicitly tests using Query History + system tables together for cost attribution and performance regression triage.

### 2.3 Query Profile — the SQL-Warehouse equivalent of Spark UI's SQL tab
Clicking any query opens the **Query Profile**: a visual operator graph (scan → filter → join → aggregate → ...) annotated with actual rows processed, time spent per operator, and bytes spilled per operator. Key things to check:
- **"Task time" breakdown**: time spent in I/O vs. compute vs. "waiting" — if most time is "queued/waiting", the warehouse is under-scaled (see cluster sizing in Part 4).
- **Rows pruned by filters**: confirms whether **partition pruning** / **file pruning (via Delta stats / Z-order / liquid clustering)** actually kicked in — a huge exam topic tie-in to Delta Lake optimization.
- **Spill indicators**: bytes spilled to disk per operator (same concept as Spark UI spill, described fully in Part 3).

### 2.4 Filtering & using Query History operationally
- Filter by **user**, **warehouse**, **status = Failed**, **date range**, and **query duration** to find outliers.
- Sort by duration descending → find your "top N slowest queries" — the first triage step for a "our dashboard is slow" ticket.
- Every query row links to a **"Warehouse Monitoring"** view (per-warehouse) showing concurrent query count and queuing over time — used to decide if you need warehouse auto-scaling (more clusters) vs. a bigger single cluster (more T-shirt size).

### 2.5 Where else this concept shows up
- Conceptually equivalent to **Azure Data Explorer / Synapse "Query insights"** or SQL Server's **Query Store** if you've used those — historical query performance logging is a standard warehouse pattern.
- In plain PySpark locally, there is **no Query History UI** because there's no persistent SQL Warehouse service — the closest analog is manually logging `spark.sql(...)` calls yourself, or using the Spark History Server's SQL tab per application.

### 2.6 Free Edition / Local
- **Free Edition**: SQL Warehouses (serverless) are available in Free Edition with usage caps — Query History works fully; great for practicing this exact topic. Run a few queries from the SQL Editor, then inspect Query History and Query Profile.
- **Locally**: no direct equivalent. Closest practice substitute is the **Spark History Server**:
  ```bash
  # in spark-defaults.conf or SparkConf
  spark.eventLog.enabled true
  spark.eventLog.dir file:///tmp/spark-events
  spark.history.fs.logDirectory file:///tmp/spark-events
  ```
  Then run `$SPARK_HOME/sbin/start-history-server.sh` and browse `http://localhost:18080` — this persists Spark UI data across session restarts, functionally similar to how Databricks persists job-run Spark UI data.

### 2.7 Edge Cases — Query History / SQL Warehouses
1. **A query shows "Finished" but took far longer than expected with low bytes scanned**: check **queue time** vs **execution time** split — the warehouse may have been maxed on concurrency (needs multi-cluster auto-scaling for the warehouse, a paid-tier concept — explained theoretically: Databricks SQL Pro/Serverless warehouses can auto-scale out to N clusters to serve concurrent queries; Free Edition/classic caps this).
2. **Result cache hits show near-zero duration**: Databricks SQL caches identical query results; don't mistake a cache hit for "the query got fast," it just didn't re-run — the query profile will show a "used cached result" flag.
3. **A query fails with "resource exhausted" in query history**: warehouse under-sized for the data volume/skew — cross-check Query Profile spill metrics before blindly upsizing (could be a bad join instead).
4. **Photon vs non-Photon warehouses show different query profile shapes** for the *same* SQL — Photon (vectorized, native-code execution) query profiles show fewer, coarser operator nodes and typically much shorter compute time for scan/filter/aggregate-heavy queries; joins with certain data types (e.g., complex nested structs in older Photon versions) may **not** be Photon-eligible and silently fall back to regular JVM execution — Query Profile explicitly flags Photon vs non-Photon execution per query.
5. **Serverless SQL warehouse "first query" latency**: cold-start behavior — first query after idle can take longer due to warehouse spin-up (relevant to "why is my scheduled query sometimes slow" troubleshooting).

---
*(Continue to D8_02_System_Tables_Monitoring_Alerting.md)*
