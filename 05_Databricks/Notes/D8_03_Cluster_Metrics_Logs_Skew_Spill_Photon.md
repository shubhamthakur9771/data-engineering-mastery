# D8 — Part 3 of 5: Cluster Metrics, Driver/Executor Logs, Skew/Spill Diagnosis, Photon

---

## 5. Cluster Metrics `[ASSOC][PROF]`

### 5.1 What it is
Cluster detail page → **"Metrics"** tab shows time-series charts (historically Ganglia-based on older DBR versions; newer runtimes surface built-in cluster metrics UI): CPU utilization (user/system/idle), memory utilization (used/cached/free/swap), network I/O, and disk I/O — per node and aggregated across the cluster — over the cluster's lifetime.

### 5.2 Why it matters
This is your **infrastructure-level** view, one layer *below* Spark UI (which is application/task-level) and one layer *above* the OS. It answers questions Spark UI can't directly:
- Is the cluster **CPU-bound** (near 100% CPU, low idle) → compute-bound workload, consider more cores or Photon.
- Is it **memory-bound** (high memory, swapping/spill) → needs bigger memory-optimized node types or repartitioning.
- Is it **I/O-bound** (network/disk saturated, CPU idle) → likely a shuffle-heavy or small-file-heavy workload; consider file compaction (`OPTIMIZE`), different partitioning, or a different node type with better network bandwidth.
- Is the cluster **underutilized overall** (low CPU/mem the whole run) → over-provisioned; downsize for cost savings — direct tie-in to Part 4's cluster sizing.

### 5.3 Where else
Conceptually the same idea as **Azure Monitor VM insights / Linux `top`/`htop`, Ganglia, or Datadog infra dashboards** — any infra-level monitoring you've used maps here. ADF has **no** node-level metrics because it doesn't expose the underlying compute (its Databricks/HDInsight/Spark-pool activities are the only place such metrics would even exist, and you'd get them by going *into* those services, exactly like this).

### 5.4 Free Edition / Local
- **Free Edition**: serverless compute abstracts away node-level metrics entirely (no cluster to inspect) — this is a **paid-plan classic-cluster-specific** feature. Explain theoretically: on classic all-purpose/job clusters (available on paid tiers), this tab exists; on serverless, Databricks manages and auto-scales infra invisibly, trading this visibility for zero ops burden.
- **Locally**: use OS tools alongside your `SparkSession` — `htop`/Activity Monitor/Task Manager to watch driver-process CPU/memory while a job runs (your local machine plays the role of a single-node "cluster" — driver and executor(s) share the same box in local mode).

### 5.5 Edge Cases
1. **High memory but job still fails with OOM**: check whether it's **driver** OOM (e.g., a `.collect()` pulling too much data to the driver — very common beginner mistake) vs. **executor** OOM (a skewed partition too large for one executor's memory) — the remediation differs completely (fix driver-side code vs. fix partitioning/skew).
2. **CPU near 0% for long stretches**: cluster is waiting — often on external I/O (JDBC source, slow API in a UDF) or waiting for autoscaling to add nodes; check cluster event log timestamps for scale-up events overlapping the idle window.
3. **Disk spill visible as a spike in disk I/O with no corresponding shuffle read/write growth**: could be spill from a large sort/aggregation exceeding execution memory even without a "shuffle" stage boundary (e.g., a single-partition huge sort) — cross-reference with Spark UI stage "Spill (Memory)"/"Spill (Disk)" columns (add them via the column-picker if not shown by default).

---

## 6. Driver / Executor Logs `[ASSOC][PROF]`

### 6.1 What it is
- **Driver logs**: `stdout`, `stderr`, and `log4j`/`log4j2` output from the **driver JVM** — where your notebook/script's `print()` statements, uncaught exceptions, and driver-side Spark internals land.
- **Executor logs**: same three streams, but **per executor process**, capturing task-level exceptions, executor-side Spark internals, and any logging emitted from code running inside UDFs/transformations (which execute on executors, not the driver).

Accessed via: Cluster UI → "Driver Logs" tab (live tail + downloadable), or per-task in a job run → "Logs" link; executor logs are accessed via the **Spark UI → Executors tab → "stdout"/"stderr" links** per executor, or via cluster log delivery to cloud storage (DBFS/ADLS path) if configured.

### 6.2 Why it matters
Job-run error messages in the Workflows UI are often just the **top-level exception**; the *root cause* (e.g., a `NullPointerException` inside a UDF processing row 4,382,910, or a Py4J error wrapping a Python traceback) is frequently only visible in the **executor** stderr log, not the driver's summary. Knowing to go one level deeper — driver summary → driver log → executor log — is a core troubleshooting reflex tested on both exams.

### 6.3 log4j / logging configuration
Databricks runtimes ship a default `log4j.properties`/`log4j2.xml`; you can adjust log levels per-cluster (via a cluster-scoped init script or Spark config `spark.driver.extraJavaOptions`/log4j config overrides) to get `DEBUG`-level output for a specific package while debugging (e.g., set `org.apache.spark.sql.execution` to DEBUG temporarily to see extra query-planning detail) — remember to revert afterward; DEBUG logging is verbose and can itself slow jobs / bloat log storage cost.

### 6.4 Where else
- Directly parallel to **ADF activity "Output"/"Error" JSON** you inspect per activity run, except ADF's is a structured JSON blob (not raw JVM logs) since ADF isn't running your compute directly.
- Locally: `SparkSession` logs print straight to your Jupyter cell output / terminal (`stderr`/`stdout` interleaved); you can tune verbosity with `spark.sparkContext.setLogLevel("WARN")` (common to silence noisy `INFO` logs locally):
  ```python
  spark.sparkContext.setLogLevel("WARN")  # ERROR, WARN, INFO, DEBUG, TRACE
  ```

### 6.5 Cluster log delivery (persisting logs beyond cluster lifetime)
Configure a cluster's **"Logging" → destination path** (DBFS or cloud storage) so driver/executor logs are periodically flushed to persistent storage — essential because, like the live Spark UI, in-memory/local-disk logs on a terminated cluster are otherwise **gone**. This is the log equivalent of the History Server concept from Part 1.

### 6.6 Edge Cases
1. **Log says "Connection refused" / "Executor lost"**: on **spot-instance** executors, this commonly means **spot reclamation** (cloud provider took the VM back), not an application bug — cross-reference cluster event log for a matching "instance terminated" event before chasing a phantom code bug.
2. **UDF exception only visible in executor stderr, not the driver's top-level error**: Python UDF exceptions get wrapped by Py4J and re-raised on the driver, but the **full original Python traceback** (with line numbers in *your* UDF code) is often only in the executor log — always check both.
3. **Logs rotate/truncate on long-running clusters**: very verbose (e.g., DEBUG-level) logging on a long-lived interactive cluster can hit log rotation, losing early events — for long debugging sessions, prefer job clusters (spin up, run, terminate) so the full log for that specific run is captured cleanly.
4. **No logs at all for a task**: task may have failed **before scheduling** (e.g., cluster failed to start, or a library/init-script failure) — check the **cluster event log**, not task logs, for cluster-startup-phase failures (library install failure, cloud provider quota exceeded, init script error) — a very common "job fails instantly with no useful task log" root cause.

---

## 7. Diagnosing Skew and Spill on Databricks `[ASSOC][PROF]` (core exam skill)

### 7.1 Data Skew

**What**: Uneven distribution of data across partitions — typically because a `groupBy`/`join` key has a few disproportionately common values (a classic real-world example: a `country` column where 90% of rows are `"US"`).

**Why it matters**: Spark parallelism is bounded by the **slowest task** in a stage. One skewed partition = one task doing 100x the work of its peers = the whole stage (and thus the whole job) waits on it, while other executors sit idle — directly wastes the DBUs you're paying for.

**Diagnosis workflow (this is literally an exam scenario)**:
1. Open the **Spark UI → Stages** tab, find the long-running stage.
2. Look at the **task duration distribution** (min/25th/median/75th/max). A max >> median (e.g., median 4s, max 8 minutes) = skew signature.
3. Sort tasks by duration descending; note the **partition/task ID** and cross-check **shuffle read size** per task — the long-pole task usually also shows a much larger shuffle read size than its peers.
4. Confirm the *cause* by profiling the join/groupBy key's value distribution directly:
   ```python
   df.groupBy("country").count().orderBy(F.desc("count")).show(20)
   ```

**Remediations** `[PROF]`:
| Technique | When to Use |
|---|---|
| **Salting**: append a random suffix (`0`–`N`) to the skewed key before the shuffle, join/aggregate on the salted key, then aggregate again to remove the salt. | Skew from a genuinely huge single key (e.g., NULL keys or a dominant category) that AQE can't fully fix alone. |
| **Adaptive Query Execution (AQE) skew join optimization** (`spark.sql.adaptive.skewJoin.enabled = true`, on by default in recent DBR) | Default first line of defense — Spark auto-splits oversized partitions at runtime during a sort-merge join. Check Spark UI SQL tab for a "skew join" annotation confirming it fired. |
| **Broadcast join** instead of shuffle join | When one side of the join is small enough to fit in executor memory (`spark.sql.autoBroadcastJoinThreshold`, default 10MB, tunable) — eliminates the shuffle (and thus the skew) entirely for that join. |
| **Isolate and handle the skewed key(s) separately** ("hot key" pattern: split the DataFrame into `skewed_rows` + `normal_rows`, process differently, union results) | Extreme, well-known hot keys (e.g., a single `customer_id = -1` "unknown customer" bucket holding millions of rows). |
| **Repartition on a different/composite key** before a heavy operation | When you control the write and can pre-shape the data. |

### 7.2 Disk Spill

**What**: When an operation (sort, aggregation, join build side) needs more memory than the executor's allotted **execution memory**, Spark spills intermediate data to **local disk** to avoid OOM-crashing.

**Why it matters**: Spilling is *correct* but *slow* — disk I/O is orders of magnitude slower than memory. A job that "works" but runs 10x slower than expected is very often a spill problem, not a skew problem (though the two frequently co-occur, since a skewed partition is also the one most likely to spill).

**Diagnosis**:
1. Spark UI → **Stages** tab → add columns (via the small gear/column-selector icon) for **"Spill (Memory)"** and **"Spill (Disk)"** if not shown — non-zero values confirm spill occurred.
2. Executors tab → check **disk usage** growth correlating with the slow stage.
3. Cluster **Metrics** tab (Part §5) shows a disk I/O spike matching the timeframe.

**Remediations**:
- Increase **executor memory** (bigger node type / adjust `spark.executor.memory`) so operations fit in memory.
- **Repartition to more, smaller partitions** so each task handles less data (`df.repartition(n)` or tune `spark.sql.shuffle.partitions`, especially important since its default of 200 is frequently wrong for both very small and very large datasets — a classic exam gotcha).
- Let **AQE's "coalesce partitions"** feature (`spark.sql.adaptive.coalescePartitions.enabled`) auto-merge small shuffle partitions to reduce overhead when the default 200 is too granular for a small job.
- Reduce the amount of data going into the memory-heavy operator in the first place: filter/select early (predicate & projection pushdown), avoid unnecessary wide `SELECT *`.

### 7.3 Where else
- If you've tuned **ADF Data Flows** (Spark-based under the hood), the same skew/spill concepts exist there too, just abstracted behind ADF's "Data Flow debug" partitioning stats UI — much less granular than Databricks' Spark UI.
- Plain local PySpark: identical diagnosis via `http://localhost:4040`, same `spark.sql.shuffle.partitions`/AQE configs — this is 100% transferable, framework-level knowledge, not a Databricks-only feature.

### 7.4 Practicing locally
```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("SkewDemo").getOrCreate()

# Simulate skew: 90% of rows share one key
import random
data = [(1 if random.random() < 0.9 else random.randint(2, 1000), i) for i in range(2_000_000)]
df = spark.createDataFrame(data, ["key", "val"])
df.groupBy("key").count().explain("formatted")   # inspect plan
df.groupBy("key").agg(F.sum("val")).count()       # trigger the job, then check http://localhost:4040
```

### 7.5 Edge Cases — Skew/Spill
1. **AQE skew handling doesn't fire**: AQE skew-join optimization only applies to **sort-merge joins during shuffle**, not to `groupBy` aggregation skew in all cases, and requires AQE to be enabled *and* the query to actually go through adaptive re-planning (won't trigger on very small stages below Spark's size thresholds) — don't assume "AQE is on" always fixes skew; verify via the SQL plan.
2. **Salting adds a second aggregation step**: forgetting the "un-salt and re-aggregate" step is a common bug that silently produces **wrong results** (partial aggregates per salt bucket, never combined) — always validate row/aggregate counts after implementing salting.
3. **Spill with plenty of free cluster memory**: memory is often **per-executor**, not cluster-wide — a cluster can have tons of *aggregate* free memory while one executor handling a skewed partition individually spills; sizing fixes must target per-executor memory, not just "add more workers."
4. **Broadcast join OOMs the driver/executors**: if the "small" table wasn't actually small (stale statistics, or a filter that didn't reduce it as expected), forcing a broadcast (`F.broadcast(df)`) can crash the job — always confirm actual size, not assumed size, especially after upstream schema/data changes.
5. **Small-file skew** (different from key skew): many tiny files (e.g., from streaming micro-batches or over-partitioned writes) creates task-count skew — mitigated by `OPTIMIZE` (compaction) on Delta tables, not by join-key salting.

---

## 8. Photon Engine `[ASSOC][PROF]`

### 8.1 What it is
**Photon** is Databricks' native, vectorized query execution engine (written in C++, not JVM bytecode), a drop-in replacement for parts of Spark's execution layer that accelerates SQL and DataFrame operations (scans, filters, aggregations, joins, sorts, and increasingly writes) while remaining API-compatible — you don't rewrite code to use it, you enable it on the cluster/warehouse.

### 8.2 Why it matters
- Typically delivers substantial speedups (often cited 2–8x depending on workload) for scan/filter/aggregate/join-heavy SQL and DataFrame workloads, translating directly to **lower DBU-hours for the same work** — a direct cost lever (fewer minutes running = fewer DBUs billed), even though the **Photon DBU rate itself is higher per hour** than non-Photon — the net cost effect depends on whether the speedup outpaces the rate premium (an explicit Professional-exam cost-reasoning point: "Photon costs more per DBU-hour but can cost less overall").
- Enabled by default on SQL Warehouses; toggleable on all-purpose/job clusters via the cluster UI ("Use Photon Acceleration" checkbox) or `spark.databricks.photon.enabled`-style runtime selection at cluster creation (Photon is really a **runtime version** choice, not just a flag).

### 8.3 What Photon does NOT accelerate
- Arbitrary **Python/Scala UDFs** (row-by-row user code can't be vectorized by Photon — it falls back to standard JVM/Python execution for those operators) — a key exam trap: "will Photon speed up my `pandas_udf`-heavy pipeline?" → partially, only the surrounding relational operators, not the UDF body itself (though `pandas_udf`/Arrow-vectorized UDFs already get *some* benefit from columnar batching independent of Photon).
- Certain complex/legacy data types or operators may not (or may not yet, depending on DBR version) have a Photon-native implementation and **silently fall back** to non-Photon execution for that specific operator — verify via the Spark UI/Query Profile which nodes actually ran on Photon (look for Photon-labeled operators in the plan) rather than assuming full-plan Photon coverage.

### 8.4 Where else
No direct ADF equivalent (ADF doesn't have its own execution engine — it delegates compute to Databricks/Synapse/SQL DB, so "enabling Photon" would happen *inside* the Databricks activity's cluster config, if ADF is orchestrating a Databricks job). Conceptually similar to other vectorized engines you may know of (e.g., Apache Arrow-based / native-code accelerators for Spark like Gluten/Velox in the broader OSS ecosystem) — Photon is Databricks' proprietary implementation of this general "native vectorized execution" idea.

### 8.5 Free Edition / Local
- **Free Edition**: serverless SQL warehouses and serverless compute run Photon by default — fully observable via Query Profile (Part 1 §2.3), good for practicing "spot Photon vs non-Photon" plan-reading.
- **Locally**: Photon is **proprietary Databricks-runtime code, not available in OSS Apache Spark** — cannot run it locally. Understand it theoretically as above; when practicing locally, you're always on standard JVM Spark execution, which is fine for learning every other concept (skew, spill, shuffle, AQE) since those are OSS-Spark-native.

### 8.6 Edge Cases — Photon
1. **Cluster shows Photon enabled but a specific query doesn't speed up**: check whether the bottleneck is a non-vectorizable UDF, or an operator without Photon support yet (falls back silently) — Query Profile will show which nodes executed on Photon vs. not.
2. **Photon increases cost for short/low-complexity jobs**: for trivial queries the higher per-DBU-hour rate isn't offset by enough runtime reduction — cost-optimization judgment (Part 4) means not blindly enabling Photon everywhere; profile representative workloads first.
3. **Memory error differences**: Photon's native memory management is separate from JVM heap, so Photon-related OOM/spill symptoms can look different in metrics (native memory usage) than classic JVM executor memory pressure — don't assume identical tuning knobs (e.g., JVM heap flags) directly control Photon's native memory.

---
*(Continue to D8_04_Cluster_Sizing_Autoscaling_Spot_Cost_Tagging.md)*
