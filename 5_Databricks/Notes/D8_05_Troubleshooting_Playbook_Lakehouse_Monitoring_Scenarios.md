# D8 — Part 5 of 5: Troubleshooting Playbook, Lakehouse Monitoring & Worked Scenarios

---

## 12. Troubleshooting Failed Jobs — General Playbook `[ASSOC][PROF]`

### 12.1 What/Why
Both exams test a **systematic diagnostic sequence**, not memorized fixes. Random guessing ("just add more workers") is the wrong exam instinct — the tested skill is *where to look, in what order*, to find root cause before acting.

### 12.2 The Standard Triage Sequence
```
1. Job Run page → what task failed, what's the top-level error?
2. Is it an INFRASTRUCTURE failure or a CODE/DATA failure?
   ├─ Infra: cluster failed to start, library install failed, quota exceeded,
   │         node lost (spot reclamation), network/permission error
   │         → check Cluster Event Log (cluster startup phase)
   └─ Code/Data: exception during execution, bad schema, null pointer,
                 OOM, timeout
                 → check Spark UI (Jobs/Stages/SQL tab) for the failing job/stage
                 → check Driver + Executor logs for the full stack trace
3. If SLOW (not failed): Spark UI Stages tab → task duration distribution
   ├─ Long tail (max >> median) → SKEW (Part 3 §7.1)
   ├─ Spill (Memory)/(Disk) columns non-zero → SPILL (Part 3 §7.2)
   ├─ Many tiny tasks, low per-task time, huge overhead → too many small
   │  files / over-partitioned → compaction (OPTIMIZE) or repartition
   └─ Single task/partition (task count = 1) → under-partitioned / no
      parallelism → repartition, check upstream write partitioning
4. If cost is the complaint (not failure/slowness):
   → system.billing.usage + cluster event log (idle-time audit)
   → check cluster type (all-purpose vs job), auto-termination setting,
     Photon on/off relative to workload, spot usage
5. Cross-reference System Tables (system.lakeflow, system.access.audit)
   for historical pattern: is this a one-off or a recurring/regressing issue?
6. Fix root cause → Repair Run (not full rerun) where possible →
   confirm via Query Profile / Spark UI re-check → set an Alert so it's
   caught automatically next time (Part 2 §3.4)
```

### 12.3 Common Root-Cause Categories & Signatures

| Symptom | Likely Root Cause | Where to Confirm |
|---|---|---|
| Job fails instantly, no task ever starts | Cluster startup failure (library conflict, init script error, cloud quota) | Cluster Event Log |
| Job runs a while then dies with OOM | Driver OOM (bad `.collect()`) or executor OOM (skew/spill/undersized node) | Spark UI Stages + driver/executor logs |
| Job succeeds but is much slower than yesterday | Data volume grew, upstream schema/skew changed, stats went stale (affecting join strategy), or a competing job crowding a shared cluster | Compare Spark UI plans/stage stats across runs; check Query History trend |
| Job intermittently fails, succeeds on manual retry | Transient infra (spot reclamation, network blip) or race condition/non-determinism in code | Cluster Event Log timestamps vs. failure timestamps |
| Job succeeds, output row count is 0 or wrong | Not a "monitoring" issue per se — a data/logic bug; job-run "success" ≠ data correctness (§13) | Data quality checks / Lakehouse Monitoring, not job-run status |
| Dashboard/SQL query suddenly slow | Query Profile shows full scan instead of pruning (stats stale, missing Z-order/liquid clustering), or warehouse queuing (undersized/over-concurrent) | Query History + Query Profile (Part 1 §2) |

### 12.4 Edge Cases
1. **The error message is misleading**: e.g., a generic `"Job aborted due to stage failure"` in the top-level summary almost always requires drilling into the *specific task's* stderr for the real exception — never stop at the top-level message.
2. **Works locally, fails on Databricks (or vice versa)**: usually environment/library version mismatch (different DBR default library versions vs. your local pip environment), or a **cluster-size-dependent** bug (works with 1 partition locally, breaks with 200 partitions in prod) — always test with realistic parallelism, not just `local[1]`.
3. **"It worked yesterday, nothing changed"**: check **upstream data** first (schema drift, a NULL-heavy new batch, a duplicate load) before assuming platform/code regression — most "nothing changed" failures are actually a data change.
4. **Shared all-purpose cluster "randomly" gets slow**: another user/job on the same shared interactive cluster is consuming resources — this is a strong argument (exam-testable) for **isolating production jobs on dedicated job clusters**, never running production workloads on a shared interactive cluster.

---

## 13. Lakehouse Monitoring Basics `[PROF]`

### 13.1 What it is
**Lakehouse Monitoring** is Databricks' built-in **data-quality/data-drift monitoring** feature for Unity-Catalog tables: you attach a monitor to a table, and Databricks automatically computes and tracks statistical **profile metrics** (null rates, distinct counts, min/max, distributions per column) and **drift metrics** (how those statistics change over time or vs. a baseline) on a schedule, storing results in auto-generated **metric tables**, with an auto-generated **dashboard** for visualization.

### 13.2 Why it matters — distinguishing job monitoring from data monitoring
This is the deliberate conceptual bridge the exam draws: **job-run monitoring (§3, §12) tells you the pipeline *process* succeeded; Lakehouse Monitoring tells you the *data* is still trustworthy.** A job can report "Succeeded" while silently ingesting a batch that's 90% NULL in a critical column, or where a category's distribution has drastically shifted (a classic ML feature-drift concern too) — job-run status alone will never catch that.

### 13.3 Monitor Types
| Type | Use Case |
|---|---|
| **Snapshot** | Point-in-time profiling of a full table (good for dimension tables, reference data). |
| **Time Series** | Tables with a timestamp column — tracks metrics per time window (e.g., daily drift on a fact table). |
| **Inference** (ML-specific) | Model input/output tables — tracks prediction drift, label distribution, useful for MLOps monitoring, tying into model quality alongside data quality. |

### 13.4 Where else
Conceptually parallel to **Great Expectations** or **dbt tests** (data quality assertion frameworks) you may have used, and to **Azure Purview's data quality features** — but Lakehouse Monitoring's differentiator is that it's **automatic, statistical/drift-based profiling**, not manually written pass/fail assertions (compare/contrast with **Delta Live Tables' `expect`/expectations**, which *are* manually written row-level assertion rules — the two are complementary: DLT expectations = "hard rules I define," Lakehouse Monitoring = "automatic statistical profiling + drift detection I don't have to hand-write").

### 13.5 Free Edition / Local
- **Free Edition**: Lakehouse Monitoring requires Unity Catalog and generally sits on paid-tier feature availability that can be limited/absent on a free workspace — **explain theoretically** if unavailable: understand the monitor-type decision table above and the profile/drift-metric concept, and practice the *adjacent, always-available* skill of hand-writing your own data-quality checks in PySpark (which is good practice regardless):
  ```python
  from pyspark.sql import functions as F
  null_rate = df.select(
      (F.sum(F.col("customer_id").isNull().cast("int")) / F.count("*")).alias("null_rate")
  ).collect()[0]["null_rate"]
  assert null_rate < 0.01, f"customer_id null rate too high: {null_rate}"
  ```
- **Locally**: no Lakehouse Monitoring equivalent (Unity-Catalog-only, Databricks-managed); the PySpark snippet above is the portable, hand-rolled substitute concept for learning purposes.

### 13.6 Edge Cases
1. **Monitor flags "drift" on a legitimately-changed business pattern** (e.g., a real seasonal sales spike, not a data bug) — statistical drift detection produces **false positives** by design; always pair automated drift alerts with human/business context before treating every alert as a pipeline bug.
2. **Monitoring refresh schedule lags the actual data pipeline schedule**: if the monitor refreshes daily but the table updates hourly, you get **stale quality signals** — align monitor refresh cadence with the underlying pipeline's freshness SLA.
3. **Monitoring cost**: computing profile/drift metrics is itself a compute job (consuming DBUs) — over-monitoring (e.g., column-level drift on every column of a huge wide table, refreshed too frequently) is itself a cost-optimization consideration tying back to Part 4.

---

## 14. Worked Exam-Style Scenarios

### 14.1 Scenario A — Diagnose a Slow/Failed Job Using Spark UI + System Tables

**Prompt**: *"A nightly job that usually finishes in 20 minutes now takes 2 hours. Diagnose it."*

**Walkthrough**:
1. **Workflows → job run** → confirm it "succeeded slowly" (not failed) — rules out exception-based troubleshooting, points to performance triage (§12.3 row 3).
2. **Query `system.lakeflow.job_run_timeline`** to confirm this is a *regression* (compare today's duration vs. the trailing 30-day average) rather than a one-off, and to see if a specific **task** within the multi-task job is the one that regressed (vs. all tasks equally slower, which would suggest a cluster/infra-wide issue instead of a data-shape issue).
3. Open **Spark UI for that run** → **Stages tab**, sort by duration → identify the longest stage.
4. Check the **task duration distribution** for that stage:
   - If skewed (max >> median): confirm via `groupBy(key).count().orderBy(desc)` on the suspected join/group key → **skew** confirmed → apply AQE check / salting / broadcast fix (Part 3 §7.1).
   - If evenly slow across all tasks with non-zero **Spill (Memory/Disk)**: **spill** → check node memory sizing, consider `spark.sql.shuffle.partitions` tuning or a memory-optimized node type (Part 3 §7.2, Part 4 §9.4).
5. Check **SQL tab plan**: did a join that used to broadcast now shuffle instead? (Could mean upstream table grew past `autoBroadcastJoinThreshold`, or statistics went stale.) — cross-check with `system.access.table_lineage`/recent upstream job runs for a data-volume change.
6. Check **Cluster Event Log** for the run: any **spot reclamation** events correlating with the slow window? (Part 3 §6.6 edge case #1.)
7. **Conclusion pattern to state on the exam**: name the specific stage, the specific signature (skew vs spill vs shuffle-strategy-change vs infra event), and the specific remediation — not a generic "scale up the cluster" answer.

### 14.2 Scenario B — Propose a Cost-Optimized Cluster Config

**Prompt**: *"Design a cluster config for a nightly batch ETL job that reads 500GB of Parquet, does heavy aggregations, and must finish within a 2-hour SLA. Optimize for cost."*

**Walkthrough / recommended config with justification**:
1. **Cluster type: Job cluster**, not all-purpose — lower DBU rate, zero idle cost since it terminates after the run (Part 4 §9.3, §11.3).
2. **Node type: Memory-optimized** — "heavy aggregations" is the signal; memory headroom reduces spill risk (Part 3 §7.2, Part 4 §9.4).
3. **Autoscaling**: set `min_workers` to a size that comfortably handles the *typical* 500GB load without heavy reliance on scale-up latency (since there's a hard SLA, don't rely purely on aggressive autoscale-from-zero — combine a reasonable floor with a headroom ceiling: e.g., `min=4, max=8`) — justify via Part 4 §9.5 edge case #1 (autoscale lag risk vs. SLA).
4. **Instance mix**: **on-demand driver**, workers on **spot with on-demand fallback** for the cost discount, acceptable because nightly batch ETL is fault-tolerant/restartable and not latency-critical at the *task* level (only the *overall job* has an SLA, and retries/fallback protect that) — Part 4 §10.3.
5. **Photon: enabled** — heavy aggregations are exactly the vectorizable workload shape Photon accelerates well; justify the higher per-DBU-hour rate by the expected runtime reduction helping *both* cost (fewer DBU-hours) and the SLA (Part 3 §8.2, Part 4 §11.2).
6. **Tags**: apply `team`, `project`, `env=prod` custom tags at job-cluster creation for chargeback visibility (Part 4 §11.4).
7. **Auto-termination**: implicit/moot for a job cluster (terminates on completion automatically) — call this out explicitly to show understanding of *why* job clusters are the cost-correct default vs. all-purpose.
8. **Data-layer complement** (shows full-stack reasoning): mention that `OPTIMIZE`/compaction and appropriate partitioning on the source Delta table reduce bytes scanned, compounding the compute-level savings — cost optimization isn't cluster-config alone.

### 14.3 Scenario C — Set Up an Alert for a Failing Pipeline

**Prompt**: *"Set up alerting so the on-call engineer is notified within minutes if the nightly ingestion job fails."*

**Two valid approaches — know both, explain the trade-off**:

**Approach 1 — Native Job Notification (simplest)**
- On the Job (or specific critical Task) → **Notifications** → add **"On Failure"** email and/or **webhook** (e.g., to a Slack incoming-webhook URL or PagerDuty integration URL) (Part 2 §3.4).
- Pros: zero extra infra, fastest to set up, fires immediately on that job's failure.
- Cons: per-job configuration (doesn't scale to "alert me on *any* job failing across the workspace" without repeating config everywhere); tied to that job's own retry/timeout settings.

**Approach 2 — System-Table-Driven SQL Alert (scalable, Professional-level pattern)**
- Create a **Databricks SQL Alert** on a SQL Warehouse, backed by a query like:
  ```sql
  SELECT job_id, run_id, result_state, period_end_time
  FROM system.lakeflow.job_run_timeline
  WHERE result_state = 'FAILED'
    AND period_end_time >= current_timestamp() - INTERVAL 15 MINUTES;
  ```
- Alert condition: "value present" / row count > 0 on a schedule matching your alert-latency requirement (e.g., every 5 minutes to satisfy a "within minutes" SLA).
- Attach a **notification destination** (email/Slack/webhook/PagerDuty) to the alert.
- Pros: **one alert covers every job workspace-wide** (or filter to a specific job/team via WHERE clause + tags), decoupled from any single job's own config, easy to extend (e.g., also alert on duration-threshold breaches, not just hard failures, by joining against historical average duration).
- Cons: slight latency = alert schedule interval (not instantaneous like a native failure webhook); depends on system tables being enabled and populated with acceptable latency (Part 2 §4.7 edge case #1 — don't set the check interval tighter than the table's actual data latency).

**Exam-ready synthesis**: mention **both**, and note that in a mature production setup these are often **combined** — native per-job notifications for immediate task-level failure, plus a system-table-driven alert as a **safety net** that catches anything a per-job config might have missed (e.g., a newly added job someone forgot to configure notifications on).

---

## 15. Full Topic Coverage Checklist (self-check against the D8 syllabus)

- [x] Spark UI on Databricks (all tabs, DAG hierarchy)
- [x] Query history for SQL warehouses (+ Query Profile)
- [x] Job run monitoring and alerting (native + system-table-driven)
- [x] System tables — billing, lineage, audit (+ information_schema, compute)
- [x] Cluster metrics
- [x] Driver/executor logs
- [x] Diagnosing skew on Databricks
- [x] Diagnosing spill on Databricks
- [x] Photon engine (what it does/doesn't accelerate, cost trade-off)
- [x] Cluster sizing (node types, cluster types)
- [x] Autoscaling strategy (+ edge cases)
- [x] Spot vs on-demand instance mix
- [x] DBU cost awareness (rate differences by compute type)
- [x] Tagging for cost attribution
- [x] Troubleshooting failed jobs (systematic playbook)
- [x] Lakehouse Monitoring basics
- [x] Scenario: diagnose slow/failed job via Spark UI + system tables
- [x] Scenario: propose cost-optimized cluster config
- [x] Scenario: set up alert for failing pipeline

*End of D8 module.*
