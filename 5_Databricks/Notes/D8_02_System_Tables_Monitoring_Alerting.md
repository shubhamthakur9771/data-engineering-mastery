# D8 — Part 2 of 5: System Tables, Job Run Monitoring & Alerting

---

## 3. Job Run Monitoring `[ASSOC][PROF]`

### 3.1 What it is
Every Databricks **Job** (a Workflow — one or more Tasks with dependencies, triggers, and a schedule) produces **Job Runs**. The Workflows UI (Jobs & Pipelines → job → Runs tab) shows a run history: status (`Succeeded`/`Failed`/`Running`/`Skipped`/`Cancelled`/`Timed Out`), duration, trigger type (scheduled/manual/API/file-arrival/continuous), and a **Gantt/matrix view** of task-level status across runs.

### 3.2 Why it matters
This is the orchestration-layer monitoring equivalent of **ADF's "Monitor" tab** (pipeline runs, activity runs, trigger runs) — if you know ADF monitoring, this maps almost 1:1:

| ADF Concept | Databricks Workflows Equivalent |
|---|---|
| Pipeline | Job |
| Activity | Task |
| Pipeline Run | Job Run |
| Activity Run | Task Run |
| Trigger (schedule/tumbling window/event) | Trigger (cron/file arrival/continuous/table-update) |
| Alerts via Azure Monitor action groups | Job email/webhook notifications + System Tables + external alerting |

### 3.3 Drilling into a failed run
Click a failed run → click the failed task → you get:
- **Error message + stack trace** (top-level summary).
- Link to the **Spark UI for that specific task run** (see Part 1).
- Link to **driver logs / stdout / stderr** (see §6 below).
- **Repair Run** capability: re-run only the failed/downstream tasks instead of the whole job — an efficiency feature with no ADF equivalent (ADF requires re-running the full pipeline or building manual retry logic).

### 3.4 Notifications / Alerting on Job Failures `[PROF]`
Configure at the **Job level** or **Task level**:
- **Email notifications**: on start / on success / on failure / on duration threshold exceeded (a.k.a. "streaming backlog" style SLA alert).
- **Webhook notifications**: POST to an external endpoint (PagerDuty, Slack via incoming webhook, ServiceNow, custom Azure Function/Logic App) — this is how you replicate **ADF's Azure Monitor Action Group alerting** inside Databricks.
- **System-table-driven alerting** (more robust, "paid tier at scale" pattern): schedule a Databricks SQL **Alert** (SQL Warehouses → Alerts) on a query against `system.lakeflow.job_run_timeline` (or legacy `job_runs`) that checks `result_state = 'FAILED'` in the last N minutes, then attach a notification destination to the alert. This decouples alerting logic from any single job's config and lets you build one alert that watches *all* jobs.

### 3.5 Where else this shows up
- Directly parallels **ADF Monitor + Alerts & Metrics blade** (Azure Monitor metrics: `PipelineFailedRuns`, action groups with email/SMS/webhook/Logic App actions).
- Locally with plain PySpark there's no orchestrator at all — you'd hand-roll retry/notification logic in Python (e.g., `try/except` + `smtplib`/`requests.post` to a webhook) or use an external orchestrator (Airflow) which has its own DAG-run monitoring UI conceptually identical to Databricks Workflows.

### 3.6 Free Edition / Local practice
- **Free Edition** includes Databricks Workflows with real scheduling, retries, and email notifications — fully practice-able. Webhook/System-table-driven SQL Alerts are also available since Free Edition includes a serverless SQL warehouse and system tables (though some system tables/billing granularity may be limited vs. a paid account with actual billable usage history).
- **Locally**: simulate orchestration + alerting with a tiny Python wrapper:
  ```python
  import traceback, requests
  def run_with_alert(job_fn, webhook_url):
      try:
          job_fn()
      except Exception as e:
          requests.post(webhook_url, json={"text": f"Job failed: {e}\n{traceback.format_exc()}"})
          raise
  ```
  This mirrors the *concept* (not the product) of task-failure webhook alerting.

### 3.7 Edge Cases — Job Monitoring
1. **A task shows "Succeeded" but downstream data looks wrong**: job-run status only reflects *process* success (exit code 0 / no exception), not *data quality* — this is why **Lakehouse Monitoring** (Part 5) and expectations (DLT) exist as a separate concern from job-run monitoring.
2. **A job is stuck "Running" indefinitely**: check cluster event log for a stuck cluster start, or Spark UI for a task hung on a skewed shuffle — set a **Timeout** at job/task level to fail-fast instead of silently hanging (an exam-favorite remediation).
3. **Flaky failures intermittently succeed on retry**: configure **task-level automatic retries with exponential backoff** — but be careful: retries on a **non-idempotent** task (e.g., an `INSERT` without `MERGE`/overwrite semantics) can duplicate data. Always design tasks idempotently (use `MERGE INTO`, `INSERT OVERWRITE`, or `COPY INTO` with dedup) before enabling retries — classic Professional-exam trap.
4. **Multi-task job partially fails**: downstream tasks with `depends_on` are auto-skipped; use **"Repair Run"** to re-run only the failed branch, not the whole DAG — saves compute cost vs. ADF's typical full-pipeline rerun pattern.
5. **File-arrival trigger doesn't fire**: verify the trigger's underlying mechanism (cloud storage event notification) — on Azure this needs Event Grid wired to the storage account; silent misconfiguration here is a common real-world gotcha, conceptually identical to ADF Storage Event Triggers needing Event Grid too.

---

## 4. System Tables — Billing, Lineage, Audit `[PROF]` (heavily weighted)

### 4.1 What it is
**System Tables** are Databricks-managed Delta tables living in the built-in `system` catalog (Unity-Catalog-backed), auto-populated by the platform itself, giving SQL-queryable observability across the **entire account/workspace** — no manual instrumentation required. They are the backbone of most Professional-level cost/governance/lineage questions.

### 4.2 Key schemas & tables to know

| Schema | Table (examples) | What it Captures |
|---|---|---|
| `system.billing` | `usage`, `list_prices` | Every billable unit of consumption (DBUs, cloud infra) per workspace, cluster/warehouse, SKU, tag, timestamp — **the** source table for cost attribution & chargeback. |
| `system.access` | `audit` | Every control-plane action: who ran what, created what, changed permissions, logged in — compliance/security audit trail. |
| `system.lakeflow` | `job_run_timeline`, `job_task_run_timeline`, `jobs` | Structured job/task run history queryable via SQL — power the "SQL-alert on failed jobs" pattern from §3.4. |
| `system.compute` | `clusters`, `warehouses`, `node_types` | Cluster/warehouse configuration snapshots over time — useful for auditing "who changed this cluster's autoscaling config." |
| `system.information_schema` | (standard) `tables`, `columns`, `table_privileges` | Standard SQL metadata catalog (ANSI information_schema pattern), not Databricks-specific but exposed the same way. |
| Unity Catalog **Lineage** (`system.access.table_lineage`, `column_lineage`) | Column/table-level lineage — which notebook/job/query read from and wrote to which table. | Impact analysis ("if I drop this column, what breaks downstream") and root-cause tracing ("which job corrupted this table"). |

### 4.3 Why it matters — Cost Attribution via Tagging + `system.billing.usage`
The canonical Professional-exam workflow:
1. **Tag** clusters/jobs/warehouses (`cost_center`, `team`, `environment=prod/dev`) at creation — via cluster policies or job definitions (`custom_tags`).
2. Query `system.billing.usage`, which includes those tags in a `custom_tags` (map/struct) column, joined to `system.billing.list_prices` to convert DBUs → $ estimate.
3. Aggregate by tag → produces a chargeback/showback report per team, exactly analogous to **Azure Cost Management + Tags** for attributing Azure resource spend per cost center.

```sql
SELECT
  usage_metadata.job_id,
  custom_tags['team'] AS team,
  sku_name,
  SUM(usage_quantity) AS total_dbus
FROM system.billing.usage
WHERE usage_date >= current_date() - INTERVAL 30 DAYS
GROUP BY ALL
ORDER BY total_dbus DESC;
```

### 4.4 Lineage — What/Why
Unity Catalog automatically captures **table-level and column-level lineage** for any read/write done via Spark/SQL on UC-governed tables — no extra code needed (contrast with manually building an OpenLineage/Purview integration in a non-UC setup). Exposed in two ways:
- **UI**: Catalog Explorer → table → "Lineage" tab → visual upstream/downstream graph, drillable to the *notebook cell / job / dashboard* that produced the edge.
- **SQL/system tables**: `system.access.table_lineage` for programmatic impact-analysis queries.

Where else: directly comparable to **Microsoft Purview lineage** (which can also scan ADF pipelines and Databricks) — if you've used Purview with ADF, Unity Catalog lineage is the "built-in, zero-config, Databricks-native" version of the same idea.

### 4.5 Audit Logs — What/Why
`system.access.audit` (or the older workspace-level audit log delivery to cloud storage, pre-system-tables) captures **every API call**: cluster create/terminate, notebook run, permission grant, table drop, login, etc. — with `event_time`, `user_identity`, `service_name`, `action_name`, `request_params`, `response`.

Use cases:
- Security forensics ("who dropped this table at 2 AM").
- Compliance reporting (SOC2/HIPAA access reviews).
- Debugging "who changed this job's schedule."

### 4.6 Free Edition / Local
- **Free Edition**: System tables exist and are queryable, but since there's no real billing account behind a free workspace, `system.billing.usage` may be **empty or heavily restricted** (billing system tables require being an account admin on a workspace with actual usage/billing enabled — this is a **paid-plan-specific limitation**). **Theoretical explanation + worked example is the right approach here**: understand the schema and practice the *querying pattern* against `system.lakeflow` / `system.access.audit`, which are more likely populated even on a light-usage workspace, and reason through the billing query above conceptually.
- **Locally**: there is **no equivalent** to system tables in OSS PySpark — this is a fully Databricks-platform-managed governance feature (requires Unity Catalog, which is Databricks-only). Understand it theoretically; there's nothing to "run locally" here except manually logging your own metadata (e.g., wrapping every job with custom logging to a Delta table) to *simulate* the pattern for learning purposes.

### 4.7 Edge Cases — System Tables
1. **`system.billing.usage` doesn't reflect real-time cost**: there's typically a **latency window** (usage records land with some delay, often up to a few hours) — don't build real-time cost-circuit-breakers directly off this table; it's for reporting/attribution, not instant kill-switches.
2. **Tags missing on `system.billing.usage` rows**: happens when clusters/jobs were created **without** the tag (tags aren't retroactive) or when using **serverless compute**, where tagging support/behavior can differ from classic clusters — always verify tag propagation end-to-end before building a chargeback dashboard on it.
3. **System tables require enabling** (they're schemas that must be turned on by an account admin, and Unity Catalog must be enabled workspace-wide) — a classic "why is `system.billing.usage` empty/missing" troubleshooting root cause is that the schema was simply never enabled.
4. **Lineage gaps**: lineage capture requires the read/write to go through Unity-Catalog-aware code paths; **raw RDD APIs**, certain JDBC writes, or non-UC clusters can produce **incomplete lineage graphs** — a key edge case for "why is my lineage graph missing an edge."
5. **Audit log completeness depends on plan tier**: verbose/enhanced audit logging (e.g., notebook command-level audit) can be a **premium/enterprise-tier feature**; base audit logging (control-plane actions) is broadly available. Explain theoretically if unavailable on your tier: enhanced audit adds row-level "who ran this exact SQL/command" fidelity on top of the standard "who called this API" fidelity.

---
*(Continue to D8_03_Cluster_Metrics_Logs_Skew_Spill_Photon.md)*
