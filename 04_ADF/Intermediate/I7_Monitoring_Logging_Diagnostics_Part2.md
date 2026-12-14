# Module I7 — Monitoring, Logging & Diagnostics (Part 2 of 2)

> Continuing from Part 1. Prerequisite: Diagnostic settings already routing PipelineRuns / ActivityRuns / TriggerRuns / AllMetrics to `log-adf-learning-dev` (Resource-Specific mode), with a handful of test runs (including at least one forced failure) already generated.

---

## Subtopic 4 — Azure Monitor Metrics for Data Factory

### 1. WHAT
**Metrics** in Azure Monitor are lightweight, numeric, time-series data points (e.g., "number of failed pipeline runs in this 1-minute bucket") automatically emitted by every ADF instance — completely separate from the detailed JSON logs discussed in subtopics 1–3. Metrics live in Azure Monitor's dedicated time-series database and are visualized via the **Metrics** blade on the Data Factory resource, independent of whether you've configured diagnostic settings at all (metrics are "free" and always-on; diagnostic settings just optionally *also* copy them into Log Analytics as the `AllMetrics` category, which is why you checked that box in Part 1).

Key ADF metrics include: `PipelineSucceededRuns`, `PipelineFailedRuns`, `ActivitySucceededRuns`, `ActivityFailedRuns`, `TriggerSucceededRuns`, `TriggerFailedRuns`, `IntegrationRuntimeCpuUtilization`, `IntegrationRuntimeAvailableMemory`, and `IntegrationRuntimeQueueLength` (relevant once you have Self-Hosted or Managed VNet IRs).

### 2. WHY
- Metrics are **cheap and fast to query/visualize** compared to full logs — they exist for building lightweight, always-on dashboards and threshold-based alerts (subtopic 6) without needing to parse JSON or write KQL.
- They answer "**how many / how much / what rate**" questions instantly (a single number over time), whereas logs answer "**what exactly happened and why**" (detailed per-run diagnosis). Production monitoring strategy almost always layers both: metrics for at-a-glance health + alerting thresholds, logs for deep root-cause investigation once a metric alert fires.
- This two-tier pattern (cheap aggregate metrics for alerting, expensive detailed logs for investigation) is a universal observability principle, not an ADF quirk.

### 3. WHERE ELSE
- Every Azure resource has this same **Metrics blade** with the same time-series charting UI — Storage accounts have `Transactions`/`Availability`, SQL DB has `DTU percentage`/`Deadlocks`, App Service has `Http5xx`/`ResponseTime`. Learning to read this UI once transfers everywhere.
- This maps directly to the industry-standard **RED/USE monitoring methodology** (Rate, Errors, Duration / Utilization, Saturation, Errors) used across all of DevOps/SRE — `PipelineFailedRuns` is your "Errors," pipeline duration (from logs) is your "Duration," IR CPU/queue length is your "Saturation/Utilization."

### 4. HOW — exact steps
1. Azure Portal → Data Factory resource `adf-learning-dev` → left nav, under **Monitoring** → **Metrics**.
2. **Metric Namespace** dropdown (top of chart builder) → confirm it says **Data Factory**.
3. **Metric** dropdown → select e.g. **Failed pipeline runs metrics** (this is the display name; underlying metric ID is `PipelineFailedRuns`).
4. **Aggregation** dropdown → choose **Sum** (Count is meaningless here; you want total failed runs per time bucket, not an average).
5. Time range picker (top right) → set to **Last 24 hours** or wider to match your test runs.
6. Click **+ Add metric** to overlay a second line, e.g. **Succeeded pipeline runs metrics**, so you get a Succeeded-vs-Failed comparison chart.
7. Optionally click **Apply splitting** → split by dimension **PipelineName** (if available) to see per-pipeline breakdown as separate lines/legend entries instead of one aggregate number.
8. Click **Pin to dashboard** (top right icon) to save this exact chart to an Azure Dashboard for later at-a-glance viewing — this becomes part of your "1 Log Analytics dashboard for pipeline health" practice target later, alongside KQL-based tiles.
9. Chart type toggle (Line/Bar/Area/Scatter/Grid) is available top-right of the chart — Bar is often clearer for discrete counts like run totals.

### 5. EDGE CASES & gotchas
- **Metrics are pre-aggregated and cannot answer "why."** `PipelineFailedRuns = 3` tells you *that* 3 failed, never *which* pipeline, *which* activity, or *what error* — for that you must pivot to Logs/KQL (subtopic 5). A common trainee mistake is trying to over-engineer metrics dashboards to answer investigative questions that only logs can answer.
- **Metric retention is 93 days by default** (longer than the 45-day Monitor-tab log retention, but still finite) — if you need metric trends beyond 93 days, you must also route `AllMetrics` into Log Analytics (which you already did in Part 1) since Log Analytics retention is configurable up to years.
- **Dimension splitting availability varies by metric** — not every ADF metric supports splitting by PipelineName; some only split by FailureType or don't support splitting at all. Don't assume every metric behaves identically.
- **Free tier / cost:** platform metrics themselves (viewing in the Metrics blade) are **always free** — you are never charged just for looking at metrics charts. Cost only enters if you (a) route them into Log Analytics via diagnostic settings (ingestion cost, already covered) or (b) create metric alert rules (subtopic 6, tiny per-rule cost).
- **Interviewer angle:** "What's the difference between a metric and a log in Azure Monitor, and when would you use each?" is an extremely common Azure interview question — the answer is exactly the WHY section above: metrics = cheap/fast/aggregate/alerting; logs = detailed/expensive/investigative.

---

## Subtopic 5 — KQL Queries Against ADF Diagnostic Logs

### 1. WHAT
**KQL (Kusto Query Language)** is the read-only query language used by Log Analytics (and Azure Data Explorer, Application Insights, Microsoft Sentinel) to query the structured tables your diagnostic settings created — primarily `ADFPipelineRun`, `ADFActivityRun`, and `ADFTriggerRun` in Resource-Specific mode. It's a pipe-based (`|`) query language, syntactically closer to a functional data pipeline (think LINQ or a Unix pipe chain) than to SQL, though conceptually similar to SQL's `SELECT/WHERE/GROUP BY`.

### 2. WHY
KQL exists because Log Analytics ingests **massive volumes of semi-structured JSON-like log data** at huge scale (millions/billions of rows across an enterprise), and traditional row-by-row SQL query planners don't scale or express time-series/text-search operations naturally. KQL is purpose-built for: time-windowed filtering (`ago()`, `bin()`), fast full-text-ish filtering (`has`, `contains`), and easy aggregation/visualization piping (`summarize`, `render`) — the exact operations a monitoring engineer performs dozens of times a day.

### 3. WHERE ELSE
- **Microsoft Sentinel** (SIEM/security) uses identical KQL for threat-hunting queries — the skill transfers directly into security engineering roles.
- **Application Insights** (App Service / Function App monitoring) uses the same KQL engine against different tables (`requests`, `exceptions`, `traces`).
- **Azure Data Explorer (ADX/Kusto)** itself is a full analytical database product using this same language for huge time-series/telemetry analytics workloads (e.g., IoT telemetry) — KQL fluency is a transferable, resume-worthy skill independent of ADF.

### 4. HOW — running and building queries
1. Azure Portal → your Log Analytics workspace `log-adf-learning-dev` → left nav → **Logs**.
2. A **Queries** hub may pop up first with pre-built sample queries — you can browse Data Factory's built-in sample queries here (useful starting points), or click **Close** and write your own in the empty query editor.
3. Type or paste a query into the editor pane, then click **Run** (or press Shift+Enter).
4. Results render in a grid below; use the **Chart** tab (next to Results tab) to visualize instead of a raw grid — this is what feeds dashboard tiles.
5. Use **Pin to dashboard** to save a query's chart output as a tile (feeds your practice-target dashboard).

**Core exercise query set (build these yourself, then verify against real data):**

```kql
// 1. All failed pipeline runs in the last 24 hours
ADFPipelineRun
| where TimeGenerated > ago(24h)
| where Status == "Failed"
| project TimeGenerated, PipelineName, RunId, Status, Error
| order by TimeGenerated desc
```

```kql
// 2. Failure count per pipeline, last 7 days
ADFPipelineRun
| where TimeGenerated > ago(7d)
| where Status == "Failed"
| summarize FailureCount = count() by PipelineName
| order by FailureCount desc
```

```kql
// 3. Average and max pipeline duration by pipeline, last 7 days
ADFPipelineRun
| where TimeGenerated > ago(7d)
| where Status == "Succeeded"
| extend DurationMin = datetime_diff('second', End, Start) / 60.0
| summarize AvgDurationMin = avg(DurationMin), MaxDurationMin = max(DurationMin) by PipelineName
| order by AvgDurationMin desc
```

```kql
// 4. SLA breach detector — pipelines that took longer than a defined SLA threshold (example: 15 min)
let SlaMinutes = 15;
ADFPipelineRun
| where TimeGenerated > ago(7d)
| where Status == "Succeeded"
| extend DurationMin = datetime_diff('second', End, Start) / 60.0
| where DurationMin > SlaMinutes
| project TimeGenerated, PipelineName, RunId, DurationMin
| order by DurationMin desc
```

```kql
// 5. Activity-level drill-down for a specific failed pipeline run (join runId from query #1)
ADFActivityRun
| where PipelineRunId == "<paste-a-RunId-from-query-1-here>"
| project TimeGenerated, ActivityName, ActivityType, Status, Error, Input, Output
| order by TimeGenerated asc
```

```kql
// 6. Trigger reliability — failed trigger fires per trigger, last 7 days
ADFTriggerRun
| where TimeGenerated > ago(7d)
| where Status == "Failed"
| summarize FailedFires = count() by TriggerName, TriggerType
| order by FailedFires desc
```

```kql
// 7. Filter by annotation (from Part 1, subtopic 2) — only Tier-1 SLA pipelines
ADFPipelineRun
| where TimeGenerated > ago(7d)
| where Annotations has "sla:tier1"
| summarize Runs = count(), Failures = countif(Status == "Failed") by PipelineName
| extend FailureRatePct = round(100.0 * Failures / Runs, 1)
```

```kql
// 8. Hourly trend of failures for a simple time-series chart (render as a line chart)
ADFPipelineRun
| where TimeGenerated > ago(7d)
| summarize Failures = countif(Status == "Failed"), Total = count() by bin(TimeGenerated, 1h)
| render timechart
```

### 5. EDGE CASES & gotchas
- **`TimeGenerated` vs `Start`/`End`** — `TimeGenerated` is when the *log record* was ingested into Log Analytics (subject to the ~15 min lag from Part 1), not necessarily the pipeline's actual start time. For accurate duration math, always use the log's own `Start`/`End` fields (as in query #3/#4), not `TimeGenerated` arithmetic.
- **Schema drift between Azure Diagnostics mode and Resource-Specific mode** — if you'd picked the wrong mode in subtopic 3, none of the table names above (`ADFPipelineRun`, etc.) would exist; you'd instead be querying the generic `AzureDiagnostics` table with a completely different, messier column schema (`Category`, `OperationName`, `properties_*` dynamic columns). This is a very common "why doesn't my query work" support-forum issue in the real world (you saw this exact confusion in the search results while I verified this module).
- **`has` vs `contains` performance** — `has` does whole-term matching and is indexed/fast; `contains` does substring matching and is slower at scale. Prefer `has` when matching whole words/tags (like annotations), reserve `contains` for genuine substring search.
- **Dynamic/JSON columns** — `Input`/`Output`/`Error` in `ADFActivityRun` are often stored as `dynamic` (JSON) type; to pull a specific nested field you need `parse_json()` and dot/bracket notation, e.g. `todynamic(Error).message` — a frequent stumbling block for SQL-background engineers new to KQL.
- **Query cost is based on data scanned, not returned** — a broad `ago(90d)` scan across a huge workspace costs more (in query compute/latency, and indirectly cost if using commitment tiers) than a narrow, well-filtered time range; always filter time range first (KQL is optimized when time-filters appear early in the pipe chain).
- **Interviewer angle:** "Write a KQL query to find the top 5 most frequently failing pipelines in the last week and their most common error message" — practice composing `summarize ... by PipelineName, Error | top 5 by FailureCount` style queries; this exact shape shows up in interviews for any Azure monitoring/DE role.

---

## Subtopic 6 — Alerts & Action Groups

### 1. WHAT
An **Alert Rule** in Azure Monitor watches either a **metric** (subtopic 4, "Metric alert") or the **result of a scheduled KQL query** (subtopic 5, "Log alert" / "Log search alert") and fires when a condition is met (e.g., "Failed pipeline runs > 0 in the last 5 minutes"). An **Action Group** is the reusable, decoupled notification target the alert rule points to — email, SMS, webhook, Logic App, Azure Function, ITSM connector, etc. — decoupled so multiple alert rules can share one action group.

### 2. WHY
This exists so monitoring is **push-based, not pull-based** — nobody should have to keep the Monitor tab or a KQL query open all day watching for failures; the platform should notify the responsible human/system the moment a defined bad condition occurs. Separating "alert rule" (the *condition*) from "action group" (the *who/how to notify*) follows the same reusability principle as separating a Linked Service from a Dataset in ADF — define the notification target once, reuse it across many rules.

### 3. WHERE ELSE
- This exact Alert Rule + Action Group pattern is used identically for **every** Azure resource (VM CPU alerts, SQL DTU alerts, App Service downtime alerts) — same UI, same concepts, just different metric/query source.
- Conceptually identical to PagerDuty/Opsgenie's "alert policy + escalation policy" split, or Kubernetes' "PrometheusRule + Alertmanager receiver" split — decoupling detection from notification routing is a universal SRE pattern.

### 4. HOW — exact steps

**Step A — Create the Action Group first (so it's ready to attach):**
1. Azure Portal → search **"Action groups"** → **+ Create**.
2. **Subscription:** yours. **Resource group:** `rg-adf-learning`. **Region:** Global.
3. **Action group name:** `ag-adf-learning-alerts`. **Display name:** `adf-alerts` (max 12 chars).
4. **Notifications** tab → **Add notification** → Notification type: **Email/SMS message/Push/Voice** → check **Email** only → enter your email → Name it `email-me`.
5. Skip the **Actions** tab (webhooks/Functions/Logic Apps — not needed for this exercise).
6. **Review + create** → **Create**.

**Step B — Metric Alert (simple threshold, e.g., any pipeline failure):**
1. Data Factory resource `adf-learning-dev` → **Monitoring** → **Alerts** → **+ Create** → **Alert rule**.
2. **Scope:** already pre-filled as `adf-learning-dev`.
3. **Condition** → **+ Add condition** → **Signal name:** search for **Failed pipeline runs metrics** → select it.
4. **Chart period:** e.g., Over the last 15 minutes. **Threshold:** Static → **Operator:** Greater than → **Aggregation type:** Total → **Threshold value:** `0`. **Frequency of evaluation:** every 5 minutes.
5. **Actions** tab → **Select action group** → choose `ag-adf-learning-alerts`.
6. **Details** tab → **Alert rule name:** `alert-adf-pipeline-failure`. **Severity:** Sev 2 – Warning (or Sev 1 if this is a Tier-1 SLA pipeline).
7. **Review + create** → **Create**.

**Step C — Log Alert (KQL-based, more flexible, e.g., SLA breach from query #4 in subtopic 5):**
1. From the **Logs** query editor (subtopic 5), after running your SLA-breach query, click **+ New alert rule** (top toolbar of the query results pane).
2. This pre-fills a **Condition** based on "Number of results" of your saved query. Set: **Measure:** Table rows. **Aggregation granularity:** e.g. 1 hour. **Threshold value:** Greater than `0`.
3. **Evaluation frequency:** e.g., every 1 hour (log alerts are typically less frequent than metric alerts due to query cost/latency).
4. **Actions** → attach the same `ag-adf-learning-alerts` action group.
5. **Details** → name it `alert-adf-sla-breach`, Severity Sev 2.
6. **Create**.

### 5. EDGE CASES & gotchas
- **Metric alerts vs Log alerts have different latency characteristics.** Metric alerts evaluate on a near-real-time platform pipeline (can fire within minutes); log alerts depend on data first landing in Log Analytics (the ~15 min ingestion lag from subtopic 3) *plus* your chosen evaluation frequency — so a log alert set to evaluate hourly could have up to ~75 minutes of total detection lag in the worst case. Choose metric alerts for anything genuinely time-critical (immediate failure notification); reserve log/KQL alerts for conditions that need the richer query logic (SLA breach math, annotation filtering, cross-table joins) that metrics can't express.
- **Alert fatigue is a real production failure mode** — setting `threshold > 0` on every possible signal for every pipeline creates so much noise that engineers start ignoring alerts entirely (the classic "boy who cried wolf" SRE anti-pattern). Production teams alert only on **Tier-1/SLA-critical** pipelines aggressively, and use dashboards (not alerts) for lower-priority monitoring — tie this back to your annotation strategy from subtopic 2 (`sla:tier1` pipelines get alerts; others don't).
- **Cost**: each metric alert rule costs a small fixed monthly amount (varies by rule type/frequency — check current pricing on the Azure pricing page since this changes periodically); log alert rules also have a small cost plus the underlying query execution cost. For this learning exercise the total will be well under a dollar, but **delete both alert rules after the exercise** if you want strictly zero ongoing spend (Portal → Alerts → select rule → Delete).
- **Action group email delivery isn't instant** and can occasionally land in spam on first send — always test with **Alerts → your rule → ... → "Test action group"** (or just trigger the condition for real) before trusting it in an on-call rotation.
- **Interviewer angle:** "How would you avoid alert fatigue while still catching every SLA breach on your critical pipelines?" → tiered alerting via annotations/severity + dashboards for non-critical + escalation policies in the action group is the expected depth of answer.

---

## Subtopic 7 — Azure Data Factory Analytics Power BI Template Awareness

### 1. WHAT
Microsoft publishes an official **"Azure Data Factory Analytics" Power BI template app** (available from the Power BI AppSource / template gallery) that connects directly to your Log Analytics workspace (the one you built in subtopic 3) and auto-generates a pre-built set of report pages: pipeline/activity/trigger run summaries, failure trends, duration distributions, and IR utilization — without you hand-building every KQL query and chart yourself.

### 2. WHY
This exists so that **non-KQL-fluent stakeholders** (managers, ops leads) get a polished, shareable, scheduled-refresh reporting layer on top of the same raw data you're querying by hand in subtopic 5 — Power BI is the standard "last mile" reporting tool across Azure data services precisely so that engineering-facing raw telemetry (Log Analytics/KQL) and business-facing reporting (Power BI dashboards, scheduled email subscriptions) are served by the *same underlying data*, avoiding duplicate pipelines just for reporting.

### 3. WHERE ELSE
- The same "connect Power BI directly to Log Analytics" pattern is used for Application Insights dashboards, Sentinel security reporting, and general IT-ops reporting — it's a generic Log-Analytics-to-PowerBI integration, not something unique to ADF's template.
- This is conceptually the same "operational data → BI layer" handoff you already know from the data-engineering side (raw/bronze → curated/gold → BI semantic model), just applied to *metadata about your pipelines* instead of business data.

### 4. HOW — awareness-level steps (no cost, optional to actually build for this module since it needs a Power BI Pro/free workspace, which is outside this roadmap's Azure resource scope)
1. In Power BI Service (`https://app.powerbi.com`) → **Apps** → **Get apps** → search **"Azure Data Factory Analytics"** → **Get it now**.
2. During setup, the app prompts for your **Log Analytics Workspace ID and Workspace Key/connection details** — found in your `log-adf-learning-dev` workspace → **Agents management** or **API access** blade (exact naming may vary slightly by portal version) → copy the Workspace ID.
3. The app auto-populates report pages once connected and does an initial data refresh.
4. You can alternatively connect Power BI Desktop directly to Log Analytics via **Get Data → Azure → Azure Monitor Logs**, paste a KQL query (any of the ones from subtopic 5) directly as the data source, and build fully custom reports/dashboards instead of using the pre-built template — this is the more common real-world approach once teams outgrow the generic template.

### 5. EDGE CASES & gotchas
- **This subtopic is "awareness," not hands-on build** for your roadmap — you are not required to provision a Power BI workspace for this module; know that the template *exists*, what data it's built on (your Log Analytics workspace from subtopic 3), and why teams use it, since interviewers frequently ask "how do you report ADF health to non-technical stakeholders?" and "Log Analytics → Power BI template/custom report" is the expected answer chain.
- **The template is a starting point, not a final product** — most real teams fork/customize it quickly because the generic pipeline names/domains in a shared enterprise workspace need the annotation-based filtering (subtopic 2) baked into the Power BI report filters to be useful per-team.
- **Refresh frequency matters** — Power BI Service scheduled refresh against Log Analytics has its own limits/cadence (commonly refreshed a handful of times a day on non-Premium capacity) — it is a **reporting/trend** tool, not a real-time incident-response tool; that job stays with Alerts (subtopic 6) and live KQL queries (subtopic 5).
- **Interviewer angle:** knowing this template exists (by name) and correctly placing it in the "reporting/trend, not alerting" bucket of the observability stack is the level of depth expected — you won't be asked to build one from scratch in most DE interviews.

---

## Subtopic 8 — SLA Tracking & Pipeline Duration Analysis

### 1. WHAT
This is the practice of formally defining a **Service Level Agreement/Objective** for a pipeline (e.g., "PL_Ingest_Sales must complete within 15 minutes of its 2 AM trigger, 99% of the time") and then continuously measuring actual performance against that target using the tools from subtopics 1–6 combined: Monitor tab for quick spot-checks, Log Analytics + KQL for historical trend and breach detection (query #4 from subtopic 5), metrics/alerts for real-time breach notification (subtopic 4/6), and optionally Power BI (subtopic 7) for stakeholder-facing SLA compliance reporting.

### 2. WHY
- Pipelines feed downstream business processes (a morning sales dashboard, a nightly financial close, a data science feature refresh) that have their **own** deadlines — an ADF pipeline that "succeeds" but finishes 3 hours later than expected can be just as damaging as an outright failure if it misses a stakeholder's deadline. SLA tracking exists to make "on-time" a *measured, alertable* dimension, not just "did it eventually finish."
- It forces engineers to think about **duration trends over time**, not just pass/fail — a pipeline that's been silently getting 2% slower every week for 6 months will eventually breach SLA, and only historical duration-trend analysis (which requires the Log Analytics retention from subtopic 3, since the 45-day Monitor tab isn't long enough to see slow multi-month drift) catches this before it becomes an incident.

### 3. WHERE ELSE
- Every SRE discipline formalizes this as **SLI (Service Level Indicator, e.g., pipeline duration) → SLO (Service Level Objective, e.g., 99% under 15 min) → SLA (the business/contractual commitment built on the SLO)** — this vocabulary (SLI/SLO/SLA) is used identically for web service latency, API uptime, and batch/pipeline duration; a data engineer who can speak this language fluently reads as SRE-literate in interviews.
- Databricks Workflows has "Job duration" alerting for the identical concept; Airflow has SLA-miss callbacks (`sla=timedelta(...)` on a task) doing the exact same thing natively in DAG code.

### 4. HOW — building an SLA tracking practice, step by step
1. **Define the SLA per pipeline** — for each Tier-1 (`sla:tier1` annotated, from subtopic 2) pipeline, document: expected trigger time, max acceptable duration, and acceptable failure rate (e.g., 99% success over trailing 30 days) — store this in your `/modules/I7-monitoring-logging-diagnostics/README.md` or a `sla-definitions.md` file in the repo, not just in someone's head.
2. **Build the KQL baseline** — run query #3 (avg/max duration by pipeline) over a wide window (30 days once you have that much history) to establish what "normal" duration actually looks like before picking an arbitrary SLA number.
3. **Build the breach-detection query** — query #4 from subtopic 5, parameterized per pipeline's actual SLA minutes.
4. **Wire it to a Log Alert** — subtopic 6, Step C, so an SLA breach pages/emails immediately rather than being discovered only when you happen to look at a dashboard.
5. **Build a trend chart** — in Log Analytics, a variant of query #3 rendered as a time chart to visualize duration drift over weeks:
```kql
ADFPipelineRun
| where TimeGenerated > ago(30d)
| where PipelineName == "PL_Ingest_Sales" and Status == "Succeeded"
| extend DurationMin = datetime_diff('second', End, Start) / 60.0
| summarize AvgDurationMin = avg(DurationMin) by bin(TimeGenerated, 1d)
| render timechart
```
6. **Report compliance %** — compute rolling SLA compliance as a single number for stakeholder reporting:
```kql
let SlaMinutes = 15;
ADFPipelineRun
| where TimeGenerated > ago(30d)
| where PipelineName == "PL_Ingest_Sales" and Status == "Succeeded"
| extend DurationMin = datetime_diff('second', End, Start) / 60.0
| summarize Total = count(), WithinSla = countif(DurationMin <= SlaMinutes)
| extend SlaCompliancePct = round(100.0 * WithinSla / Total, 2)
```
7. Pin both charts to an Azure Dashboard (or feed into the Power BI template) as your durable "pipeline health" view — this is your Practice Target dashboard deliverable.

### 5. EDGE CASES & gotchas
- **SLA should be measured on wall-clock completion time relative to trigger/expected-availability time, not just raw pipeline duration**, when the true business requirement is "data must be ready by 6 AM" — a pipeline that's always 12 minutes long but sometimes *starts late* due to upstream trigger/dependency delays can still miss the real business SLA even though its own "duration" metric looks perfectly healthy. Always clarify whether the SLA is on **duration** or on **completion deadline** — they require different KQL (duration math vs. comparing `End` against a fixed clock time).
- **Outliers vs. real drift** — a single 3x-duration run (e.g., because of an unrelated Azure platform blip or unusually large data volume that day) is not the same signal as a steady week-over-week increase; use `percentile()` (e.g., P95 duration) in addition to `avg`/`max` to avoid one outlier skewing your SLA compliance number, and always eyeball the trend chart before alerting on a single bad run.
- **Self-hosted IR / on-prem dependency** — if any activity depends on a Self-Hosted Integration Runtime with limited CPU/memory (subtopic 4's `IntegrationRuntimeCpuUtilization`/`QueueLength` metrics), duration SLA breaches are often actually an **infrastructure capacity** problem, not a pipeline design problem — correlate duration trend with IR metrics before assuming the fix is "optimize the pipeline."
- **Retention interacts with SLA trend analysis directly** — you cannot compute a meaningful 90-day drift trend if your Log Analytics workspace retention (subtopic 3) is set below 90 days; check/set workspace retention (**Log Analytics workspace → Usage and estimated costs → Data Retention**, default is often 30 days, adjustable) to match how far back your SLA trending needs to look.
- **Interviewer angle:** "A pipeline has been 'succeeding' every night but the business says reports are late — how do you investigate?" → exactly the wall-clock-vs-duration distinction above; strong candidates immediately ask "late relative to what — its own historical duration, or a fixed clock deadline?"

---

## Module I7 — Progress Tracker (final)

| # | Subtopic | Status |
|---|---|---|
| 1 | ADF Monitor tab (pipeline/activity/trigger runs) | ✅ Done (Part 1) |
| 2 | Filtering & annotations for monitoring | ✅ Done (Part 1) |
| 3 | Diagnostic settings → Log Analytics workspace | ✅ Done (Part 1) |
| 4 | Azure Monitor metrics for Data Factory | ✅ Done (Part 2) |
| 5 | KQL queries against ADF diagnostic logs | ✅ Done (Part 2) |
| 6 | Alerts & action groups | ✅ Done (Part 2) |
| 7 | ADF Analytics Power BI template awareness | ✅ Done (Part 2) |
| 8 | SLA tracking & pipeline duration analysis | ✅ Done (Part 2) |

**All 8 subtopics complete.**

---

## Cleanup / Pause Steps (Section 5 — cost control)

Run these once you're done practicing this module, to avoid any ongoing spend:

1. **Delete alert rules** (if you created them in subtopic 6): Portal → `adf-learning-dev` → Monitoring → Alerts → select `alert-adf-pipeline-failure` and `alert-adf-sla-breach` → **Delete**.
2. **Action group** (`ag-adf-learning-alerts`) — safe to leave; it costs nothing standing alone (only usage-based, and you'll likely reuse it in later modules). Delete only if you want a fully clean slate: Portal → Action groups → select → Delete.
3. **Diagnostic setting** — you likely want to **keep this running** for future modules (I8–I10, Capstone) since ongoing monitoring is cumulative value, and cost is negligible at this scale. If you truly want zero ingestion going forward: `adf-learning-dev` → Diagnostic settings → select `diag-adf-to-loganalytics` → **Delete**.
4. **Log Analytics workspace** (`log-adf-learning-dev`) — **keep it**; deleting it destroys all your KQL query history/data and you'll need it again in later modules for continued monitoring practice and the Capstone. There is no meaningful cost to leaving an under-5GB workspace running.
5. **No compute resources were created this module** (no VM/SQL DB/Databricks cluster), so there is nothing else to pause/stop/deallocate.
6. Double check via **Cost Management + Billing → Cost analysis**, filter to `rg-adf-learning`, confirm spend is $0.00–$0.05 range for this module's activity.

---

## Git Workflow — End of Module

**Export/save these artifacts before committing:**
- Pipeline JSON (if you modified any pipeline, e.g., added annotations) via ADF Studio → **Manage** → **ARM Template** → **Export ARM Template** (or, if your ADF is Git-mode connected, a simple **Publish**/commit already captures this).
- A `README.md` for the module summarizing what was built.
- Screenshots (optional but recommended): Monitor tab pipeline runs grid, a KQL query result, an alert rule configuration screen, the duration trend chart.
- The two files from this teaching session: `I7_Monitoring_Logging_Diagnostics_Part1.md` and `I7_Monitoring_Logging_Diagnostics_Part2.md`, plus a `sla-definitions.md` you create per Subtopic 8 Step 1.

**Folder structure:**
```
/modules/I7-monitoring-logging-diagnostics/
  ├── README.md
  ├── arm/
  │   └── adf-learning-dev-arm-template.json
  ├── kql/
  │   ├── 01_failed_runs_last24h.kql
  │   ├── 02_failure_count_by_pipeline.kql
  │   ├── 03_avg_max_duration_by_pipeline.kql
  │   ├── 04_sla_breach_detector.kql
  │   ├── 05_activity_drilldown.kql
  │   ├── 06_trigger_reliability.kql
  │   ├── 07_filter_by_annotation.kql
  │   └── 08_hourly_failure_trend.kql
  ├── sla-definitions.md
  ├── screenshots/
  ├── I7_Monitoring_Logging_Diagnostics_Part1.md
  └── I7_Monitoring_Logging_Diagnostics_Part2.md
```

**Git commands:**
```bash
mkdir -p modules/I7-monitoring-logging-diagnostics/kql
mkdir -p modules/I7-monitoring-logging-diagnostics/arm
mkdir -p modules/I7-monitoring-logging-diagnostics/screenshots

# copy in your exported ARM template, KQL files, README, screenshots, and these two md files

git add modules/I7-monitoring-logging-diagnostics/
git commit -m "I7: monitoring, logging & diagnostics - diagnostic settings, KQL queries, alerts, SLA tracking"
git push origin feature/I7-monitoring-logging-diagnostics
```

**PR / merge:**
```bash
# Open a PR from feature/I7-monitoring-logging-diagnostics into main (via GitHub UI or gh cli):
gh pr create --base main --head feature/I7-monitoring-logging-diagnostics \
  --title "I7: Monitoring, Logging & Diagnostics" \
  --body "Adds Log Analytics diagnostic routing, KQL query library, alert rules, and SLA tracking artifacts for Module I7."

# After review/approval:
gh pr merge --squash

git checkout main
git pull origin main
```

---

## MASTERY CHECK

### Recap — all subtopics covered
1. ADF Monitor tab — pipeline runs, activity runs (with Input/Output/Details drill-down), trigger runs, 45-day retention limit.
2. Filtering & annotations — design-time pipeline/trigger annotations, Monitor-tab filter bar, AND-only filter limitation.
3. Diagnostic settings → Log Analytics — Resource-Specific vs Azure Diagnostics mode, log categories, 15-min ingestion lag, RBAC.
4. Azure Monitor metrics — PipelineSucceededRuns/FailedRuns, Metrics blade charting, dimension splitting, 93-day metric retention, metrics-vs-logs tradeoff.
5. KQL queries — `ADFPipelineRun`/`ADFActivityRun`/`ADFTriggerRun` tables, 8 practice query patterns, `TimeGenerated` vs `Start`/`End`, dynamic/JSON column parsing.
6. Alerts & action groups — metric alerts vs log alerts, action group setup, alert fatigue, severity tiers, detection-latency tradeoffs.
7. Power BI ADF Analytics template — awareness of the app, Log-Analytics-to-PowerBI connection pattern, reporting vs alerting distinction.
8. SLA tracking & duration analysis — SLI/SLO/SLA vocabulary, duration-vs-completion-deadline distinction, drift detection via trend charts, P95 vs avg.

### 15–20 unseen scenario-based practice questions (no answers given — self-test, then ask me to grade you)
1. A pipeline ran successfully at 3:00 AM but a stakeholder says the morning report was 2 hours late. Where do you start investigating, and why?
2. You need to know why a specific pipeline failed 52 days ago. What's the only place this data could still exist, and why can't the Monitor tab help?
3. Explain the difference between `ADFPipelineRun.TimeGenerated` and `ADFPipelineRun.Start`, and which one you'd use to compute a pipeline's actual duration.
4. Your Log Analytics workspace is receiving ADF logs into a wide, generic `AzureDiagnostics` table instead of `ADFPipelineRun`. What configuration mistake caused this, and how do you fix it going forward?
5. Write (on paper/in your head) the KQL shape needed to find the single slowest pipeline run in the last 30 days, including its exact duration.
6. Why would you choose a metric alert over a log alert for "notify me the instant any Tier-1 pipeline fails"?
7. Your team is getting 40 Slack alerts a day and has started ignoring all of them. Diagnose the root cause and propose a fix using concepts from this module.
8. A pipeline has annotation `domain:finance` but you don't see it when filtering Monitor by that annotation on runs from last week. Why?
9. What's the maximum useful lookback period for spotting a "pipeline getting 2% slower every week" trend using only the ADF Monitor tab, and why?
10. Explain why Resource-Specific diagnostic log mode is preferred over Azure Diagnostics mode at enterprise scale, referencing a specific hard limit.
11. Write the KQL to compute a 30-day rolling SLA compliance percentage for one named pipeline against a 20-minute SLA.
12. A ForEach activity containing 100 iterations fails on iteration 73. What happens if you click "Rerun" on the pipeline, and why does this matter for idempotency design?
13. Name three ADF metrics you'd put on a single "IR health" dashboard tile and explain what saturation problem each one detects.
14. Your manager wants a shareable, scheduled report of weekly pipeline SLA compliance for non-technical stakeholders. What's the recommended tool chain end-to-end, starting from ADF?
15. Explain the RBAC distinction between who can *create* a diagnostic setting and who can *query* the resulting Log Analytics data, and why this split exists in real organizations.
16. A trigger shows "Failed" in Trigger Runs, but the pipeline it was supposed to start never appears in Pipeline Runs at all. What's the most likely cause?
17. Design (in words) an SLA definition for a pipeline where the true business requirement is "sales data available in the warehouse by 7:00 AM," distinguishing this from a naive "pipeline duration < 20 minutes" SLA.
18. Why is `percentile(DurationMin, 95)` often a better SLA metric than `avg(DurationMin)`?
19. What's the practical difference in latency you should expect between a metric alert and a KQL-based log alert, and when does that difference actually matter operationally?
20. You're asked in an interview: "How do you monitor 300 ADF pipelines without checking each one manually?" Give a complete answer using at least 5 concepts from this module.

### Practice Target artifact to build
Build and commit:
- **15–20 working KQL queries** (the 8 provided above plus 7–12 of your own variations answering the practice questions above using real syntax against your actual workspace data).
- **1 Log Analytics / Azure Dashboard** titled "ADF Pipeline Health" containing at minimum: (a) a failed-vs-succeeded runs time chart (metric-based, subtopic 4), (b) a KQL-based failure-count-by-pipeline tile, (c) a KQL-based average-duration-by-pipeline tile, (d) a KQL-based SLA compliance % tile (subtopic 8).

### "You are ready for the next module if..." checklist
- [ ] You can explain, without looking it up, why the 45-day Monitor tab retention limit forces the Log Analytics architecture.
- [ ] You have a working diagnostic setting in Resource-Specific mode and can name the three core tables it creates.
- [ ] You can write a `summarize ... by` KQL query from scratch to answer a new "how many X failed grouped by Y" question.
- [ ] You understand the difference between a metric alert and a log alert well enough to choose correctly for a new scenario.
- [ ] You can explain SLA vs raw duration to a non-technical stakeholder in one sentence.
- [ ] Your `/modules/I7-monitoring-logging-diagnostics/` folder is pushed to `main` with README, KQL files, and dashboard evidence (screenshot or export).

If all boxes are checked, tell me and we'll move to the next module on your roadmap (**I8**).
