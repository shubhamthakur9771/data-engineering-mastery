# Module I7 — Monitoring, Logging & Diagnostics (Part 1 of 2)

> **Purpose:** Know what happened, when, and why — before a stakeholder asks you first.

---

## 0. Module Setup

### 0.1 New Azure resources needed for this module

| Resource | Needed at | Tier to use | Cost note |
|---|---|---|---|
| **Log Analytics Workspace** (`log-adf-learning-dev`) | Start of I7 (subtopic 3 onward) | Pay-as-you-go pricing tier, but stay under **5 GB/month free data ingestion** (permanent free allowance on every workspace, not just trial) | Free as long as you stay under 5 GB/month ingested + query is always free. ADF diagnostic volume from a learning environment is a few MB/month — you will not hit this. |
| **Action Group** (`ag-adf-learning-alerts`) | Subtopic 6 (Alerts) | N/A (no SKU — pricing is per-notification) | First 1,000 email notifications/month are free. SMS/voice cost money — **use email only**. |
| **Metric Alert Rule(s)** on `adf-learning-dev` | Subtopic 6 | N/A | ~$0.10/month per metric alert rule evaluated at standard frequency — trivially small, but I will tell you exactly when it's billing so you can delete it right after the exercise if you want zero spend. |

You do **not** need SQL DB, Databricks, or any new compute for this module — I7 is entirely about *observing* the pipelines you already built in earlier modules (A-series, I1–I6). If you deleted those pipelines after a previous module's cleanup step, you only need at least **one pipeline** (even a trivial "Wait" or "Copy" activity) still deployed in `adf-learning-dev` so it has something to monitor. If you have nothing deployed, tell me and I'll give you a 2-minute throwaway pipeline first.

**Provisioning steps for the Log Analytics Workspace (portal):**

1. Azure Portal → search bar → type **"Log Analytics workspaces"** → **+ Create**.
2. **Subscription:** your learning subscription.
3. **Resource Group:** `rg-adf-learning` (reuse existing — do not create a new RG).
4. **Name:** `log-adf-learning-dev`
5. **Region:** same region as `adf-learning-dev` (matching region avoids cross-region egress and is required for some diagnostic setting scenarios).
6. Click **Review + create** → **Create**.
7. Once deployed, go to the resource → **Usage and estimated costs** (left nav) → confirm **Pricing tier = Pay-as-you-go (Per GB)**. This is correct; the free 5 GB/month allowance applies automatically, there is no separate "free tier" SKU to select.

**CLI equivalent** (if you prefer az cli):
```bash
az monitor log-analytics workspace create \
  --resource-group rg-adf-learning \
  --workspace-name log-adf-learning-dev \
  --location <same-region-as-adf-learning-dev> \
  --sku PerGB2018
```

> 💰 **Cost warning:** Creating the workspace itself is free. Cost only starts accruing based on **data ingested**. Nothing you do in this module will get near the 5 GB free allowance.

---

### 0.2 Git workflow — start of module

```bash
git checkout main
git pull origin main
git checkout -b feature/I7-monitoring-logging-diagnostics
```

If any resources from prior modules (I1–I6) were deleted per their cleanup steps, restore only what you need to have *something* to monitor:
- If you still have the **pipeline JSON** exported under `/modules/I3-incremental-load-cdc/` (or whichever module you last did), you can redeploy it via ADF Studio → **Author** → **... (ellipsis) on Pipelines** → **Import from pipeline template**, or by re-publishing from your Git-connected ADF (Author → Import Resources if ADF is in Git mode).
- If ADF is in **Live mode** (not Git-integrated) and you have an **ARM template export** from a prior module's `/modules/<code>/arm/` folder, redeploy via Portal → Resource Group → **Deploy a custom template** → **Build your own template in the editor** → paste the JSON → Deploy.
- Minimum bar for this module: **one pipeline with at least 2 activities**, run manually at least 3–4 times (some successful, ideally force one failure) so the Monitor tab and Log Analytics have real data to show you.

---

## Subtopic 1 — ADF Monitor Tab (Pipeline Runs, Activity Runs, Trigger Runs)

### 1. WHAT
The **Monitor** tab (left-hand nav icon that looks like a speedometer/gauge, labeled "Monitor") is ADF Studio's built-in, no-setup-required UI for viewing the execution history of everything that has run in your Data Factory: **pipeline runs**, and drilling into each pipeline run's **activity runs**, plus a separate view for **trigger runs** (the scheduling/firing events that kicked off pipelines).

It is three nested levels of granularity:
- **Pipeline runs** — one row per end-to-end execution of a pipeline (e.g., "PL_Ingest_Sales ran at 2:00 AM, took 4m12s, Succeeded").
- **Activity runs** — click into a pipeline run to see every individual activity inside it (Copy, Lookup, ForEach, etc.), each with its own status, duration, and input/output.
- **Trigger runs** — a separate tab showing every time a trigger (schedule, tumbling window, event, or manual) *fired*, independent of whether the pipeline run it caused succeeded.

### 2. WHY
In production, when something breaks at 2 AM, you don't have time to SSH into logs or grep files — ADF's Monitor tab is the **first responder's dashboard**. It exists because:
- Pipelines are often triggered automatically (schedules, events) with no human watching — someone needs a place to retroactively see what happened.
- Debugging requires drilling from "the pipeline failed" down to "which specific activity, on which specific row/file, with what exact error message" — the three-level hierarchy (pipeline → activity → detail) mirrors how root-cause investigation actually happens.
- Non-engineers (a support/ops team, or a manager) need a UI-based way to check status without touching code or logs.

### 3. WHERE ELSE
- Every major orchestration tool has an equivalent: Databricks has **Workflows → Job Runs**, Airflow has the **Grid/Graph view**, AWS Step Functions has the **Execution history** console, SSIS has the **Execution Reports** in SSMS.
- The pattern — "run history → drill into steps → drill into row/record-level detail" — is universal to any orchestration or ETL system, and interviewers expect you to be able to describe this pattern generically, not just as "the ADF Monitor tab."
- Azure Synapse Pipelines (which literally reuses the ADF engine) has an identical Monitor experience.

### 4. HOW — exact steps in ADF Studio
1. Open **ADF Studio** (`https://adf.azure.com`) → select your factory `adf-learning-dev`.
2. Left nav → click the **Monitor** icon (gauge/speedometer symbol, 4th icon down by default).
3. You land on **Pipeline runs** by default. Columns shown: Pipeline name, Run start, Run end, Duration, Triggered by, Status, Annotations, Run ID, Parameters, Error (if failed).
4. Top of the page has a **time range picker** (default: **Last 24 hours**) — click it to widen to Last week/Last 30 days/Custom.
5. Click any **pipeline name link** (blue text) in a row → opens the **Activity runs** view for that specific pipeline run. You now see one row per activity, with the same Status/Duration/Error columns, plus:
   - An **Input** and **Output** icon (looks like `{ }` / arrow) per activity row — click to see the exact JSON payload passed in/out (critical for debugging a Copy activity's exact source query, or a Lookup's returned rows).
   - A **Details** (glasses icon) column — for Copy activities specifically, opens a rich visual summary (data read/written, duration breakdown: queuing time vs transfer time vs sink write time, throughput MB/s, DIUs used, parallel copies).
   - A **Rerun** icon — reruns just that activity (only available for certain activity types) or the whole pipeline from that point.
6. Back at the top, click the **Trigger runs** tab (next to "Pipeline runs" tab at the top of Monitor). This shows every trigger firing event: Trigger name, Trigger type, Trigger time, Status (Succeeded/Failed — a trigger can "fail" if e.g. it couldn't even start the pipeline run due to a concurrency limit), and which pipeline run it caused (clickable link back to Pipeline runs).
7. There is also a **Global parameters** view, **Alerts & metrics** view, and **Integration runtimes** view accessible from tabs along the top of the Monitor page — we cover Alerts in subtopic 6 and metrics in subtopic 4.

### 5. EDGE CASES & gotchas
- **45-day retention hard limit.** ADF's own Monitor UI only stores pipeline/activity/trigger run history for **45 days**, full stop — this is not configurable, not extendable, no premium tier removes it. This is *the single most important fact in this entire module* and is exactly why subtopics 3–5 (Log Analytics + KQL) exist: if you need history beyond 45 days for audit/compliance/SLA trending, the Monitor tab alone cannot do it — you must route to Log Analytics (or Storage/Event Hub).
- **"Succeeded" pipeline ≠ business success.** A pipeline can show green "Succeeded" while writing zero rows or wrong data — Monitor tab only reflects *activity-level* engineering success (did the activity execute without throwing an ADF-level error), not data-quality correctness. Don't conflate the two when reporting status to stakeholders.
- **Rerun semantics differ by activity type.** Rerunning a ForEach or If Condition activity reruns the *entire* container, not just the failed inner iteration — a very common interview gotcha and a real production annoyance (you can't cheaply retry "just the one bad file" inside a ForEach from the UI alone; you need to design idempotent activities or use `isSequential=false` carefully, or filter to the failed item externally).
- **Concurrency and queuing look like failures but aren't.** If a trigger fires while a previous run of the same pipeline is still executing and you haven't set concurrency > 1, the new trigger run can show as "failed" or "skipped" in Trigger runs — trainees often misdiagnose this as a pipeline bug when it's actually a concurrency/scheduling design issue.
- **Filtering by "Annotations" only works if you tagged pipelines/runs with annotations in the first place** — covered next in subtopic 2. If you didn't plan for this from day one, retrofitting search across hundreds of pipelines later is painful.
- **Interviewer angle:** "How would you find out why a pipeline that ran 60 days ago failed?" — correct answer: *you can't from the Monitor tab alone (45-day limit); you'd need it to already be routed to Log Analytics, Storage, or Event Hub* — this is the exact bridge into subtopic 3.

---

## Subtopic 2 — Filtering & Annotations for Monitoring

### 1. WHAT
**Filtering** in the Monitor tab lets you narrow the pipeline/activity/trigger run list by criteria (status, pipeline name, run start window, annotation, etc.) instead of scrolling hundreds of rows. **Annotations** are free-text tags (strings) you attach to a pipeline (at design time) or to individual triggers, so that every run inherits that tag and can later be filtered on it in Monitor.

### 2. WHY
- In a real factory with 50–500+ pipelines, the raw Monitor list is unusable without filtering — you need to answer questions like "show me only failed runs from the Finance domain in the last 6 hours" instantly.
- Annotations exist because pipeline **names** are a poor filtering key at scale (you'd need name prefixes/regex, which ADF's UI filter doesn't do well) — annotations let you tag pipelines by **business domain, team, criticality (P1/P2/P3), SLA tier, or environment**, independent of naming convention, and filter/group on that dimension directly in the UI and in downstream KQL/Log Analytics queries (annotations flow into the diagnostic logs too).
- This is the same reason Kubernetes has "labels," AWS has "tags," and every cloud resource has some key-value tagging system — free-text names don't scale as a query dimension, structured metadata does.

### 3. WHERE ELSE
- Azure Resource **tags** (subscription/resource-group/resource level) are the same concept applied to billing and governance instead of pipeline runs.
- Databricks **job tags** and **cluster tags** serve an identical filtering/cost-attribution purpose.
- Log Analytics/Azure Monitor itself supports **custom dimensions** on any log — annotations are ADF's way of pre-populating one of those dimensions.

### 4. HOW — exact steps
**Adding an annotation to a pipeline (design-time):**
1. ADF Studio → **Author** tab → open the pipeline (e.g., `PL_Ingest_Sales`).
2. Click on empty canvas (not on any activity) to select the **pipeline itself** → right panel shows pipeline-level settings.
3. In the properties panel (right side, may need to click the pipeline properties/gear icon if not already open) → find the **General** tab → **Annotations** field → click **+ New** → type a string, e.g. `domain:sales`, `sla:tier1`, `owner:data-eng` (you can add multiple annotations to one pipeline).
4. Click **Publish** (or commit + PR if in Git mode) to save.

**Adding an annotation to a trigger:**
1. **Manage** tab (toolbox icon) → **Triggers** → open an existing trigger or create new.
2. In the trigger's edit panel → **Annotations** field (same pattern as pipelines) → **+ New** → add tag.
3. Save/Publish.

**Filtering in Monitor using annotations:**
1. **Monitor** tab → **Pipeline runs** view.
2. Click **Add filter** (funnel icon, top of the grid) → in the dropdown choose **Annotations** as the filter field.
3. Choose operator (**Equals** / **Contains** / etc.) and type/select the annotation value (e.g., `sla:tier1`).
4. Combine with other filters (Status = Failed, Run start = Last 7 days) using **+ Add filter** repeatedly — filters AND together.
5. You can also filter by **Pipeline name**, **Status**, **Run Start/End** time range, and **Triggered By** type in the same filter bar without annotations.

### 5. EDGE CASES & gotchas
- **Annotations require re-publishing** — adding an annotation to a pipeline that already has historical runs does **not** retroactively tag old runs; only runs that execute *after* publish carry the new annotation. Trainees often add an annotation, immediately filter, and get confused why old runs don't show up.
- **Annotations are just strings — no schema enforcement.** ADF does not validate `domain:sales` as a "key:value pair" — it's an unstructured string. Typos (`doamin:sales`) silently create a new, unfilterable bucket. Production teams enforce a naming convention via code review / a lint step in CI, not via ADF itself.
- **Filter combinations are AND, not OR**, in the Monitor UI filter bar — if you need OR logic (e.g., "domain:sales OR domain:finance"), you either run two separate filtered views, or push data to Log Analytics and use KQL's `in` operator, which is far more powerful (another reason subtopic 3+ exists).
- **Annotations propagate into diagnostic logs** as a field, so once you route to Log Analytics (subtopic 3), your KQL queries can `where Annotations has "sla:tier1"` — meaning the tagging discipline you set up *here*, at design time, is what makes your KQL queries and dashboards possible later. Skipping annotations now creates painful untaggable data downstream — a classic "shift-left" data governance lesson interviewers love to probe.
- **Interviewer angle:** "How do you organize monitoring for 300 pipelines across 5 business domains without renaming everything?" → Annotations + filtering + (later) KQL grouping by annotation is the expected answer.

---

## Subtopic 3 — Diagnostic Settings → Log Analytics Workspace

### 1. WHAT
**Diagnostic settings** is the Azure-wide mechanism (not ADF-specific) for streaming a resource's logs and metrics to one or more destinations — most commonly a **Log Analytics workspace**, but also Storage Account (for cheap long-term archive) or Event Hub (for real-time streaming to external systems). For ADF specifically, enabling this routes **Pipeline runs, Activity runs, Trigger runs, SSIS logs (if used), and Sandbox/Data flow debug logs** into queryable tables inside your Log Analytics workspace, permanently (or until you set a retention/deletion policy), bypassing the 45-day Monitor-tab limit entirely.

### 2. WHY
This is the single most important subtopic in the module because it is the **prerequisite for everything else** (KQL querying, custom alerting beyond simple metric thresholds, the Power BI template, and long-term SLA trend analysis). It exists because:
- Azure's design philosophy is "every service emits logs the same way (diagnostic settings), and you choose one central place (Log Analytics) to correlate logs across *all* services" — so you can, in one KQL query, join ADF pipeline failures with, say, correlated Azure SQL DTU spikes or Storage account throttling events, because they all land in the same workspace.
- 45 days of retention is not enough for **compliance/audit** (many industries require 1–7 years), for **month-over-month SLA trend reporting** ("are our pipelines getting slower over the quarter?"), or for **root-causing an incident that's reported late** ("this report was wrong 2 months ago, what happened?").

### 3. WHERE ELSE
- Literally every Azure PaaS resource (App Service, SQL DB, Key Vault, Storage, AKS, Function Apps) uses the exact same "Diagnostic settings" blade and Log Analytics destination pattern — learning this once in ADF transfers directly to monitoring any other Azure service.
- This is Azure's equivalent of AWS **CloudWatch Logs** + **CloudTrail** routing, or GCP's **Cloud Logging** sinks.

### 4. HOW — exact steps (verified current as of this module's teaching date; Azure has two log modes — **Resource-Specific** and **Azure Diagnostics** — always choose Resource-Specific, explained below)
1. Azure Portal → open your Data Factory resource `adf-learning-dev`.
2. Left nav, under **Monitoring** section → click **Diagnostic settings**.
3. Click **+ Add diagnostic setting**.
4. **Diagnostic setting name:** `diag-adf-to-loganalytics`.
5. Under **Logs**, you'll see categories including (exact names may show as a checklist grouped by category):
   - **PipelineRuns**
   - **TriggerRuns**
   - **ActivityRuns**
   - **SandboxPipelineRuns** / **SandboxActivityRuns** (data flow debug)
   - **SSISPackageEventMessages**, **SSISPackageExecutableStatistics**, **SSISPackageEventMessageContext**, **SSISPackageExecutionComponentPhases**, **SSISPackageExecutionDataStatistics**, **SSISIntegrationRuntimeLogs** (skip all of these — you aren't using SSIS in this roadmap)
   - **AllMetrics** (toggle this on too — this pulls in Azure Monitor platform metrics, covered in subtopic 4, into the same workspace)
   - For this exercise: check **PipelineRuns**, **ActivityRuns**, **TriggerRuns**, and **AllMetrics**. Leave SSIS ones unchecked.
6. Critically: there is a **Destination table** toggle — choose **Resource specific**, NOT "Azure diagnostics." (Reason explained in Edge Cases below — Azure diagnostics mode dumps everything into one wide `AzureDiagnostics` table capped at 500 columns shared across *all* resource types sending to that workspace, which breaks at scale and is the legacy/deprecated pattern.)
7. Under **Destination details**, check **Send to Log Analytics workspace**, choose your **Subscription** and **Log Analytics workspace = log-adf-learning-dev**.
8. Click **Save**.
9. Wait — **diagnostic data can take up to 15 minutes** to start appearing in the workspace after the setting is saved and after new pipeline runs occur. This is a hard platform SLA, not a bug.
10. To generate test data: go back to ADF Studio → **Author** → trigger your pipeline manually 3–4 times (**Add trigger → Trigger now**), including forcing at least one failure (e.g., temporarily point a source dataset to a non-existent file, run it, then fix it back) so you have both success and failure rows to query in subtopic 5.

### 5. EDGE CASES & gotchas
- **Resource-Specific vs Azure Diagnostics mode is a real production decision, not cosmetic.** Azure Diagnostics mode routes everything into a single `AzureDiagnostics` table shared by every resource type in the workspace, and that table has a **hard 500-column limit** — at scale, with many services logging into one workspace, you can silently lose columns/data. Resource-Specific mode creates dedicated, well-typed tables (`ADFPipelineRun`, `ADFActivityRun`, `ADFTriggerRun`, etc.) per resource type — Microsoft explicitly recommends Resource-Specific mode for exactly this reason, and it's what you should always pick and what you should say in an interview.
- **You cannot change mode after the fact for the same setting cleanly** — if you picked Azure Diagnostics mode by mistake, you generally delete the diagnostic setting and recreate it in Resource-Specific mode; old data stays in the old table shape.
- **This is billable based on ingested GB, not a flat fee.** For a learning-scale environment (a handful of pipelines, tens of runs) you will use a few **KB to low MB per month** — nowhere close to the 5 GB free monthly allowance. In a real enterprise environment with thousands of pipeline runs/day, this becomes a real, monitored cost line, and engineers control it by being selective about which log categories they enable (e.g., not everyone enables Sandbox/debug logs in production, since those are noisy and mainly useful during dev).
- **15-minute lag is the standard gotcha in incident response** — if an on-call engineer is watching Log Analytics live during an active incident, they need to know logs are not real-time; there's a lag, and Event Hub streaming (not covered as a destination in your roadmap but worth knowing exists) is the option when true near-real-time is required.
- **RBAC**: to even create a diagnostic setting, and to later read data with the KQL query interface, you (or whoever configures it) need `Microsoft.Insights/diagnosticSettings/write` and appropriate Log Analytics **Reader** (or higher) role — in a real org this is often a separate platform/security team's responsibility, and data engineers frequently only have read access to an already-provisioned workspace, not permission to create the diagnostic setting itself. Know this distinction for interviews about RBAC/least-privilege.
- **Interviewer angle:** "Your company wants to keep ADF run history for 2 years for compliance and also wants near-real-time alerting on failures — what do you configure?" → Diagnostic settings routing to Log Analytics (long retention via workspace retention policy, up to 2 years or more configurable in workspace settings) for compliance, plus metric alerts / log alerts (subtopic 6) on top of that same workspace for near-real-time notification. One setup, two use cases.

---

## Module I7 — Progress Tracker (after Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | ADF Monitor tab (pipeline/activity/trigger runs) | ✅ Done |
| 2 | Filtering & annotations for monitoring | ✅ Done |
| 3 | Diagnostic settings → Log Analytics workspace | ✅ Done |
| 4 | Azure Monitor metrics for Data Factory | ⬜ Remaining — Part 2 |
| 5 | KQL queries against ADF diagnostic logs | ⬜ Remaining — Part 2 |
| 6 | Alerts & action groups | ⬜ Remaining — Part 2 |
| 7 | ADF Analytics Power BI template awareness | ⬜ Remaining — Part 2 |
| 8 | SLA tracking & pipeline duration analysis | ⬜ Remaining — Part 2 |

Mastery check (recap, 15-20 practice questions, practice-target artifact, readiness checklist) will be delivered at the **end of Part 2**, per the large-module rule.

### Continuation instruction to paste back to me:
> Continue Module I7 Part 2 — cover remaining subtopics: Azure Monitor metrics for Data Factory, KQL queries against ADF diagnostic logs, Alerts & action groups, ADF Analytics Power BI template awareness, SLA tracking & pipeline duration analysis. Then give the full mastery check for Module I7.
