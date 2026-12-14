# Module I6 — Error Handling, Retry, Alerting & Pipeline Resilience
## Part 1 of 2 (Subtopics 1–5)

> **Purpose:** Production pipelines fail; the difference is whether they fail loudly and recover cleanly.
>
> **What I must be able to do by the end of this module:** Design a pipeline that retries transient failures, logs hard failures to a table, and alerts a channel automatically.

---

## 0. Module Setup

### 0.1 New Azure resources needed for I6

Good news — I6 is a **behavioral/orchestration module**, not a connectivity module, so you do **not** need any new heavyweight resource (no Databricks, no new Synapse pool). Here's exactly what you need, in order of when you'll touch it:

| Resource | Needed for | Cost | When |
|---|---|---|---|
| **Action Group** (Azure Monitor) | Subtopic 6 (alert rules) — routes alert → email/Teams | Free for Email/Azure app push actions. SMS/Voice cost per use — **do not add those actions**. | Start of Subtopic 6 |
| **Log Analytics workspace** | Optional but recommended — lets Azure Monitor alerts query pipeline logs with KQL instead of only basic metric alerts | Free tier: **first 5 GB/day ingestion + first 31 days retention free** per workspace, per Azure's per-workspace free tier. At your learning volume this will cost **$0**. | Start of Subtopic 6 (only if you don't already have one from an earlier module) |
| **Log storage table** for custom failure logging | Subtopic 4 (custom failure-logging pipeline) | We will use an **Azure Table Storage** table inside your existing `stadflearningdev` storage account — **no new resource, no new cost**, because you already have this storage account from Module A2/I2. | Start of Subtopic 4 |
| **Teams Incoming Webhook** (inside Microsoft Teams, not Azure) | Subtopic 5 (Teams/email alerts) | Free — it's a Teams channel connector, not an Azure billable resource. | Start of Subtopic 5 |

**I am explicitly NOT asking you to provision:**
- Azure SQL Database — a stored-procedure-based failure log is the "textbook" pattern and I'll show you the SQL for it so you recognize it in interviews and in enterprise codebases, but our **hands-on build uses Table Storage** to keep this module at $0. If you already have a serverless Azure SQL DB from a previous module and want to use it instead, that's fine too — just remember to let it auto-pause.
- Logic Apps Standard — if you want the Logic App alerting route (an alternative to the Web Activity + Teams webhook route) we will use **Logic Apps Consumption**, which is pay-per-execution and the first ~4,000 actions/month are effectively free at learning volume.

**Cost control checkpoint:** Nothing above accrues a fixed hourly cost. The only way to spend money in this module is if you add SMS/Voice actions to your Action Group, or if you build hundreds of test failures in a very short window against a Log Analytics workspace with a huge retention setting. Keep retention at default (31 days) and you're safe.

### 0.2 Git branch setup

```bash
git checkout main
git pull origin main
git checkout -b feature/I6-error-handling-alerting
```

If any resource created in a previous module (I2/I5) was deleted after that module ended, restore it from what's in GitHub before starting:
```bash
# Only if needed — restore last-known pipeline/linked service JSON from main
git checkout main -- modules/I2-metadata-driven-frameworks/
git checkout main -- modules/I5-integration/
# Re-publish these into ADF Studio via Git-mode "Publish" if resources were recreated
```

### 0.3 Datasets for this module

**Decision: Option (a) — inline sample dataset.** Error handling is about *pipeline behavior*, not data volume or shape, so a tiny synthetic dataset is not only enough, it's *better* — it lets you deliberately break things.

Save this as `raw/I6/customers_dirty.csv` in ADLS (path: `raw/I6/customers_dirty.csv` inside `stadflearningdev`):

```csv
customer_id,name,email,signup_date,region
1,Aditi Rao,aditi.rao@example.com,2026-01-05,IN
2,John Smith,john.smith@example.com,2026-01-06,US
3,,missing.name@example.com,2026-01-07,US
4,Wei Chen,wei.chen@example.com,not_a_date,APAC
5,Maria Silva,maria.silva@example.com,2026-01-09,EU
```

Row 3 (missing name) and row 4 (bad date) are **intentional** — you'll use them later in this module to trigger validation/failure paths. Upload via ADF Studio → Author → Datasets, or via Storage Explorer / `az storage blob upload`.

---

## Subtopic 1 — Activity-level Retry Policy & Retry Interval

### WHAT
Every activity in ADF (Copy, Lookup, Web, Stored Procedure, Databricks Notebook, etc.) has a `policy` block with two fields that matter here: **`retry`** (an integer: how many additional times to attempt the activity after the first failure) and **`retryIntervalInSeconds`** (how long to wait between attempts). This is configured on the **General** tab of the activity, not inside its type-specific settings.

Default behavior if you touch nothing: `retry = 0`, meaning **one attempt only** — the very first failure is final and the activity is marked `Failed`.

### WHY
Most real-world pipeline failures in the first hour of an activity's life are **transient**: a momentary DNS blip between the Integration Runtime and the source, a source database briefly hitting its connection-pool limit, an API returning a 429 (rate-limited) or a 503 (temporarily unavailable), a storage account throttling you for a few seconds. None of these represent a *logic* problem with your pipeline — retrying often just works. Without a retry policy, every one of these transient blips becomes a hard pipeline failure that pages someone at 2 AM for a problem that would have resolved itself in 30 seconds. Retry policy is the single highest-leverage, lowest-effort resilience feature in ADF.

### WHERE ELSE
- **Synapse Pipelines** use the identical `policy.retry` / `policy.retryIntervalInSeconds` JSON structure — this is a shared orchestration engine.
- **Logic Apps** has its own retry policy on HTTP-based actions (default: 4 retries, exponential interval) — same concept, different engine.
- **Azure Functions / App Service** client SDKs implement retry with exponential backoff for transient HTTP errors — same principle you'll recognize from the `Polly` library in .NET or `tenacity` in Python.
- **Database connection pooling** (ADO.NET, JDBC) has connection-retry settings for the exact same class of problem.
- This is a specific case of the general **transient fault handling** pattern taught in every cloud-architecture course (Azure Well-Architected Framework → Reliability pillar).

### HOW — exact steps in ADF Studio
1. Open **ADF Studio** → **Author** hub (pencil icon, left sidebar).
2. Open (or create) a pipeline, e.g. `PL_I6_RetryDemo`.
3. Drag a **Copy Data** activity onto the canvas. Name it `CP_CustomersDirty_To_Staging` (following your `TR_`/`CP_`-style naming — use the prefix your conventions file assigns to Copy activities; if unspecified, `CP_` is a reasonable convention to adopt now and record in your conventions file).
4. Click the activity once to select it (do not double-click — that opens dataset settings).
5. In the bottom pane, click the **General** tab.
6. You will see four fields:
   - **Timeout** — covered in Subtopic 2.
   - **Retry** — type `3`. This means: 1 original attempt + up to 3 retries = 4 total attempts.
   - **Retry interval (sec)** — type `30`. ADF will wait 30 seconds between each failed attempt before trying again.
   - **Secure output / Secure input** — checkboxes unrelated to retry; leave unchecked for now (they suppress activity input/output from being logged to Monitor — useful later for activities handling secrets).
7. Click **Publish All** (top toolbar) — or, if you're in Git mode, this saves to your feature branch automatically and you publish at module end.
8. To verify the policy landed correctly, switch the top-right toggle from **Visual** to **{} Code** (JSON view) at the pipeline level, and confirm you see:
   ```json
   "policy": {
     "timeout": "0.12:00:00",
     "retry": 3,
     "retryIntervalInSeconds": 30,
     "secureOutput": false,
     "secureInput": false
   }
   ```

### EDGE CASES & gotchas
- **Not every activity type exposes Retry in the UI.** `Set Variable`, `Append Variable`, and a few control-flow activities do **not** show Retry/Timeout on the General tab in ADF Studio, even though the underlying JSON schema supports a `policy` block. If you need retry on these, you must edit the **Code view** JSON directly. This is a documented ADF quirk and a good interview trivia point — "why can't I set retry on Set Variable?"
- **Retry retries the *whole* activity, not a sub-step.** For a Copy activity copying 10 files, if file #7 fails, ADF does not resume at file #7 on retry — for most connectors the entire Copy activity re-executes from the start (some connectors have internal checkpointing for very large single-file copies, but treat this as "no" by default). This has real cost implications when copying large data.
- **Retry masks the *type* of failure.** A retry policy will happily retry a **non-transient** error (e.g., a schema mismatch, a permanently wrong credential) `retry` times, each with a `retryIntervalInSeconds` wait, before finally failing — wasting `retry × retryIntervalInSeconds` seconds before you even see the real error in Monitor. Don't set retry blindly high on activities where failures are more likely to be logic errors than transient ones (e.g., Stored Procedure activities running your own SQL).
- **Retry interval is fixed, not exponential**, in native ADF policy (no built-in exponential backoff like Logic Apps has). If you need exponential backoff, you build it yourself with a loop + Wait activity + incrementing variable (this is exactly the pattern shown in the "Segun Akinyemi" retry-pipeline pattern using Execute Pipeline + Wait + dual failure-connectors — worth knowing exists, but usually overkill versus native retry for most learning-level pipelines).
- **Common production default:** `retry = 3`, `retryIntervalInSeconds = 30` for Copy activities against cloud sources; `retry = 0` or `1` for Stored Procedure/Script activities where a failure usually means "fix the SQL," not "wait and hope."
- **Interview question:** *"If retry is set to 3 and every attempt fails, how many total execution attempts happen, and how is that reflected in Activity Runs in Monitor?"* Answer: 4 total attempts (1 + 3 retries); Monitor's Activity Runs view shows **one row** for the activity with the final status, but you can expand it to see the individual attempt count and duration of each retry.

---

## Subtopic 2 — Activity Timeout Settings

### WHAT
`timeout` is the third field in the same **General** tab `policy` block. It's a `TimeSpan` string in the format `D.HH:MM:SS` (days.hours:minutes:seconds) that caps how long a **single execution attempt** of the activity is allowed to run before ADF forcibly marks it as `Failed` (technically `TimedOut` at the attempt level, surfaced as `Failed` at activity level) and moves on.

Default: `7.00:00:00` for most activities historically, but current ADF Studio defaults new activities to **`0.12:00:00`** (12 hours) in the General tab — always check the actual value shown for the activity you're editing rather than assuming.

### WHY
Without a timeout, a hung activity — e.g., a Copy activity waiting forever on a source that accepted the connection but never responds, or a Stored Procedure activity blocked on a database lock — will sit in `InProgress` indefinitely. This silently consumes an Integration Runtime slot (which has a concurrency limit) and delays every downstream activity and every trigger-based run queued behind it. A timeout converts "silently stuck forever" into "loudly failed after N minutes," which is what lets your retry policy and failure-alerting (Subtopics 1, 5, 6) actually kick in.

### WHERE ELSE
- **HTTP client timeouts** (`requests.get(url, timeout=30)` in Python, `HttpClient.Timeout` in .NET) are the same concept at the code level.
- **SQL command timeout** (`CommandTimeout` in ADO.NET) — the database-query equivalent.
- **Kubernetes liveness/readiness probe timeouts** — same "don't wait forever" principle applied to container health.
- **Databricks job timeout** settings — when we get to I4/Databricks-adjacent modules, notebook activities have their own cluster-level and job-level timeout layers on top of the ADF activity timeout.

### HOW — exact steps in ADF Studio
1. Select the same `CP_CustomersDirty_To_Staging` activity.
2. **General** tab → **Timeout** field.
3. Type a value in `D.HH:MM:SS` format. For this small demo dataset, set it deliberately short to observe the behavior: `0.00:00:10` (10 seconds).
4. Publish.
5. Run the pipeline via **Debug** (top toolbar) with a source that's slow enough to exceed 10 seconds if you want to see a real timeout fire — otherwise, understand the setting conceptually and set it back to something sane like `0.01:00:00` (1 hour) before moving on, since 10 seconds is unrealistically short for real workloads and only useful for this demonstration.
6. Confirm in Code view:
   ```json
   "policy": {
     "timeout": "0.01:00:00",
     "retry": 3,
     "retryIntervalInSeconds": 30
   }
   ```

### EDGE CASES & gotchas
- **Timeout applies per attempt, not to the whole retry sequence.** If `timeout = 0.01:00:00` and `retry = 3`, worst-case wall-clock time before the activity is finally marked `Failed` is roughly `4 × 1 hour + 3 × 30 seconds` — nearly 4 hours. This compounds badly if you set both timeout and retry generously without thinking about total worst-case pipeline duration. Always calculate `(retry + 1) × timeout + retry × retryIntervalInSeconds` as your worst-case activity duration and sanity-check it against your SLA.
- **Copy activity timeout vs. Integration Runtime TTL** — if you're using an Azure-IR with a Time To Live (TTL) setting for a warm cluster, a very long activity timeout can interact with IR node lifecycle in ways that are easy to misdiagnose ("why did my copy fail exactly at IR TTL boundary?"). Not common at your current learning stage, but worth flagging for later modules.
- **Timeouts don't distinguish "genuinely slow but working" from "hung."** A large Copy activity moving terabytes might legitimately need 6 hours. Setting timeout too aggressively for the sake of "fast failure" will cause false failures on your biggest, most important loads. Size timeout to your **known worst-case legitimate duration + margin**, not to some arbitrary small number.
- **Interview question:** *"Your pipeline SLA is 2 hours end-to-end but a single Copy activity has retry=3 and timeout=1 hour. Is this configuration compatible with the SLA?"* Answer: No — worst case is >4 hours before final failure, blowing the SLA before you'd even get to alerting. This is exactly the kind of arithmetic interviewers probe for.

---

## Subtopic 3 — Try-Catch Pattern Using Dependency Conditions (Failed Path)

### WHAT
ADF has no native `try/catch` keyword. Instead, resilience logic is built using **activity dependency conditions** — the small colored connector lines between activities on the canvas. Every activity-to-activity connector can be set to one of four conditions: **Success** (green, default), **Failure** (red), **Completion** (blue — runs regardless of outcome), **Skipped** (grey — runs only if the upstream activity was skipped, not if it ran). By drawing a **Failure**-conditioned connector out of an activity, you build the ADF equivalent of a `catch` block: "if this activity fails, do this instead."

### WHY
Without this pattern, a single failed activity anywhere in a pipeline halts everything downstream of it (unless it's the very last activity), and the pipeline run is marked `Failed` with no automatic remediation, no logging beyond the default Monitor entry, and no notification unless you've separately wired one up. The try-catch pattern is what turns "pipeline died, someone has to go look at Monitor to find out why" into "pipeline recovered gracefully or degraded gracefully, and here's a structured record of what happened." It is the structural backbone that Subtopics 4, 5, and 8 all attach to.

### WHERE ELSE
- This maps directly to `try { } catch { } finally { }` in general-purpose programming — Success-path = `try` body continuing, Failure-path = `catch`, Completion-path = `finally`.
- **Step Functions** (AWS) has `Catch` fields on states — same concept, different vendor.
- **Airflow** has `trigger_rule` on tasks (`all_success`, `one_failed`, `all_done`) — functionally equivalent to ADF's dependency conditions.
- **CI/CD pipelines** (GitHub Actions `if: failure()`, Azure DevOps `condition: failed()`) use the identical idea for post-failure notification/cleanup steps.

### HOW — exact steps in ADF Studio
1. In `PL_I6_RetryDemo`, add a second activity: a **Web** activity (or, for now, a placeholder **Set Variable** activity) named `WEB_LogFailure_Placeholder` (you'll replace this with the real failure-logging activity in Subtopic 4).
2. Hover over the **right edge of** `CP_CustomersDirty_To_Staging` until a small `+` connector handle appears, then drag it to `WEB_LogFailure_Placeholder`. This draws a green (Success) line by default.
3. **Right-click the connector line itself** (or click it to select, then look at the small icon that appears on the line) → you'll see four condition icons: a green checkmark (Success), a red X (Failure), a grey arrow (Skipped), a blue circle (Completion). Click the **red X**.
4. The line turns red — this connector now only fires if `CP_CustomersDirty_To_Staging` fails.
5. Optionally, add a **second** activity connected via the **green Success** connector (e.g., `SP_UpdateWatermark`), representing the "happy path" that continues only if the copy succeeded. Now you have a true fork: success path and failure path from the same upstream activity.
6. To build a "finally"-style step that always runs (e.g., a cleanup or a "pipeline ended" log entry regardless of outcome), add a downstream activity fed by **Completion** connectors from **both** the success-path's last activity and the failure-path's last activity.
7. Publish and run in Debug mode; deliberately break the source path (e.g., point the Copy activity's source dataset at a non-existent file) to watch the red path fire instead of the pipeline just dying.

### EDGE CASES & gotchas
- **An activity with only a Failure-conditioned outgoing connector still shows the *pipeline* as Failed** in Monitor, even though your catch logic executed successfully — unless you explicitly design around this (see Subtopic 8's discussion of the "swallow the failure" pattern using an Execute Pipeline wrapper or a final Set Variable that overrides status). This surprises almost everyone the first time: "I logged the failure and sent an alert — why does Monitor still say the pipeline failed?" Because ADF's pipeline-level status is derived from whether *any* activity in the executed path ended in Failed state, not from whether you "handled" it.
- **Multiple connector types out of one activity combine with AND/OR logic depending on how they're drawn**, not always intuitively. If an activity has two upstream activities feeding into it — one via Success, one via Failure — by default ADF requires **all** upstream conditions to be satisfied (AND logic) unless you change the pipeline's "Activity dependency" setting to OR-style evaluation via the **"Activities from"** setting on the downstream activity itself. This trips people up when building "run this if EITHER upstream failed" fan-in logic.
- **Skipped condition is the most misunderstood one.** It does not mean "the upstream activity didn't run" in the way people assume — it fires specifically when the upstream activity itself was *skipped* (because one of *its* upstream dependencies wasn't satisfied), not when it failed or succeeded. Confusing Skipped with "any non-success" is a common bug source.
- **Interview question:** *"You built a Failure-path that logs the error to a table and sends a Teams alert. QA says the pipeline still shows red in Monitor and your on-call thinks it's a duplicate/unhandled failure. What's happening and how do you fix perception vs. reality here?"* Answer: pipeline status still reflects the underlying activity failure by design (this is usually *desired* — a "handled" failure is still a failure that should show as unhealthy in Monitor/ADF metrics for accurate SLA tracking); the fix is not to hide it but to make sure your alerting communicates "handled, logged, no action needed" vs. "handled, logged, action needed" as different severities — often done via a Severity column in your custom failure log (Subtopic 4) or by tuning the Azure Monitor alert's severity (Subtopic 6).

---

## Subtopic 4 — Custom Failure-Logging Pipeline (Stored Procedure / Web Activity on Failure)

### WHAT
A dedicated, reusable pattern — usually its own small pipeline or a common set of activities you attach off every Failure connector — that captures structured details about a failure (pipeline name, run ID, activity name, error message, timestamp, pipeline parameters) and writes them into a **durable log** you can query later, independent of ADF's own Monitor UI (which by default only retains run history for 45 days and isn't easily queryable with SQL-like semantics without exporting to Log Analytics).

### WHY
ADF's built-in Monitor is fine for "what happened in the last few weeks," but production teams need: (1) failure history beyond 45 days for trend analysis and audits, (2) a queryable table so you can build a Power BI dashboard of "top 5 pipelines by failure count this month," (3) a place to capture **pipeline-specific business context** (e.g., "which client's data load failed") that ADF's generic error message doesn't include, and (4) a stable place other systems (ticketing, alerting, BI) can read from without needing ADF API access. A custom log table is the difference between "we know it failed because someone happened to check Monitor" and "we have institutional memory of every failure, searchable and reportable."

### WHERE ELSE
- **Application Insights custom events / exceptions** — the app-code equivalent: catch an exception, log a structured custom event with context, query it later in Kusto.
- **dbt's `on-run-end` hooks + `dbt_run_results` logging** — same "capture what broke and why, durably" pattern in the transformation-tool world.
- **Airflow's `on_failure_callback`** writing to a database — identical concept, different orchestrator.
- Enterprise **incident-management integration** (ServiceNow, PagerDuty) often reads from exactly this kind of custom failure table via a scheduled poller or webhook, rather than parsing ADF's native monitoring feed directly.

### HOW — exact steps (Table Storage version, our cost-free build)

**Step A — create the log table in your existing storage account (no new resource):**
1. Azure Portal → your `stadflearningdev` storage account → left menu → **Tables** (under Data storage).
2. Click **+ Table**, name it `PipelineFailureLog`. Click **OK**. (Table Storage tables have no fixed schema — you just start writing entities with whatever properties you want.)

**Step B — create a Linked Service to Table Storage in ADF Studio (if you don't already have one to this account for table-mode access):**
1. **Manage** hub (toolbox icon, left sidebar) → **Linked services** → **+ New**.
2. Search **Azure Table Storage**, select it.
3. Name it `LS_TableStorage_stadflearningdev` (following your `LS_` convention).
4. Authentication method: **Account key** (simplest for learning) — select your subscription and storage account from the dropdowns, or paste the connection string.
5. **Test connection** → **Create**.

**Step C — build `PL_I6_LogFailure` (a small, reusable sub-pipeline):**
1. New pipeline, name `PL_I6_LogFailure`.
2. Add **Parameters** (top pane, **Parameters** tab): `pipelineName` (String), `runId` (String), `activityName` (String), `errorMessage` (String).
3. Drag a **Copy Data** activity onto the canvas — yes, Copy Data can write a single row: set its **source** to an inline dataset built from the parameters (simplest: source type "Inline" JSON with a single object referencing `@pipeline().parameters.*`), and its **sink** to a new dataset pointing at `LS_TableStorage_stadflearningdev` → table `PipelineFailureLog`.
   - *(Simpler alternative many teams use instead of Copy: skip Copy Data entirely and use a single **Web** activity calling the Table Storage REST API directly with a SAS token — this avoids needing an inline-dataset Copy just to write one row. Either is valid; Copy Data is shown here because it reuses skills from earlier modules.)*
4. Add a **Web Activity** named `WEB_TeamsAlert_OnLog` (built out fully in Subtopic 5) connected via **Success** from the Copy/log-write activity, so every logged failure also triggers a Teams alert.
5. Save this pipeline — it is now your **reusable "catch handler"** referenced from every other pipeline's Failure connectors via an **Execute Pipeline** activity.

**Step D — wire it into `PL_I6_RetryDemo` from Subtopic 3:**
1. Delete the placeholder `WEB_LogFailure_Placeholder` from Subtopic 3, or repurpose it.
2. Drag an **Execute Pipeline** activity onto the Failure-connector target position, name it `EX_LogFailure`, set its **Invoked pipeline** to `PL_I6_LogFailure`.
3. In its **Settings** tab, map parameters:
   - `pipelineName` → `@pipeline().Pipeline`
   - `runId` → `@pipeline().RunId`
   - `activityName` → `'CP_CustomersDirty_To_Staging'` (or dynamically `@activity('CP_CustomersDirty_To_Staging').Error.message`'s source activity if you generalize this later)
   - `errorMessage` → `@activity('CP_CustomersDirty_To_Staging').Error.message`
4. Publish, then deliberately fail `CP_CustomersDirty_To_Staging` again (bad file path) and confirm a new row appears in the `PipelineFailureLog` table (Storage Explorer, or Portal → Tables → browse entities).

### HOW — the Stored Procedure alternative (know this for interviews / enterprise codebases)
If your organization already runs Azure SQL DB, the more common enterprise pattern is a **Stored Procedure activity** instead of Copy/Web-to-Table-Storage:
```sql
CREATE TABLE dbo.PipelineFailureLog (
    LogId INT IDENTITY PRIMARY KEY,
    PipelineName NVARCHAR(200),
    RunId NVARCHAR(100),
    ActivityName NVARCHAR(200),
    ErrorMessage NVARCHAR(MAX),
    FailedAtUtc DATETIME2 DEFAULT SYSUTCDATETIME()
);
GO
CREATE PROCEDURE dbo.usp_LogPipelineFailure
    @PipelineName NVARCHAR(200), @RunId NVARCHAR(100),
    @ActivityName NVARCHAR(200), @ErrorMessage NVARCHAR(MAX)
AS
BEGIN
    INSERT INTO dbo.PipelineFailureLog (PipelineName, RunId, ActivityName, ErrorMessage)
    VALUES (@PipelineName, @RunId, @ActivityName, @ErrorMessage);
END
```
Then a **Stored Procedure activity** in ADF, connected via a Failure connector, calls `usp_LogPipelineFailure` with the same `@pipeline().Pipeline` / `@pipeline().RunId` / `@activity('X').Error.message` expressions. Functionally identical to the Table Storage version — the SQL version is preferred in enterprises because it's easily joined with other business tables and queried by BI teams who already know SQL.

### EDGE CASES & gotchas
- **`@activity('X').Error.message` is only available in the Failure-conditioned path of an activity that directly follows `X`.** You cannot reference it from an arbitrary activity elsewhere in the pipeline — the expression only resolves correctly when accessed from an activity whose dependency condition on `X` is Failure (or Completion, checking status separately). Referencing it from a Success-path activity will error at runtime because there's no error object to read.
- **Table Storage has no strong schema enforcement** — if you log inconsistent property names/types across different failure sources, your later queries (Storage Explorer query builder, or Azure Synapse Link) will silently miss rows. Standardize a fixed entity shape (`PartitionKey`, `RowKey`, `PipelineName`, `RunId`, `ActivityName`, `ErrorMessage`, `FailedAtUtc`) from day one.
- **PartitionKey/RowKey design matters even for a "small" log table.** A naive choice (e.g., `PartitionKey = "log"` for every row) creates a single-partition hot spot and slow queries as the table grows. A reasonable pattern: `PartitionKey = pipelineName`, `RowKey = runId` (or a reverse-timestamp for newest-first queries).
- **Stored Procedure activity failures inside your *own* failure-logging path are a real production nightmare** ("the thing that logs failures itself failed, silently, and now you have no record of the original failure either"). Best practice: keep the logging activity itself extremely simple (a single INSERT, no complex logic) and add a *secondary*, dead-simple fallback (e.g., a diagnostic-settings-based Log Analytics capture, covered conceptually in Subtopic 6) that doesn't depend on your custom pipeline logic at all.
- **Interview question:** *"Where would you store pipeline failure logs, and why not just rely on ADF's Monitor tab?"* Answer: Monitor is fine for real-time triage but has retention limits, isn't easily joinable with business data, and isn't a stable programmatic contract for downstream systems (dashboards, ticketing) — a custom durable log (table or SQL) decouples "failure record-keeping" from "ADF's own UI lifecycle."

---

## Subtopic 5 — Web / Logic App Activity for Teams/Email Alerts

### WHAT
An activity — either a **Web** activity making a direct HTTP POST, or an **Execute Logic App** style call (via Web activity hitting a Logic App's HTTP trigger URL) — that pushes a human-readable notification to a **Microsoft Teams channel** (via an Incoming Webhook connector) or sends an **email** (typically via a Logic App with an Office 365 Outlook / SendGrid action, since ADF has no native "send email" activity).

### WHY
A failure logged only to a table is invisible until someone thinks to query it. Real incident response needs a **push notification** — someone's phone buzzes or a Teams channel lights up within seconds of a failure, not "we noticed during the weekly report." This activity is what closes the loop between "pipeline failed" and "a human is now aware," which is the actual point of building error handling at all — a perfectly logged failure that no one sees for three days has the same business impact as no error handling whatsoever.

### WHERE ELSE
- **PagerDuty/Opsgenie webhook integrations** work identically — an HTTP POST to a webhook URL with a JSON payload, triggered from any system, including ADF.
- **GitHub Actions / Azure DevOps** "notify on failure" steps use the same Teams-Incoming-Webhook pattern.
- **Application-level alerting** (a Python script POSTing to a Slack webhook on an unhandled exception) is the exact same HTTP-POST-to-webhook mechanic, just from different calling code.
- This is a specific instance of the general **ChatOps** pattern — routing operational events into team chat tools.

### HOW — exact steps (Teams Incoming Webhook + Web Activity route)

**Step A — create the Teams webhook (inside Microsoft Teams):**
1. In Microsoft Teams, go to the channel you want alerts posted to.
2. Click the **`...`** (more options) next to the channel name → **Connectors** (or, in newer Teams UI: **Workflows** — Microsoft has been migrating Incoming Webhook setup into Power Automate "Workflows"; if you don't see "Connectors," search Workflows for **"Post to a channel when a webhook request is received"** template instead — functionally equivalent, current UI may show either path depending on your tenant's rollout).
3. If using classic Connectors: find **Incoming Webhook**, click **Configure**, give it a name (`ADF-I6-Alerts`), optionally upload an icon, click **Create**.
4. **Copy the webhook URL** it generates — this is a secret; treat it like a credential, do not commit it to git in plain text (see gotcha below).

**Step B — build the alert-sending activity in `PL_I6_LogFailure` (continuing from Subtopic 4):**
1. Select the `WEB_TeamsAlert_OnLog` Web activity you added in Subtopic 4, Step C.4.
2. **Settings** tab:
   - **URL**: reference the webhook URL — **do not hardcode it in the activity**. Instead, store it in **Azure Key Vault** (if you have one from an earlier module) and reference it via a Key-Vault-backed pipeline parameter or a Web activity's built-in Key Vault authentication option; for a pure-learning setup without Key Vault yet, at minimum store it as a **pipeline parameter** (`teamsWebhookUrl`) passed in at trigger time rather than typed into the activity body, so it's not sitting in your committed pipeline JSON.
   - **Method**: `POST`
   - **Headers**: `Content-Type: application/json`
   - **Body**: a JSON payload in Teams' expected "MessageCard" shape, built dynamically:
     ```json
     {
       "@type": "MessageCard",
       "@context": "http://schema.org/extensions",
       "themeColor": "FF0000",
       "title": "ADF Pipeline Failure",
       "text": "Pipeline **@{pipeline().parameters.pipelineName}** failed.\n\n**Run ID:** @{pipeline().parameters.runId}\n**Activity:** @{pipeline().parameters.activityName}\n**Error:** @{pipeline().parameters.errorMessage}"
     }
     ```
     (Type this directly into the Body field — ADF evaluates the `@{...}` expressions at runtime, same dynamic-content syntax you used in Modules I2/I5.)
3. Publish, trigger a deliberate failure again, and confirm a formatted card appears in your Teams channel within seconds.

### HOW — the Logic App + email alternative (know this for interviews)
For **email**, since ADF has no native email activity, the standard pattern is:
1. Build a **Logic App (Consumption)** with an **HTTP Request** trigger ("When an HTTP request is received"), which gives you a callable URL and lets you define an expected JSON schema for the incoming payload (pipelineName, runId, activityName, errorMessage).
2. Add an **Office 365 Outlook – Send an email (V2)** action (or **SendGrid** if Outlook isn't available), templating the subject/body from the trigger's JSON fields.
3. In ADF, use a **Web activity** (same as above) whose URL is the Logic App's trigger endpoint, POSTing the same JSON shape.
This is functionally "Web activity calling a webhook" in both the Teams and email cases — the only difference is which webhook you're calling and what payload shape it expects. Recognizing that **ADF's alerting activities are just generic HTTP calls to whatever automation tool you point them at** (Teams, Logic Apps, Power Automate, PagerDuty, a custom Azure Function) is the key conceptual takeaway.

### EDGE CASES & gotchas
- **Never hardcode a webhook URL or any secret directly into an activity's Body/URL field in a Git-mode ADF factory.** It gets committed to your repo in plain text and becomes visible to anyone with repo read access, forever, in git history, even if you rotate it later in the UI. Use Azure Key Vault + a Key-Vault-backed Linked Service, or at minimum a pipeline parameter supplied at trigger/run time and never checked into your default JSON.
- **Web activity has its own retry policy too** (same General tab settings from Subtopic 1) — but be careful: if the alert-sending Web activity itself has `retry > 0` and the webhook endpoint is briefly down, you could send **duplicate** Teams messages for a single failure once the endpoint recovers mid-retry-sequence. For notification activities specifically, `retry = 1` or `2` with a short interval is usually safer than the higher retry counts you might use for data-movement activities.
- **Teams MessageCard format (`@type: MessageCard`) is Microsoft's older card schema** — it still works but Microsoft has been pushing **Adaptive Cards** as the modern replacement, delivered via Power Automate Workflows rather than classic Incoming Webhooks in newer tenants. If your organization's Teams admin has disabled classic Connectors (increasingly common), you'll need the Workflows/Adaptive-Cards route instead — same Web-activity-POSTs-JSON mechanic, different payload schema and setup screen.
- **Rate limits exist on Teams webhooks** (roughly 4 requests/second, 1 per second sustained per connector in most tenants) — a pipeline with a tight loop that fails many activities in quick succession can trigger throttling on the alert channel itself, which is exactly the kind of self-inflicted failure that's embarrassing to debug. This is one reason to centralize alerting through a single reusable sub-pipeline (`PL_I6_LogFailure`) rather than duplicating Web-activity-to-Teams calls across every pipeline.
- **Interview question:** *"Why does ADF not have a native 'send Teams message' or 'send email' activity type, and what does that tell you about how ADF is designed to be extended?"* Answer: ADF deliberately keeps its activity surface focused on data movement/orchestration and delegates "act on external systems" responsibilities to the **Web activity as a generic HTTP-call primitive**, composed with purpose-built automation tools (Logic Apps, Power Automate, Azure Functions) rather than reinventing integrations ADF's sibling services already do well — a good example of the Azure platform's "compose small services" philosophy versus a monolithic tool trying to do everything itself.

---

## Progress Tracker — Module I6

| # | Subtopic | Status |
|---|---|---|
| 1 | Activity-level retry policy & retry interval | ✅ Done (Part 1) |
| 2 | Activity timeout settings | ✅ Done (Part 1) |
| 3 | Try-catch pattern using dependency conditions (Failed path) | ✅ Done (Part 1) |
| 4 | Custom failure-logging pipeline (Stored Procedure/Web activity on failure) | ✅ Done (Part 1) |
| 5 | Web/Logic App activity for Teams/email alerts | ✅ Done (Part 1) |
| 6 | Azure Monitor alert rules on pipeline/activity failure | ⏳ Remaining (Part 2) |
| 7 | Rerun failed activities from point of failure | ⏳ Remaining (Part 2) |
| 8 | Pipeline design for partial-failure recovery | ⏳ Remaining (Part 2) |
| 9 | Validation activity as a pre-flight check | ⏳ Remaining (Part 2) |

**Continuation instruction to paste back:** *"Continue Module I6 Error Handling, Retry, Alerting & Pipeline Resilience — Part 2 of 2, covering remaining subtopics: Azure Monitor alert rules, Rerun failed activities from point of failure, Pipeline design for partial-failure recovery, Validation activity as pre-flight check — then close out the module with git/export steps, cleanup, and the full mastery check."*

Continue to **`I6_Error_Handling_Retry_Alerting_Part2.md`**.
