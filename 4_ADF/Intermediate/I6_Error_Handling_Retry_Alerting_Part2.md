# Module I6 — Error Handling, Retry, Alerting & Pipeline Resilience
## Part 2 of 2 (Subtopics 6–9 + Module Close-Out)

*Continuation of Part 1 — this part assumes `PL_I6_RetryDemo` and `PL_I6_LogFailure` already exist from Part 1.*

---

## Subtopic 6 — Azure Monitor Alert Rules on Pipeline/Activity Failure

### WHAT
A **metric alert rule** created in Azure Monitor (accessible either from the ADF Studio **Monitor → Alerts & Metrics** blade or directly from the Azure Portal's Monitor service) that watches a built-in ADF metric — most commonly **"Failed pipeline runs metrics"** or **"Failed activity runs metrics"** — and fires an **Action Group** (email, SMS, webhook, Teams via Logic App, Azure app push, ITSM connector) when the metric crosses a threshold within an evaluation window.

This is **infrastructure-level, platform-native alerting** — distinct from the **application-level, in-pipeline alerting** you built by hand in Subtopic 5. Both matter, and they cover different failure classes (explained below).

### WHY
Your Subtopic 5 alert only fires if your pipeline's *own* failure-handling logic executes correctly — but what if the pipeline **itself never starts** (a trigger silently stopped firing), or the **ADF service or Integration Runtime** has an outage, or an activity fails in a code path you didn't wire a Failure connector onto? A Monitor alert rule watches the platform from the **outside**, at the metrics layer, so it catches failures that your own in-pipeline logic can never catch, because it doesn't depend on any of your pipeline's internal activities actually executing. Production-grade resilience always has *both* layers: in-pipeline handling for graceful recovery and rich context, and platform-level alerting as the safety net underneath it.

### WHERE ELSE
- **Azure Monitor metric alerts** are used identically for VMs (CPU %), App Services (5xx rate), SQL DB (DTU %), Storage (availability %) — same alert-rule mechanics, different metric namespace.
- **CloudWatch Alarms** (AWS) — same platform-level "watch a metric, fire an action" pattern.
- **Prometheus Alertmanager** rules in Kubernetes — same concept in the open-source/self-hosted world.
- **Availability/synthetic monitoring** (Application Insights availability tests) is the "did the service even respond at all" analogue to "did the trigger even fire at all."

### HOW — exact steps in ADF Studio / Azure Portal (current UI as of 2026)

**Step A — create an Action Group (do this once, reuse across all alert rules):**
1. Azure Portal → search **"Monitor"** → left menu **Alerts** → **Action Groups** → **+ Create**.
2. **Resource group**: `rg-adf-learning`. **Action group name**: `ag-adf-learning-alerts`. **Display name**: `ADFAlerts` (12 char limit for display name).
3. **Notifications** tab → **+ Add notification** → Notification type: **Email/SMS message/Push/Voice** → check **only Email** → enter your email → Name it `EmailNotify`.
4. *(Optional, more advanced)* **Actions** tab → **+ Add action** → Action type: **Webhook** → paste your Teams incoming webhook URL from Subtopic 5, so platform-level alerts *also* land in the same Teams channel, using the same MessageCard-compatible payload where possible (Azure Monitor's default webhook payload schema differs from Teams' MessageCard shape, so for a clean Teams card you'd typically route through a small Logic App that reshapes the Azure Monitor common-alert-schema JSON into a MessageCard — treat this as a "nice to have" extension, not required for this module).
5. **Review + create**.

**Step B — create the alert rule scoped to your Data Factory:**
1. In ADF Studio, click the **Monitor** hub (speedometer icon, left sidebar).
2. Left-hand sub-menu → **Alerts & Metrics**.
3. Click **+ New Alert Rule**.
4. **Scope**: your `adf-learning-dev` factory should already be pre-selected since you launched this from inside ADF Studio.
5. **Condition** → **Add condition** → search and select **"Failed pipeline runs metrics"** as the signal.
6. **Configure signal logic**:
   - **Pipeline name**: select **All** (so any pipeline in the factory triggers this rule) — or select specific pipelines if you want narrower alerting.
   - **Failure type**: select **All**.
   - **Threshold**: **Static**, Operator **Greater than or equal to**, Threshold value **1**.
   - **Aggregation granularity**: `5 minutes` (smallest available, appropriate for learning-scale volume).
   - **Frequency of evaluation**: `5 minutes`.
7. Click **Done**.
8. **Actions** → select your existing `ag-adf-learning-alerts` action group.
9. **Details**: **Alert rule name**: `alert-adf-pipeline-failed`. **Severity**: `Sev 2 – Warning` (reserve Sev 0/1 for genuinely business-critical production factories; for a learning factory, Sev 2 is appropriate and avoids alert fatigue if this were ever wired into a real on-call rotation).
10. **Review + create**.
11. Repeat the same flow with signal **"Failed activity runs metrics"** if you also want activity-granularity alerting (its available dimensions are `ActivityType`, `ActivityName`, `PipelineName`, `FailureType` — useful if you want to alert only on failures of a specific activity type, e.g., only Copy activities, not Lookup activities).

### EDGE CASES & gotchas
- **Metric alerts fire on the trailing evaluation window, not instantly per-event by default** — with a 5-minute granularity/frequency, you may wait up to ~5–10 minutes for the first notification after a failure, which is a real consideration if you need faster-than-that incident response; for genuinely sub-minute alerting, teams route through Log Analytics **log query alerts** (scheduled query rules) or Event Grid-based near-real-time triggers instead of basic metric alerts.
- **"Include all future values" for Pipeline dimension matters.** If you explicitly enumerate today's pipeline names in the Dimension values dropdown instead of selecting **All** (or checking "include all future values"), a brand-new pipeline you add next month will **not** be covered by this alert rule until you manually edit it — a very common "why didn't I get alerted" production gap.
- **Alert rules cost money independent of your factory's activity cost** — each metric alert rule signal has a small per-metric monitoring charge beyond a modest free monthly allotment (a handful of alert rules at low frequency, as configured above, stay within or very close to free-tier allotments at learning scale, but it's not literally $0 like the Table Storage log — flag this explicitly rather than assuming free).
- **Action Group SMS/Voice actions are billed per notification** — this was already flagged in Section 0.1, repeated here because it's the single most common accidental-cost surprise in this subtopic. Stick to Email (and optionally Webhook, which is free) actions.
- **Distinguish metric alerts from Log Analytics/diagnostic-setting-based alerts.** Metric alerts (what we just built) work out-of-the-box with zero extra configuration, querying ADF's built-in metrics directly. If you additionally send ADF diagnostic logs to a Log Analytics workspace (Portal → your Data Factory → **Diagnostic settings** → **+ Add diagnostic setting** → check **PipelineRuns**, **ActivityRuns**, **TriggerRuns** categories → destination: **Send to Log Analytics workspace**), you unlock much richer **KQL-based alerting** (e.g., "alert only if the *same* pipeline fails 3 times in an hour" or "alert if a pipeline that normally runs daily hasn't run in 26 hours" — the "silent trigger" scenario referenced in Subtopic 6's WHY). This is a materially more powerful but also materially more complex setup — know both exist and when each is the right tool.
- **Interview question:** *"You have both an in-pipeline Teams alert (Subtopic 5) and an Azure Monitor alert rule (Subtopic 6) covering the same pipeline. Is this redundant?"* Answer: No — they cover different failure surfaces (application-level logic failure vs. platform-level/trigger-never-fired/service-outage failure) and different alert *quality* (rich business context vs. guaranteed-to-fire-regardless-of-pipeline-code correctness). Production systems intentionally run both layers; treating them as redundant and cutting one is a common false economy that leaves a monitoring blind spot.

---

## Subtopic 7 — Rerun Failed Activities from Point of Failure

### WHAT
When a pipeline run fails partway through, ADF's **Monitor → Pipeline runs** view offers a **"Rerun from failed activity"** option (alongside plain "Rerun," which restarts the entire pipeline from activity #1). Rerun-from-failed re-executes only the activities that **did not complete successfully** in the original run — activities that already succeeded are **not** re-executed, and their prior output/state is reused as-is for anything downstream that depended on them.

### WHY
For a long pipeline — say, 20 sequential Copy activities each moving a different table, where activity #17 failed because of a transient network blip — a plain full rerun wastes enormous time and cost re-copying tables #1 through #16 that already succeeded, and in the worst case can cause **duplicate data** if those upstream activities aren't idempotent (e.g., an INSERT without a corresponding TRUNCATE/dedup step). Rerun-from-failed lets you fix the root cause (or simply retry after a transient issue resolves) and resume exactly where things broke, which is both faster and safer.

### WHERE ELSE
- **CI/CD pipelines** (GitHub Actions "Re-run failed jobs," Azure DevOps "Rerun failed jobs") — identical UX and identical rationale (don't waste 40 minutes re-running 19 jobs that already passed).
- **Spark/Databricks job checkpointing** — restart from the last successful checkpoint rather than reprocessing an entire multi-hour job from scratch.
- **Airflow's "Clear" + rerun on a single failed task** — same selective-rerun principle, task-level granularity instead of activity-level.
- **Database migration tools** (Flyway, Liquibase) resuming from the last successfully applied migration script rather than replaying the entire migration history.

### HOW — exact steps in ADF Studio
1. **Monitor** hub → **Pipeline runs**.
2. Find a run with status **Failed** (use `PL_I6_RetryDemo` from Part 1, deliberately failed).
3. Click the **row** (not a specific activity) to open the **Gantt/activity list view** for that run, or use the **`...`** (more options) icon at the end of the row directly in the list view.
4. You'll see two distinct options:
   - **Rerun** — restarts the pipeline from the very first activity, ignoring what succeeded before.
   - **Rerun from failed activity** — resumes only from the activity(ies) that did not succeed.
5. Select **Rerun from failed activity**. ADF creates a **new run** (with a new Run ID, but linked to the original as a "rerun" in its metadata) that skips already-succeeded activities and re-executes from the failure point forward.
6. You can also trigger this **programmatically** — useful for building automated "retry once more after N minutes, then give up and page a human" logic — via the REST API endpoint `POST /pipelines/{pipelineName}/createRun` with the `referencePipelineRunId` and `isRecovery: true` parameters, or via the `az datafactory pipeline-run rerun` equivalent in newer Az CLI tooling (verify exact current CLI command syntax against `az datafactory pipeline-run --help` since CLI surface changes across API versions).

### EDGE CASES & gotchas
- **Rerun-from-failed is only meaningful for activities that are safely re-runnable (idempotent).** If activity #5 already partially wrote data (e.g., a Copy activity that inserted 6,000 of 10,000 rows before failing mid-transfer) and you rerun from failed, you may get **duplicate rows** unless the sink pattern uses upsert/merge semantics or a pre-activity truncate/delete step. Idempotency is a design decision you make *before* relying on this feature, not something ADF guarantees for you.
- **Rerun-from-failed uses the *same parameter values* as the original run** by default — if the failure was actually caused by a bad parameter (e.g., a wrong file path passed in), simply "rerunning from failed" will fail identically every time, because you haven't changed the input that caused the problem. You must either fix the pipeline/dataset definition or trigger a genuinely new run with corrected parameters, not a rerun.
- **Rerun-from-failed is not available for every trigger type / not retained forever** — very old runs beyond your factory's monitoring retention window (default 45 days, extendable via diagnostic settings/Log Analytics as covered in Subtopic 6) can no longer be "rerun from failed" through the UI since ADF needs the original run's full activity-state metadata, which ages out.
- **Nested pipelines (Execute Pipeline activities) complicate rerun-from-failed** — rerunning the **parent** pipeline from failed will re-invoke the **entire** child pipeline execution (not resume the child from its own internal point of failure), because from the parent's perspective, the Execute Pipeline activity itself is the unit that either succeeded or failed. If you need resume-granularity *inside* a child pipeline, you rerun the **child pipeline's own run** directly (Monitor lets you drill into child pipeline runs and rerun them individually) rather than relying on the parent's rerun to reach inside.
- **Interview question:** *"When would you deliberately avoid using 'Rerun from failed activity' even though it's available and would save time?"* Answer: when the activities involved are **not idempotent** and there's a real risk of duplicate/corrupted downstream data, or when the original failure was caused by bad input parameters that a same-parameters rerun would simply reproduce — in both cases a full clean rerun (or a rerun with corrected parameters) is the safer choice despite the extra time/cost.

---

## Subtopic 8 — Pipeline Design for Partial-Failure Recovery

### WHAT
An architectural pattern — not a single ADF feature/button, but a *design discipline* applied across the previous subtopics — for pipelines that process **multiple independent units of work** (e.g., a ForEach over 50 tables, or 200 files in a folder) so that **one unit's failure does not abort the other 49/199 units**, and the specific units that failed are individually identifiable, loggable, and re-runnable without re-touching the units that already succeeded.

### WHY
The default behavior of a **ForEach activity** is: if `isSequential = false` (parallel, the default) and any single iteration's inner activity fails, the ForEach as a whole is marked `Failed` — but critically, **iterations already in flight continue running** (they aren't cancelled), while the pipeline-level status still reports failure the moment *any* iteration fails. Without deliberate design, this produces the worst possible outcome for a multi-table/multi-file load: partial, inconsistent completion (some tables loaded, some not) reported as a single opaque "Failed," with no built-in record of *which* items succeeded and which didn't — forcing a manual, error-prone investigation before you can safely rerun anything.

### WHERE ELSE
- **Bulk email/SMS sending systems** — one bad recipient address shouldn't abort a 10,000-recipient campaign; failed sends are logged individually and retried separately.
- **Distributed batch-processing frameworks** (Spark's per-partition failure isolation, AWS Batch array jobs) — a failed array-job index doesn't kill sibling indices.
- **Message queue "dead-letter queue" pattern** (Service Bus, SQS) — poison messages are shunted aside individually rather than blocking the whole queue.
- **Database bulk-insert with `MAXERRORS`/reject-file settings** (SQL Server BULK INSERT, Snowflake COPY INTO) — bad rows are diverted to a reject log while good rows still load.

### HOW — exact steps in ADF Studio (building this into a metadata-driven pattern, extending Module I2's control-table framework)
1. Reuse your **control table** pattern from Module I2 (`ctrl.SourceTables` or similar) — it already has one row per table/unit of work.
2. In the **ForEach** activity iterating over that control table:
   - Confirm **Settings** tab → **Sequential** is set based on your needs: leave **unchecked** (parallel) for independent tables where order doesn't matter and you want speed; check it (sequential) only if units genuinely depend on each other or you're intentionally throttling concurrency against a rate-limited source.
   - **Batch count**: cap parallel iterations (e.g., `5`) rather than leaving it unbounded, to avoid overwhelming a source system or hitting Integration Runtime concurrency limits — an important but easy-to-miss setting.
3. **Inside** the ForEach's inner activity chain, attach the **exact Subtopic 3/4/5 pattern per iteration**: the Copy activity's Failure connector routes to `EX_LogFailure` (Subtopic 4) parameterized with `@item().tableName` so each failure is individually attributable to a specific control-table row, not just "the ForEach failed."
4. Add a **Success**-connected step (e.g., a Stored Procedure or Set Variable) that updates the control table's status column for that row to `'Succeeded'` — and correspondingly, have `EX_LogFailure`'s downstream also update the control table row's status to `'Failed'`. This turns your control table into a **live per-unit status board**, which is the core of partial-failure recovery: after a run, you query `SELECT * FROM ctrl.SourceTables WHERE Status = 'Failed'` to know precisely what needs attention, without spelunking through Monitor's UI.
5. Build a **second, small "retry-only-failed-items" pipeline** — a ForEach that sources its item list from `SELECT tableName FROM ctrl.SourceTables WHERE Status = 'Failed'` instead of the full control table — so re-running after a partial failure only touches the items that actually need it, which is the multi-item analogue of Subtopic 7's single-activity "rerun from failed."
6. Optionally, wrap the outer pipeline in a final **Completion**-conditioned activity (fed from the ForEach) that checks whether **any** control-table row is still `'Failed'` after the run and, if so, fires a **summary** alert ("Load completed: 47/50 succeeded, 3 failed — see control table") rather than 3 separate noisy per-table alerts — a materially better on-call experience for large fan-out pipelines.

### EDGE CASES & gotchas
- **ForEach's own "stop on first error" behavior is a trap for partial-failure design.** There is no native "continue processing all items even if one fails and don't even show the ForEach as failed" toggle — a ForEach with any failed iteration is *always* reported as failed at the ForEach/pipeline level, **by design**, so you don't accidentally hide a real production problem. The partial-failure-recovery pattern above works *with* this (using the control table as the actual source of truth for "what needs attention") rather than fighting it or trying to suppress the red status, which echoes the same "handled ≠ hidden" principle from Subtopic 3's gotchas.
- **`isSequential: false` (parallel) ForEach has a hard `batchCount` ceiling** — 20 by default if unspecified in some contexts, with an absolute service maximum around 50 for parallel ForEach iterations. Very large fan-outs (hundreds/thousands of items) need a different pattern (e.g., a Lookup + ForEach over *batches* of items rather than individual items, or delegating true massive-parallel fan-out to a Mapping Data Flow or Databricks job) rather than one giant ForEach.
- **Partial-failure recovery patterns interact with idempotency exactly like Subtopic 7's rerun-from-failed does** — updating a control table's status column is only trustworthy if the actual data-writing step it's paired with is itself safely re-runnable; a status column that says "Succeeded" after a Copy activity that actually left the sink half-written (e.g., activity failed *after* the status update but the Copy itself partially wrote) is worse than no status tracking at all, because it creates false confidence. Sequence your status-update step **after** you're certain the data write is durably complete, and consider wrapping data-write + status-update in a single transactional Stored Procedure activity where the sink supports transactions.
- **Interview question:** *"You have a ForEach loading 50 tables in parallel; 3 fail due to a transient network issue, 47 succeed. Walk me through your recovery process without re-touching the 47 that succeeded."* This is almost verbatim the pattern built above — a strong answer references: control-table-driven item list, per-item failure logging, a status column as source of truth, and a scoped "retry only failed items" pipeline variant — demonstrating you understand this as an architectural pattern, not just an ADF button click.

---

## Subtopic 9 — Validation Activity as a Pre-Flight Check

### WHAT
The **Validation** activity is a control-flow activity (found in the **General** category of the activity toolbox, alongside Wait, Web, Execute Pipeline) that checks, **before** your main data-processing activities run, whether a specified **dataset exists** and optionally whether it meets minimum size/row-count/freshness criteria (via its **Child items**, **Minimum size**, and **timeout/sleep interval** settings) — without actually reading or moving any data itself.

### WHY
Many pipeline failures are entirely preventable if you check preconditions *before* you commit to a potentially expensive, long-running Copy/Data Flow/Databricks activity: "does the source file even exist yet?" (common with upstream systems that land files on unpredictable schedules), "is the file non-empty / above a sane minimum size?" (catching a truncated/corrupt upstream export before it corrupts your downstream tables), "has the file actually finished being written?" (a classic race condition where a trigger fires the instant a file *starts* appearing in a folder, but the upstream system is still writing to it). A Validation activity turns "the Copy activity fails 20 minutes in with a confusing partial-read error" into "the pipeline politely waits or fails immediately at second zero with a clear, specific message" — dramatically cheaper and more diagnosable.

### WHERE ELSE
- **Airflow Sensors** (`FileSensor`, `S3KeySensor`, `ExternalTaskSensor`) — the direct Airflow equivalent: poll for a precondition before letting downstream tasks run.
- **CI/CD pre-flight/smoke-test stages** — checking that a deployment target is reachable and healthy *before* running the full deployment.
- **Great Expectations / dbt tests "source freshness" checks** — a data-quality-tool analogue that validates upstream data meets expectations before a transformation runs on top of it.
- **Kubernetes `initContainers`** — run-to-completion precondition checks before the main container starts, same "verify before you commit" philosophy.

### HOW — exact steps in ADF Studio
1. In `PL_I6_RetryDemo` (or a new pipeline `PL_I6_ValidationDemo`), open the **Activities** toolbox → **General** category → drag **Validation** onto the canvas, before your Copy activity, name it `VAL_CheckSourceFileReady`.
2. Select it → **Settings** tab:
   - **Dataset**: point it at the same dataset your downstream Copy activity reads from (`DS_CustomersDirty_ADLS` or equivalent from Part 1's setup).
   - **Timeout**: how long Validation will keep polling before giving up — e.g., `0.00:10:00` (10 minutes), appropriate if you expect the file to land within a known window.
   - **Sleep**: polling interval between existence checks, e.g., `60` seconds — Validation will re-check every 60 seconds until either the condition is met or Timeout is reached.
   - **Minimum size** (bytes) — optional; set a sane floor (e.g., `100` bytes) to reject a zero-byte or near-empty file as "not really ready," not just "technically exists."
   - **Child items** — for folder-based datasets, an alternative check confirming the folder contains at least one item, useful when your dataset points at a folder rather than a single named file.
3. Connect `VAL_CheckSourceFileReady` → `CP_CustomersDirty_To_Staging` via a **Success** connector (only proceed to Copy once validation passes).
4. Connect `VAL_CheckSourceFileReady`'s **Failure** path (validation timed out without the condition being met) to your `EX_LogFailure` sub-pipeline from Subtopic 4, so a "file never showed up" scenario gets the same structured logging + Teams alert treatment as any other failure — with a clear, distinguishable error message ("source file not present after 10 minutes") rather than a confusing downstream Copy error.
5. Publish and test both paths: (a) upload the file just before/during the pipeline run and confirm Validation passes and Copy proceeds; (b) run against a path with no file present and confirm Validation correctly times out and routes to your failure-logging/alerting path instead of hanging indefinitely or producing a cryptic Copy-activity error.

### EDGE CASES & gotchas
- **Validation only checks *existence and basic size*, not content correctness.** It will happily pass a file that exists, is non-empty, and is complete garbage (wrong schema, corrupted encoding, wrong delimiter). Validation is a **pre-flight** check, not a **data-quality** check — schema/content validation belongs in a separate step (a Data Flow assert, a Lookup-based row-count sanity check, or a downstream data-quality tool), not inside the Validation activity itself. Don't over-trust "Validation passed" as "the data is good."
- **Validation's polling consumes Integration Runtime time and, for long timeouts, ties up pipeline execution slots** for the whole polling duration — a Validation activity with `Timeout = 6 hours` and `Sleep = 30 seconds` is technically valid but holds a pipeline run "busy" (and, if triggered on a schedule, can cause overlapping runs to queue up) for up to 6 hours doing nothing but polling. For long unpredictable arrival windows, an **event-based trigger** (Storage Event Trigger firing the instant a blob is created) is usually the architecturally better pattern than a long-timeout Validation activity — reserve Validation for shorter, bounded "is it there *yet*" windows layered on top of a schedule trigger, not as a substitute for event-driven triggering.
- **Minimum size is a blunt instrument** — a file that's supposed to have 1 million rows but only has 10 due to an upstream partial export could still be well above your "minimum size" byte threshold and pass Validation cleanly, while being catastrophically wrong. Pair Validation with an actual row-count check (e.g., a Lookup activity with a `COUNT(*)`-style query, or a Get Metadata activity checking `childItems`/`structure`, compared against a historical baseline) for genuinely important pipelines.
- **Get Metadata activity is a close cousin, often confused with Validation** — Get Metadata *retrieves* information (exists, itemName, size, lastModified, childItems, structure, contentMD5, etc.) that you then branch on yourself with an If-Condition activity, giving you more flexibility (e.g., "proceed only if lastModified is within the last 2 hours") than Validation's built-in exists/size/childItems checks alone. Validation is simpler for the common "wait until present" case; Get Metadata + If Condition is more powerful when your precondition logic is more nuanced than Validation's fixed options support.
- **Interview question:** *"Why use a Validation activity instead of just letting the Copy activity fail naturally if the source file isn't there yet?"* Answer: letting Copy fail natively conflates "file not ready yet, please wait/retry" with "file is genuinely missing, this is a real problem" into the same generic error — Validation lets you explicitly model **waiting-for-arrival** as a first-class, bounded, pollable pipeline state with its own clear timeout and error message, separate from actual data-movement failures, which produces far better diagnosability and lets you route each case to different downstream handling (retry later vs. page someone now).

---

## Module Close-Out

### Git / GitHub — export and merge steps
1. In ADF Studio (Git mode), confirm all work is **Published** or, if using pure Git-integration mode, confirm your feature branch reflects the latest saved state (ADF Studio in Git mode auto-commits to your working branch as you save; "Publish" promotes `adf_publish` branch content to the live factory — do this only once you're satisfied testing is complete).
2. Export supporting artifacts into your repo's module folder:
   ```bash
   mkdir -p modules/I6-error-handling-alerting/{pipelines,sql,docs,screenshots}
   ```
   - Copy the Stored Procedure DDL (from Subtopic 4's SQL alternative) into `modules/I6-error-handling-alerting/sql/failure_log_ddl.sql`.
   - If not already captured by ADF's Git-mode factory-resource JSON (under `pipeline/`, `dataset/`, `linkedService/` at repo root per ADF's standard Git folder structure), manually copy the JSON for `PL_I6_RetryDemo`, `PL_I6_LogFailure`, `PL_I6_ValidationDemo` into `modules/I6-error-handling-alerting/pipelines/` for a human-readable module-scoped reference.
   - Add a short `README.md` in `modules/I6-error-handling-alerting/docs/` summarizing what this module built (retry/timeout policy defaults chosen, failure-log table schema, Teams webhook setup steps minus the actual secret, alert rule thresholds).
   - Add screenshots of: the Teams alert card firing, the Azure Monitor alert rule configuration, the control-table status view after a partial failure, into `screenshots/`.
3. Commit and push:
   ```bash
   git add modules/I6-error-handling-alerting/
   git commit -m "I6: add retry/timeout policy, try-catch pattern, failure logging, Teams alerting, Monitor alert rule, partial-failure recovery, validation activity"
   git push origin feature/I6-error-handling-alerting
   ```
4. Open a PR from `feature/I6-error-handling-alerting` into `main`, review the diff yourself (a good habit even solo — catches accidentally-committed secrets before merge), then merge.
5. After merging, delete the local and remote feature branch:
   ```bash
   git checkout main
   git pull origin main
   git branch -d feature/I6-error-handling-alerting
   git push origin --delete feature/I6-error-handling-alerting
   ```

### Cost control — cleanup/pause steps
Since this module used no fixed-hourly-cost resources, cleanup is light, but do this to stay tidy and avoid any accidental drift toward cost:
- **Azure Monitor alert rule(s)**: leave enabled if you plan to keep practicing in this factory (they're near-$0 at this volume) — or **disable** (not delete, so you don't lose the config) via Portal → Monitor → Alerts → Alert rules → toggle **Disable** if you're pausing ADF work for an extended period and don't want to receive alerts about... nothing happening.
- **Action Group**: no action needed — no standing cost.
- **Table Storage `PipelineFailureLog`**: no action needed — pennies-scale storage cost for a handful of test rows; delete rows periodically if you want a clean table for the next module, via Storage Explorer, or just leave them as a learning artifact.
- **Teams Incoming Webhook**: no cost; leave it configured for reuse in later modules (I9's monitoring-dashboard-adjacent work, if your roadmap includes it, will likely reuse this same channel).
- **If you provisioned a Log Analytics workspace** specifically for this module and don't plan to use it again soon: check **Portal → your workspace → Usage and estimated costs** to confirm you're within free tier, and consider setting **Daily cap** to a small value (e.g., 0.5 GB) as a safety net against runaway ingestion from a future module, rather than deleting the workspace outright (you'll likely want it again for later monitoring-focused modules).
- **No SQL DB, no Databricks, no VM, no dedicated pool was created in this module** — confirm via **Portal → `rg-adf-learning` → Overview → resource list** that nothing unexpected is running, as a general end-of-module hygiene check regardless of what the module itself required.

---

## Mastery Check

### Recap — every subtopic covered in Module I6
1. Activity-level retry policy & retry interval (`policy.retry`, `policy.retryIntervalInSeconds`, General tab)
2. Activity timeout settings (`policy.timeout`, `D.HH:MM:SS` format, worst-case duration math)
3. Try-catch pattern using dependency conditions (Success/Failure/Completion/Skipped connectors)
4. Custom failure-logging pipeline (Table Storage + Copy/Web activity pattern, and the Stored-Procedure/Azure-SQL alternative)
5. Web/Logic App activity for Teams/email alerts (Incoming Webhook, MessageCard payload, Logic-App-for-email alternative)
6. Azure Monitor alert rules on pipeline/activity failure (Action Groups, metric alert rules, Log Analytics/KQL alerting as the advanced tier)
7. Rerun failed activities from point of failure (Rerun vs. Rerun-from-failed, idempotency requirement, nested-pipeline caveat)
8. Pipeline design for partial-failure recovery (control-table status tracking, per-item failure logging, scoped retry-only-failed pipeline, batch count limits)
9. Validation activity as a pre-flight check (exists/size/childItems checks, polling timeout/sleep, vs. Get Metadata + If Condition, vs. event-based triggers)

### 20 unseen scenario-based practice questions
*(No answers shown — self-check your reasoning against the WHAT/WHY/EDGE CASES sections above.)*

1. A Copy activity has `retry = 5` and `retryIntervalInSeconds = 120`. It fails every single time due to a genuinely wrong SQL query in its source dataset. How long does the pipeline "waste" before you even see the real error, and what does this tell you about setting retry count based on failure *type* rather than a blanket default?
2. Your Stored Procedure activity has no explicit `policy` block set in the Code view. What retry count and timeout does it default to, and what real risk does that default carry for a long-running procedure?
3. You draw a Failure connector from Activity A to Activity B, and a Success connector from Activity A to Activity C. Activity A fails. What is the execution status of B, C, and the pipeline as a whole?
4. Explain why an activity with a Failure connector leading to a "handled" logging step still causes the overall pipeline run to show red in Monitor, and why this is usually the *correct* behavior rather than a bug to fix.
5. You need to log a failure's error message and the pipeline's Run ID into your custom failure table. Which two dynamic-content expressions do you use, and from where in the pipeline are they valid to reference?
6. Why would you choose Azure Table Storage over Azure SQL DB for a failure log table in a cost-constrained learning environment, and what capability do you give up by choosing Table Storage?
7. A junior engineer hardcodes the Teams webhook URL directly into a Web activity's URL field and publishes to a Git-integrated factory. What's wrong with this, independent of whether the webhook is later rotated?
8. What's the practical difference between a metric alert rule's "Failed pipeline runs metrics" signal and "Failed activity runs metrics" signal, and when would you use each?
9. Your trigger silently stopped firing three days ago due to an unrelated Azure incident — no pipeline run ever started, so no pipeline ever "failed." Would your Subtopic 5 in-pipeline Teams alert have caught this? Would your Subtopic 6 Monitor alert rule have caught this? Why or why not for each?
10. You select "Rerun from failed activity" on a pipeline where activity #12 (a non-idempotent INSERT-only Copy activity) partially wrote 4,000 of 10,000 rows before failing. What's the risk, and how would you redesign activity #12 to make this rerun safe?
11. A pipeline failed because a required source parameter was passed in as an empty string. You click "Rerun from failed activity." What happens, and why doesn't this actually fix anything?
12. Explain, in your own words, why a parent pipeline's "Rerun from failed activity" doesn't resume a failed *child* pipeline (invoked via Execute Pipeline) from the child's own internal point of failure.
13. A parallel ForEach with `batchCount = 10` is iterating over 50 tables. Table #23 fails. What happens to tables #24–50 that were already in flight in other parallel batches, and what does the ForEach/pipeline status show?
14. Design (in words, not code) a control-table column scheme that lets you answer "which of my 50 nightly table loads failed last night, without opening ADF Monitor at all."
15. Why is it risky to update a control table's status to "Succeeded" *before* confirming the corresponding data-write activity has fully and durably completed?
16. A Validation activity is configured with `Timeout = 6 hours`, `Sleep = 30 seconds`, checking for a file that historically arrives at an unpredictable time sometime between midnight and 5 AM. What's the architectural critique of this design, and what alternative trigger pattern would likely be a better fit?
17. A file passes a Validation activity's existence and minimum-size checks but turns out to contain only 12 rows instead of the expected ~50,000. Why didn't Validation catch this, and what activity/pattern would you add to catch it?
18. What's the functional difference between a Validation activity and a Get Metadata activity + If Condition combo, and when would the extra complexity of the latter be justified?
19. You're asked to add SMS alerting to your Action Group "for extra safety" ahead of a big demo. What cost consideration should you raise before agreeing to this, and what's a free alternative that achieves a similar "definitely notice this fast" goal?
20. Walk through, end-to-end, what happens in your I6 build from the moment `CP_CustomersDirty_To_Staging` fails due to a bad file path: which activity fires next, what gets written where, who gets notified, how, and roughly how many seconds/minutes elapse before a human could plausibly know about it via each of the two alerting layers (Subtopic 5 vs. Subtopic 6).

### Practice Target — the pipeline to build
Per your roadmap's stated Practice Target for I6: **20 failure-handling scenarios + 1 pipeline with a full retry/alert/logging pattern.**

Build **one consolidated pipeline**, `PL_I6_ResilientLoad`, that demonstrably includes, in a single coherent flow:
- [ ] A Validation activity pre-flight check on the source file (Subtopic 9), routing its own Failure path into failure-logging.
- [ ] A Copy activity with a deliberately configured, justified (not default) retry policy and timeout (Subtopics 1–2), with worst-case duration calculated and documented in your module README.
- [ ] A Failure connector (Subtopic 3) routing to your reusable `PL_I6_LogFailure` sub-pipeline (Subtopic 4), passing pipeline name, run ID, activity name, and error message.
- [ ] `PL_I6_LogFailure` writing to `PipelineFailureLog` **and** posting a Teams alert (Subtopic 5) in the same run.
- [ ] An Azure Monitor alert rule (Subtopic 6) independently scoped to this factory, verified by deliberately failing a run and confirming the platform-level email arrives separately from the in-pipeline Teams alert.
- [ ] If you extend this to a ForEach over 3+ dummy "tables" (reuse Module I2's control-table pattern): per-item status tracking and a demonstrated partial-failure scenario (Subtopic 8) where 1 of 3 items fails and the other 2 are confirmed unaffected, plus a scoped "retry only failed items" run.
- [ ] A documented demonstration of "Rerun from failed activity" (Subtopic 7) actually recovering a deliberately-failed run without re-touching already-succeeded activities, with a before/after screenshot pair.

Answer all 20 practice questions above in writing (a markdown file in your own words is fine) as your self-check before considering the practice target complete.

### "You are ready for the next module if…" checklist
- [ ] You can explain, without looking anything up, the difference between `retry`, `retryIntervalInSeconds`, and `timeout`, and can calculate worst-case activity duration from all three together.
- [ ] You can draw (on paper or verbally) a Success/Failure/Completion branching pipeline from memory and correctly predict the pipeline-level status for at least 3 different failure scenarios.
- [ ] You have a working, tested failure-logging table with at least 3 real logged rows from deliberate test failures.
- [ ] You have received at least one real Teams (or email) alert triggered automatically by a deliberate pipeline failure — not just configured, but *observed firing*.
- [ ] You have a working Azure Monitor alert rule and can explain why it's not redundant with your in-pipeline alert.
- [ ] You can explain, in an interview-ready sentence, why idempotency matters for both "Rerun from failed activity" and your own partial-failure-recovery control-table pattern.
- [ ] You can explain the difference between Validation and Get Metadata activities and pick correctly between them for a given scenario.
- [ ] Your `rg-adf-learning` resource group contains no unexpected billable resources left running from this module.
- [ ] Your `feature/I6-error-handling-alerting` branch is merged into `main`, and the branch is deleted.

If all boxes are checked, you're ready for **Module I7** on your roadmap.
