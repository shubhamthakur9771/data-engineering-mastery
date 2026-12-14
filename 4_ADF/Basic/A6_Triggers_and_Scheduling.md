# Module A6 — Triggers & Scheduling
**Roadmap position:** Basic track → A6 of A1–A8
**Purpose:** Automate *when* and *how* pipelines run.
**Branch:** `feature/A6-triggers-scheduling`
**Folder:** `/modules/A6-triggers-scheduling/`

> Verification note: The tumbling window, storage event, and custom event trigger mechanics below were cross-checked against current Microsoft Learn documentation (Sept 2026) because trigger UI panes and RBAC requirements have shifted over the last few ADF releases. Nothing about the core trigger model has changed since the last major revision, but a few RBAC/permission details are newer than a typical training cut-off, so I verified them live rather than relying on memory.

---

## 0. START-OF-MODULE CHECKLIST

### 0.1 New Azure resources needed for this module
**None that cost anything new.** A6 reuses `adf-learning-dev`, `stadflearningdev`, and the pipelines you already built in earlier Basic modules (you'll wire triggers onto them). Two things need a one-time **free** setup, not a new resource:

1. **Register the Event Grid resource provider on your subscription** (required for storage event triggers *and* custom event triggers — Data Factory publish will fail with a resource-provider error if you skip this and try to save an event-based trigger):
   - Portal path: `Subscriptions` → select your subscription → left nav `Resource providers` → search `Microsoft.EventGrid` → if status is `NotRegistered`, click **Register**.
   - CLI equivalent:
     ```bash
     az provider register --namespace Microsoft.EventGrid
     az provider show --namespace Microsoft.EventGrid --query registrationState
     ```
   - This is free — registering a resource provider does not create a billable resource by itself. Event Grid itself only bills per-operation when events actually fire, and the free tier covers a very high number of operations/month, so a learning module will not incur cost.

2. **RBAC check for storage event triggers:** the account you're signed into ADF Studio with needs `Microsoft.EventGrid/EventSubscriptions/Write` on `stadflearningdev`. If you're the subscription Owner/Contributor on your own learning subscription (typical for a personal free-tier account), you already have this — no action needed. If you're on a shared/org subscription, ask an admin to grant you `EventGrid EventSubscription Contributor` scoped to the storage account.

No Databricks, no SQL DB, no new Integration Runtime for A6. Triggers are metadata objects inside your existing Data Factory — they don't provision compute themselves.

### 0.2 Git — start of module
```bash
git checkout main
git pull origin main
git checkout -b feature/A6-triggers-scheduling
mkdir -p modules/A6-triggers-scheduling/{pipelines,triggers,linkedServices,datasets,sample-data,screenshots}
```
If you deleted resources after A5 (per your usual cost-control habit), restore what A6 needs from what's in GitHub before you start:
```bash
# From repo root, re-import the ARM template you exported at the end of A5
# (Data Factory -> Author -> ARM Template -> Import template, or via CLI:)
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/A5-<slug>/arm/A5_ARM_template.json \
  --parameters modules/A5-<slug>/arm/A5_ARM_parameters.json
```
If your ADF is already in **Git mode** connected to this repo, you don't need to re-import anything — just checking out the branch and opening ADF Studio will show your factory objects as they were.

### 0.3 Datasets for this module
**Option (a): tiny inline dataset — reason: triggers don't care about data shape or size, they care about *timing and events*, so a large realistic dataset would add nothing but noise.**

Save this as `modules/A6-triggers-scheduling/sample-data/sales_small.csv` and also upload it to ADLS at `raw/A6/sales_small.csv`:

```csv
OrderID,OrderDate,Region,Product,Amount
1001,2026-09-01,East,Widget,120.50
1002,2026-09-01,West,Gadget,89.99
1003,2026-09-02,East,Widget,45.00
1004,2026-09-02,North,Gizmo,210.75
1005,2026-09-03,West,Widget,67.20
```

Upload steps (Portal):
1. Go to storage account `stadflearningdev` → **Containers** → open (or create) container `raw`.
2. Inside `raw`, create folder `A6` (Upload → set "Upload to folder" = `A6`, or use **New folder**).
3. Click **Upload**, browse to `sales_small.csv`, upload.
4. You'll re-upload copies of this file *repeatedly* during the Storage Event Trigger subtopic (that's the whole point — each upload is a "Blob Created" event) — keep the file handy locally.

You'll reuse `PL_CopyBlobToBlob_A6` (a trivial copy pipeline: `raw/A6/*` → `staged/A6/*`) as the pipeline every trigger in this module points at, so the lesson stays focused on trigger mechanics, not pipeline logic. If you don't have a copy pipeline from an earlier module, here's the minimal one:

- Pipeline name: `PL_CopyBlobToSink_A6`
- One **Copy Data** activity, source dataset `DS_Blob_Raw_A6` (binary, folder path parameterized), sink dataset `DS_Blob_Staged_A6`.
- Add pipeline parameters `p_folderPath` (string, default `A6`) and `p_fileName` (string, default empty) — you'll use these in the "Trigger parameters" subtopic to prove that trigger metadata really does flow into the pipeline.

---

## 1. Schedule Trigger

### 1.1 WHAT
A **Schedule Trigger** runs a pipeline on a wall-clock recurrence you define — every N minutes/hours/days/weeks/months, starting at a specific time, optionally ending at a specific time, in a specific time zone, with optional advanced recurrence (specific days of week, specific minutes/hours within a day).

### 1.2 WHY
Most production data loads are calendar-driven, not event-driven: "load yesterday's sales every morning at 6 AM," "refresh the currency-rate table every 4 hours," "run month-end close on the 1st." A schedule trigger is the lightweight, cheap way to express "run this on a clock" without building any state-tracking logic yourself. It's the default choice unless you specifically need window-level guarantees (→ Tumbling Window) or reaction to a file arriving (→ Event Trigger).

### 1.3 WHERE ELSE it applies
- **Azure Logic Apps / Power Automate** have an identical "Recurrence" trigger concept.
- **Azure Functions Timer Trigger** (CRON-based) solves the same problem for code-first workloads.
- **Databricks Jobs** and **Synapse Pipelines** both have a "schedule" trigger type that is conceptually and almost syntactically identical to ADF's (Synapse literally reuses ADF's trigger engine).
- **SQL Server Agent jobs**, **cron** on Linux, **Windows Task Scheduler** — same idea, different platform. Interviewers like to ask "how is this different from cron?" because it tests whether you understand the time-zone and skew-handling differences (see 1.5).

### 1.4 HOW — step by step in ADF Studio
1. Open **ADF Studio** → left nav **Author** (pencil icon) → open pipeline `PL_CopyBlobToSink_A6`.
2. Top pipeline canvas toolbar → **Add trigger** → **New/Edit**.
3. In the **Add Triggers** panel, **Choose trigger** dropdown → **+ New**.
4. **New Trigger** pane opens:
   - **Name**: `TR_Schedule_A6_Daily0600` (following your `TR_` naming convention).
   - **Description**: optional but always fill it in for production habit-building, e.g. "Daily 06:00 IST load of A6 sample sales data."
   - **Type**: select **Schedule**.
   - **Start date**: pick today's date, and a time a few minutes in the future so you can watch it fire live during this lesson.
   - **Time zone**: dropdown — select `(UTC+05:30) Chennai, Kolkata, Mumbai, New Delhi` (or your relevant zone). This field is *per trigger*, not global to the factory — a common misconception.
   - **Recurrence**: `1` **Hour(s)** for the lesson (so you can see multiple fires quickly); in real production you'd typically set `1 Day(s)`.
   - **Advanced recurrence options** (expand it): here you can restrict to specific **minutes** and **hours** of the day, and specific **days of the week/month** — this is how you build "every weekday at 6 AM and 6 PM" without needing multiple triggers.
   - **End date**: leave "No End" for now; in production, always set an End Date on throwaway/temporary schedules or you will forget to disable them (classic gotcha, see 1.5).
5. Click **Next** → you'll see a **Trigger Run Parameters** page (this is where you set values for any pipeline parameters — covered fully in subtopic 7; for now leave blank and click **Next**).
6. Review the JSON preview shown, then **OK**.
7. Back on the pipeline canvas, click **Publish all** (top toolbar) → **Publish**. **Nothing is live until you publish** — this trips up almost every beginner: saving a trigger in the authoring canvas does not activate it.
8. To watch it: left nav **Monitor** (stopwatch icon) → **Trigger runs** tab. After the scheduled time passes, a row appears showing the trigger firing and the pipeline run it kicked off.

### 1.5 EDGE CASES & gotchas
- **Time zone confusion**: the trigger's time zone setting only affects *when it fires*; it does **not** convert any date/time values inside your pipeline logic. If your pipeline reads `utcnow()`, that's still UTC regardless of trigger time zone. Interviewers frequently probe this distinction.
- **Daylight saving**: if you pick a time zone that observes DST (unlike India, but relevant if you ever work with US/EU factories), a schedule set for "2:30 AM" can behave unexpectedly on the two days per year DST changes — Microsoft's docs explicitly call this out as an edge case for `Recurrence` schedules.
- **Un-editable core properties after publish**: once published, you can still edit a schedule trigger's recurrence/time — unlike Tumbling Window triggers (see subtopic 2), Schedule triggers are more forgiving here. But you must **stop** the trigger, edit, republish, then restart it for changes to reliably apply in some ADF Studio versions — always verify in Monitor after editing.
- **No automatic retry of a missed window**: if the scheduled pipeline run fails at 6 AM, the Schedule trigger does **not** retry it — it just waits for the next 6 AM. This is the single biggest reason production teams choose Tumbling Window over Schedule for anything where "every period must be processed, no gaps allowed" (e.g., financial reporting).
- **Forgetting to disable**: schedule triggers left "Started" after you finish a module keep firing (and keep consuming pipeline-run minutes/activity-run costs, small as they are) forever. Always check Monitor → Trigger runs and Manage → Triggers before you walk away.
- **Multiple pipelines under one trigger vs one pipeline under one trigger**: a single Schedule trigger *can* be attached to multiple pipelines (fan-out), which is a common interview question — "does a trigger belong to a pipeline, or the other way around?" Answer: triggers and pipelines are independent objects joined by a reference; the relationship is many-to-many.
- **Concurrency**: if a run is still executing when the next scheduled time arrives, ADF queues the new run rather than skipping it, up to the pipeline's **Concurrency** setting (Pipeline → General tab). If concurrency = 1 and runs pile up, you get a growing backlog — a classic production incident.

---

## 2. Tumbling Window Trigger (window size, delay, self-dependency, retry)

### 2.1 WHAT
A **Tumbling Window Trigger** fires on fixed-size, non-overlapping, contiguous time windows (e.g., every 1 hour, windows `[00:00–01:00)`, `[01:00–02:00)`, …) and — critically — **tracks state per window**. It knows which windows have run, succeeded, failed, or are pending, supports **backfill** (running historical windows between a start date and now), automatic **retry** of failed windows, a **delay** before firing after the window closes, and **dependencies** (including on itself).

### 2.2 WHY
Production systems that process "every hour/day of data, guaranteed, no gaps" cannot tolerate the Schedule trigger's "fire and forget" behavior. If the 3 AM run fails because a source system was mid-deployment, someone must know that window is now in a `Failed` state and either retry manually or rely on an automatic retry policy — a Schedule trigger gives you none of that bookkeeping. Tumbling Window is the ADF-native answer to "exactly-once, gap-free, retryable, backfillable time-series processing," which is why it's the standard for regulated/financial pipelines, watermark-based incremental loads, and multi-stage pipeline chains (bronze→silver→gold) where each stage must wait for the previous window of the *previous stage*, not just "some time has passed."

### 2.3 WHERE ELSE it applies
- The same "tumbling window" concept exists in **stream processing**: Azure Stream Analytics, Spark Structured Streaming, and Kafka Streams all have literal "tumbling window" operators for aggregating event-time data into fixed non-overlapping buckets — same name, same core idea, different execution engine.
- **Databricks Workflows** "for each" + watermark table patterns replicate this manually when people don't use ADF's native tumbling window.
- Financial/telecom billing systems (hourly call-detail-record processing, daily settlement batches) are the textbook real-world use case.

### 2.4 HOW — step by step in ADF Studio
1. **Author** → open `PL_CopyBlobToSink_A6` → **Add trigger** → **New/Edit** → **Choose trigger** → **+ New**.
2. **Name**: `TR_TumblingWindow_A6_Hourly`. **Type**: select **Tumbling window**.
3. **Start date**: set to a time a few minutes in the past (tumbling window triggers process windows *starting from Start Date*, so a past start with `maxConcurrency` lets you immediately see backfilled windows).
4. **Recurrence**: `1` **Hour(s)** — this defines the window size (frequency × interval = window size; here 1 hour).
5. **Delay**: set `00:01:00` (1 minute) for the lesson — this is the wait *after* a window's end time before ADF actually triggers the pipeline, useful in production to allow for late-arriving data or upstream job completion buffer.
6. **Max concurrency**: leave at default (`1` for the lesson, so windows run strictly one-after-another and you can observe sequencing cleanly; production tumbling triggers commonly use `10`–`50` to let independent windows run in parallel).
7. Expand **Advanced** → this is where **Retry policy** and **Dependency** live:
   - **Retry**: set **Retry count** = `2`, and you'll see **Retry interval** (seconds, minimum 30) — set `60`. This means if the pipeline run for a window fails, ADF automatically resubmits the *same* window with the *same* parameters up to 2 more times, 60 seconds apart, with no human intervention.
   - **Self-dependency** (this is the "self-dependency" sub-item explicitly in your roadmap): tick **Self dependency**, set **Offset** = `-01:00:00` (must be negative) and **Size** = `01:00:00`. This makes window *N* wait for window *N−1* of this **same trigger** to finish successfully before it starts — the standard pattern for incremental/watermark loads where each hour's processing must not start until the previous hour's finished (prevents out-of-order processing and race conditions on a shared watermark table).
8. **Next** → **Trigger Run Parameters** page → leave blank for now → **Next** → review JSON → **OK**.
9. **Publish all** → **Publish**.
10. **Monitor** → **Trigger runs**: because Start Date was in the past, you should see multiple windows queue up and fire (this is backfill in action) — watch them execute in order because of the self-dependency and `maxConcurrency=1`.

**Raw JSON equivalent** (what ADF Studio generates under the hood — useful to recognize in code review / Git diffs):
```json
{
  "name": "TR_TumblingWindow_A6_Hourly",
  "properties": {
    "type": "TumblingWindowTrigger",
    "typeProperties": {
      "frequency": "Hour",
      "interval": 1,
      "startTime": "2026-09-09T05:00:00Z",
      "delay": "00:01:00",
      "maxConcurrency": 1,
      "retryPolicy": { "count": 2, "intervalInSeconds": 60 },
      "dependsOn": [
        { "type": "SelfDependencyTumblingWindowTriggerReference", "size": "01:00:00", "offset": "-01:00:00" }
      ]
    },
    "pipeline": { "pipelineReference": { "referenceName": "PL_CopyBlobToSink_A6", "type": "PipelineReference" } }
  }
}
```

### 2.5 EDGE CASES & gotchas
- **Frequency and interval are frozen after publish.** You cannot change window size once the trigger has been published — this restriction exists specifically so that already-processed windows and dependency evaluations stay mathematically consistent. If you need a different window size, you must create a *new* trigger with a new name; this is a very common interview/production gotcha.
- **`WindowStart` / `WindowEnd` system variables**: inside the pipeline, you can reference `@trigger().outputs.windowStartTime` and `@trigger().outputs.windowEndTime` — this is how tumbling-window pipelines typically build their source query filter (e.g., `WHERE OrderDate >= @windowStart AND OrderDate < @windowEnd`) without any external watermark table.
- **"Waiting on dependency" can hang for up to 7 days**: if a trigger has a dependency (including self-dependency) and the depended-on window never completes (stuck, canceled improperly, etc.), the dependent trigger run sits in `Waiting on dependency` state for up to **7 days** before timing out. This has bitten real production teams — always monitor for windows stuck in this state.
- **Self-dependency + `maxConcurrency: 1` bug history**: Microsoft Q&A threads document real production pain where combining self-dependency with `maxConcurrency=1` made re-triggering a manually-failed window unreliable; several teams moved away from self-dependency and relied on `maxConcurrency` alone plus manual rerun discipline. Know this trade-off for interviews: self-dependency guarantees order but complicates manual reruns.
- **Cannot cancel while "Waiting on dependency"**: you must wait for the dependency to resolve (or time out) before you can cancel that specific window run.
- **Retry vs Activity retry vs Pipeline rerun — three different layers**: (1) an individual *activity's* own Retry setting (e.g., Copy Activity retry count) only retries that one activity; (2) the *trigger's* retryPolicy retries the **whole pipeline run** for that window from the start; (3) a manual "Rerun from failed activity" in Monitor reruns only downstream-of-failure activities. Interviewers love asking you to distinguish these three because engineers commonly confuse them.
- **This is a heavyweight, billed-per-fire object** — every window is itself a pipeline run, so an overly small window size (e.g., 1-minute windows) can generate a large number of pipeline runs and Integration Runtime activity-time charges. Always pick the coarsest window size the business actually needs.
- **Backfill is a feature, not a bug — but it surprises beginners**: setting a Start Date in the past means ADF will immediately queue and run every window between then and now once published. If you don't want that, set Start Date to the future, or set the trigger to `Stopped` immediately after creating it and start it manually when ready.

---

## 3. Event-Based Trigger (Storage blob created/deleted)

### 3.1 WHAT
A **Storage Event Trigger** fires a pipeline when a **Blob Created** or **Blob Deleted** event occurs on a specific Storage Account/container (ADLS Gen2 or Blob Storage GPv2), using Azure Event Grid under the hood, with optional path prefix/suffix filtering (covered fully in subtopic 4).

### 3.2 WHY
Batch-on-a-clock (Schedule/Tumbling) assumes you know *when* data will arrive. Real ingestion is frequently arrival-driven instead: a partner SFTPs a file at an unpredictable time, an upstream system exports at the end of *its* job (which finishes at varying times), or a device uploads telemetry irregularly. Waiting for the next scheduled slot after the file lands wastes latency; polling the container yourself (a "GetMetadata + Until loop" pattern) wastes compute and adds complexity. A storage event trigger gives you near-real-time reaction with zero polling cost — Data Factory subscribes to Event Grid, Event Grid pushes the notification, done.

### 3.3 WHERE ELSE it applies
- **Azure Functions Blob Trigger** solves the identical problem for custom code instead of ADF pipelines.
- **Logic Apps "When a blob is added or modified"** connector — same underlying Event Grid mechanism.
- General **event-driven architecture (EDA)** pattern: S3 Event Notifications → Lambda (AWS equivalent), GCS Pub/Sub notifications → Cloud Functions (GCP equivalent). This is a transferable cloud-architecture concept, not an ADF-only trick — worth mentioning in interviews to show breadth.
- **Medallion architecture** bronze-layer ingestion: raw file landing zones are the single most common real-world use of storage event triggers.

### 3.4 HOW — step by step in ADF Studio
1. **Author** → open `PL_CopyBlobToSink_A6` → **Add trigger** → **New/Edit** → **Choose trigger** → **+ New**.
2. **Name**: `TR_StorageEvent_A6_BlobCreated`. **Type**: select **Storage events**.
3. **Azure subscription**: your subscription (from dropdown, or **Enter manually** if it's in a different tenant).
4. **Storage account name**: `stadflearningdev`.
5. **Container name**: `raw` (you can type it or select from the picker — the picker lists existing containers).
6. **Blob path begins with**: `A6/` (this scopes the trigger to only your module's folder — critical in a shared dev factory so you don't fire on every team member's uploads; fully explained in subtopic 4).
7. **Blob path ends with**: `.csv` (again, detailed in subtopic 4).
8. **Event**: tick **Blob created** (leave **Blob deleted** unticked for this exercise — you'll build a second trigger for deletion separately, per the practice exercises).
9. **Ignore empty blobs**: leave ticked (default) — prevents firing on zero-byte placeholder blobs some tools create.
10. Click **Continue** — ADF Studio does a live validation call against the storage account to confirm Event Grid can subscribe; if you skipped the resource-provider registration in section 0.1, **this is exactly where you'll get the error** — go back and register `Microsoft.EventGrid` first.
11. **Next** → **Trigger Run Parameters** page: this is where you'd map the built-in trigger properties `@triggerBody().folderPath` and `@triggerBody().fileName` into your pipeline's `p_folderPath` / `p_fileName` parameters (full walkthrough in subtopic 7 — for this exercise, map them now so you can see it work end-to-end).
12. **Next** → review JSON → **OK** → **Publish all** → **Publish**.
13. **Test it**: upload a new copy of `sales_small.csv` to `raw/A6/` (rename it slightly, e.g. `sales_small_test1.csv`, so it's clearly a "new" blob). Within roughly 30–60 seconds (Event Grid propagation + ADF poll), check **Monitor → Trigger runs** — you should see the trigger fire and kick off `PL_CopyBlobToSink_A6` with the uploaded file's path/name as parameters.

### 3.5 EDGE CASES & gotchas
- **Requires Event Grid resource provider registration on the subscription** — the single most common first-time failure (`"Failed to subscribe to storage event trigger... Microsoft.EventGrid is not registered"`). Covered in 0.1 — if you hit this mid-lesson, register it now and retry publish.
- **Only ADLS Gen2 and Blob Storage GPv2 accounts are supported** — the legacy "Storage (general purpose v1)" account kind cannot be used as an event trigger source; this occasionally trips people using very old sample storage accounts.
- **Resource Manager locks break it**: a `ReadOnly` lock on the storage account blocks both blob creation and deletion visibility for the trigger; a `DoNotDelete` lock blocks only deletion events. If your org locks storage accounts for governance, event triggers can silently misbehave — always check for locks when a "file arrived but nothing fired" ticket comes in.
- **Not recommended as the trigger for Data Flow sink output** — Microsoft's own guidance explicitly advises against using storage event triggers to react to files written by a Mapping Data Flow sink, because Data Flow's Spark-based writers can produce intermediate/temp files that spuriously fire "Blob Created" before the real output is finalized.
- **No special ADF service-principal permission needed on Event Grid itself** — RBAC is only required on the *storage account* (`Microsoft.EventGrid/EventSubscriptions/Write`), a fact interviewers sometimes probe to see if you understand where the permission boundary actually sits.
- **Firing on every blob in a container, not just yours**, is the classic shared-dev-factory mistake — always use prefix filtering (see subtopic 4) the moment more than one person/process writes to a container.
- **Deleting the trigger doesn't always clean up the underlying Event Grid subscription instantly** — if you rapidly create/delete/recreate storage event triggers while experimenting, you can occasionally hit "an event subscription with this name already exists" errors; if that happens, check the storage account's **Events** blade in the portal and manually remove orphaned subscriptions.
- **Latency is "near" real-time, not instant** — typically seconds, but design pipelines assuming tens of seconds of delay, not sub-second.

---

## 4. Event Scope & Prefix/Suffix Filtering

### 4.1 WHAT
**Blob path begins with** (prefix) and **Blob path ends with** (suffix) are the two filter fields on a storage event trigger that scope which blob events actually cause the pipeline to run, and the **scope** is set at the container level (a storage event trigger is always bound to exactly one storage account + one container, optionally narrowed further by these two filters).

### 4.2 WHY
Without filtering, a storage event trigger fires on **every single blob create/delete event in the entire container** — including files other teams/modules/processes drop there, temp files, `.crc` checksum files some tools generate, and folders (folder creation in hierarchical-namespace ADLS Gen2 also emits blob events for the `_$folder$` marker in some tools). In any shared dev/prod environment this causes wasted pipeline runs, false alerts, and hard-to-debug "why did my pipeline run at 3 AM when I didn't upload anything" incidents. Precise prefix/suffix scoping is what makes event-driven ingestion *safe* to use alongside other teams and processes in the same storage account.

### 4.3 WHERE ELSE it applies
- **S3 Event Notifications** support the identical `prefix`/`suffix` filter concept natively.
- **Azure Event Grid system topics in general** (not just storage) support subject-begins-with/ends-with filtering for any event source — this is a general Event Grid filtering capability that storage events happen to expose through the ADF UI.
- Log-shipping and file-watcher patterns in on-prem ETL tools (SSIS "File System Watcher," Informatica file listeners) use the same begins-with/ends-with idea, just implemented differently.

### 4.4 HOW — step by step in ADF Studio
1. Open (or create) the storage event trigger from subtopic 3, **Manage** (toolbox icon) → **Triggers** → click `TR_StorageEvent_A6_BlobCreated` → **Edit**.
2. In the **Blob path begins with** field, the value is matched against the *full path after the container name*. Examples to actually type and test:
   - `A6/` → matches anything inside the `A6` folder, at any depth.
   - `A6/incoming/` → matches only a deeper `incoming` subfolder inside `A6` — build this variant and test it as one of your practice exercises.
   - `A6/sales` → matches `A6/sales_small.csv` **and** `A6/sales_backup.csv` **and** `A6/sales2026/file.csv` — prefix matching is a plain string prefix, not a folder-boundary match; this is a common source of over-matching bugs.
3. In the **Blob path ends with** field:
   - `.csv` → matches any blob ending in `.csv` anywhere in the container (combine with begins-with to scope both directions).
   - `_final.csv` → common production pattern: only react to files a partner has explicitly renamed to signal "upload complete," avoiding partial-file races.
4. Both fields support being used **together** (AND logic) or **independently** — leaving one blank means "no restriction" on that side.
5. Save, **Publish all**, then run your practice exercises: upload files that should and shouldn't match, and confirm in **Monitor → Trigger runs** which ones actually fired the pipeline.

### 4.5 EDGE CASES & gotchas
- **Prefix matching is a raw string prefix, not a path-segment match** — `A6/sales` matches `A6/sales2026_other_report.csv` too. Always terminate folder-scoped prefixes with a trailing `/` (`A6/` not `A6`) unless you deliberately want the looser match.
- **Case sensitivity**: blob path matching is case-sensitive on some storage configurations — if your upload tooling is inconsistent about casing (`A6/` vs `a6/`), events can silently fail to match. Standardize casing in your naming conventions file to avoid this entirely.
- **Folder-creation "events" in ADLS Gen2**: because hierarchical namespace directories are themselves objects, some SDKs/tools emit a blob event for directory creation; a poorly scoped prefix can cause a trigger to fire on a folder being created with no real file inside yet — always pair path filters with sensible pipeline logic that tolerates (or explicitly checks for) an empty/missing file.
- **Event Grid subject format quirk**: under the hood the filter operates on the Event Grid `subject` field, which is the full blob path including container — this matters if you ever inspect raw Event Grid payloads while debugging (e.g., in Event Grid's own portal metrics/dead-letter views) since the "subject" won't look identical to what you typed in the ADF UI (it's prefixed with `/blobServices/default/containers/<container>/blobs/`).
- **You cannot filter on blob *content*, only path** — if you need "only fire when the CSV has a header matching schema X," that's not achievable at the trigger layer; you'd need the trigger to fire broadly and have the pipeline's first activity validate/branch, or route through a Custom Event trigger with a richer custom payload (subtopic 5).
- **Interview angle**: be ready to explain *why* over-broad prefixes are dangerous in a shared environment (wasted runs, false failures, noisy alerting, potential accidental processing of another team's data) — this is as much an architecture/hygiene question as a technical one.

---

## 5. Custom Event Trigger (Event Grid custom topics)

### 5.1 WHAT
A **Custom Event Trigger** fires a pipeline in response to an event published to an **Event Grid custom topic** (not a storage account) — i.e., any application, service, or script you write can publish an arbitrary JSON event to a topic, and ADF subscribes to that topic and reacts, filtered by **Event Type** and optional **Subject begins with / ends with**.

### 5.2 WHY
Storage event triggers only cover "a file arrived/was deleted." Real integration needs are broader: "the upstream ERP system finished its nightly batch," "a message-queue processor emitted a business event," "an external partner's webhook posted a completion signal," "another Data Factory pipeline finished and wants to notify this one" (a common cross-factory orchestration pattern). Custom Event triggers let *any* system become a trigger source for ADF as long as it can publish a JSON payload matching the Event Grid schema to a topic — this is the general-purpose escape hatch when Schedule/Tumbling/Storage-Event don't fit the actual business signal.

### 5.3 WHERE ELSE it applies
- **Cross-Data-Factory orchestration**: Factory A's last pipeline activity publishes a custom event; Factory B's custom event trigger reacts — a well-known pattern for large orgs with multiple factories per domain/team that still need loose coupling instead of a giant monolithic factory.
- **SaaS webhook integration**: many SaaS platforms (or a thin Azure Function relay in front of them) can publish to Event Grid, letting ADF react to e.g. a CRM record update, a support-ticket closure, a CI/CD deployment completion.
- **IoT and telemetry pipelines**: device state-change events published to Event Grid, triggering downstream aggregation pipelines only when a meaningful state (not every telemetry tick) occurs.
- **General Event Grid usage** across Azure (Azure Automation runbooks, Logic Apps, Functions can all subscribe to the same custom topics) — ADF is just one more subscriber type.

### 5.4 HOW — step by step in ADF Studio (plus the one Event Grid resource you must create first)
Custom event triggers are the **one sub-topic in this module that requires creating a new (still free-tier) Azure resource**: an Event Grid **Topic**.

1. **Create the Event Grid Topic** (Portal): search **Event Grid Topics** → **+ Create**.
   - Subscription: your learning subscription.
   - Resource group: `rg-adf-learning`.
   - Name: `egt-adf-learning-a6` (must be globally unique — add a random suffix if taken).
   - Region: same region as `adf-learning-dev`.
   - Pricing: Event Grid Basic tier — pay-per-operation, first 100,000 operations/month free, which a learning module will never exceed. **This does not create an ongoing fixed charge**, only per-event billing beyond the free allotment.
   - **Review + create** → **Create**.
2. Once deployed, open the topic resource → note the **Topic Endpoint** (you'll need it to publish test events) and go to **Access keys** to copy **Key 1** (needed for the publish step below).
3. **In ADF Studio**: **Author** → open `PL_CopyBlobToSink_A6` → **Add trigger** → **New/Edit** → **Choose trigger** → **+ New**.
4. **Name**: `TR_CustomEvent_A6_LoadReady`. **Type**: select **Custom events**.
5. **Azure subscription** and **Topic scope**: select your subscription, then pick `egt-adf-learning-a6` from the topic dropdown (ADF discovers topics you have access to under that subscription).
6. **Subject begins with / ends with**: leave blank for this first exercise (optional filters, same mechanic as subtopic 4 but applied to the custom `subject` field you control).
7. **Event Type**: click **+ New**, type `A6.LoadReady` (this is an arbitrary string *you* define — it must exactly match the `eventType` field of events you later publish, case-insensitive matching per Microsoft's docs) → add it to the list. The list uses **OR** logic if you add multiple event types.
8. **Next** → map trigger run parameters if desired → **Next** → review JSON → **OK** → **Publish all** → **Publish**.
9. **Publish a test event** to prove it end-to-end. From your local machine (bash/PowerShell with `curl`), POST to the topic endpoint using the Event Grid schema your docs require:
   ```bash
   curl -X POST "https://egt-adf-learning-a6.<region>-1.eventgrid.azure.net/api/events" \
     -H "aeg-sas-key: <YOUR_TOPIC_KEY>" \
     -H "Content-Type: application/json" \
     -d '[{
           "id": "a6-test-001",
           "eventType": "A6.LoadReady",
           "subject": "manual-test/a6",
           "eventTime": "2026-09-09T10:00:00Z",
           "data": { "note": "manual custom event test for module A6" },
           "dataVersion": "1.0"
         }]'
   ```
10. Within roughly 30–60 seconds, check **Monitor → Trigger runs** — you should see `TR_CustomEvent_A6_LoadReady` fire.

### 5.5 EDGE CASES & gotchas
- **Data Factory does not create the topic for you** (unlike storage events, where ADF wires up the Event Grid subscription on your existing storage account automatically) — you must provision and manage the topic yourself, which is the biggest structural difference from subtopic 3 and a common interview distinction question.
- **Payload must match the Event Grid event schema exactly**: `topic`, `subject`, `id`, `eventType`, `eventTime`, `data`, `dataVersion` — missing any required field causes a publish failure at the Event Grid layer (you'll see this as an HTTP error from `curl`/your publisher, before ADF is ever involved).
- **Subscription must be registered with the Event Grid resource provider** (same requirement as storage events — already handled in section 0.1) **and** you need the `Microsoft.EventGrid/eventSubscriptions/*` action, part of the built-in **EventGrid EventSubscription Contributor** role, to create/modify the trigger.
- **`eventType` matching is case-insensitive** but should still be treated as an exact string contract between publishers and ADF — a typo (`A6.Loadready` vs `A6.LoadReady`) is a silent-failure class of bug: no error, the trigger just never fires, because nothing failed, nothing simply matched.
- **Cost discipline**: delete the Event Grid Topic in the End-of-Module cleanup step if you're not continuing to Intermediate modules soon — while inexpensive, it's still a standing resource, unlike the trigger object itself which is free metadata inside ADF.
- **Cross-factory orchestration risk**: if you build the "Factory A notifies Factory B" pattern in real production, remember there's no built-in guaranteed-delivery/ordering contract beyond what Event Grid itself provides (at-least-once delivery, no ordering guarantee across events) — pipelines reacting to custom events should be idempotent.

---

## 6. Manual / On-Demand Trigger Execution

### 6.1 WHAT
Running a pipeline immediately, right now, without any trigger object at all — via **Debug** (ad-hoc, unpublished-safe test run) or **Trigger now** (a real, published-object-backed manual execution that appears in Monitor exactly like any other trigger run, using trigger type `Manual`).

### 6.2 WHY
Not everything should run on a schedule or wait for an event. You need on-demand execution for: initial backfills, one-off reprocessing after a bug fix, manual re-runs after investigating a failure, ad-hoc testing during development, and giving a non-developer operator a "Run Now" button (often wired through Azure Automation, a Logic App, or a simple portal click) for business processes that are human-initiated rather than time- or event-driven.

### 6.3 WHERE ELSE it applies
- **Every** orchestration tool has this concept: Databricks "Run now," Jenkins "Build Now," GitHub Actions `workflow_dispatch`, Airflow's manual DAG trigger. It's a universal orchestration primitive, always worth naming as such in interviews to show you understand the pattern beyond just ADF's specific button.

### 6.4 HOW — step by step in ADF Studio
**Debug (development-time, doesn't require publish, doesn't appear as a "trigger" in Monitor's Trigger Runs tab — appears under Pipeline runs with a "Debug" label):**
1. **Author** → open `PL_CopyBlobToSink_A6`.
2. Top toolbar → **Debug** (or **Debug** dropdown → **Debug Until** if you want to run only up to a specific activity while building).
3. If the pipeline has parameters, a **Debug** side panel prompts for values before running (or uses defaults if you set any). Provide `p_folderPath = A6`, `p_fileName` = blank.
4. Watch the run live in the bottom **Output** pane on the canvas — this is the fastest development feedback loop and doesn't require publishing anything.

**Trigger now (production-style manual run of a published pipeline):**
1. Ensure `PL_CopyBlobToSink_A6` is **published** (Debug does not require publish; Trigger now conceptually can run unpublished factory objects too from Studio, but production operators normally only have access to the published/live factory, so build the habit of publishing first).
2. **Author** → open the pipeline → top toolbar → **Add trigger** → **Trigger now**.
3. If the pipeline has parameters, a panel prompts you to supply values → **OK**.
4. Go to **Monitor → Pipeline runs** — you'll see this run listed with **Triggered by** = `Manual trigger`.

### 6.5 EDGE CASES & gotchas
- **Debug runs use the Debug session's own compute context and do not always perfectly reflect published-trigger behavior** — e.g., certain Integration Runtime cold-start timings differ, and Debug runs against Data Flow activities spin up a temporary Data Flow debug cluster that behaves slightly differently from a triggered run's transient cluster. Always validate final behavior with a real **Trigger now** or scheduled run before considering a pipeline production-ready.
- **Debug runs are *not* fully invisible** — they do appear in **Monitor → Pipeline runs** (filter by "Debug" run type), which is useful for troubleshooting but also means Debug runs still consume Integration Runtime compute/activity time and should be included in cost thinking, not treated as free.
- **"Trigger now" is still logged as trigger type `Manual`, distinct from `Schedule`/`TumblingWindow`/`Storage`/`CustomEvent`** — a useful filter in Monitor when auditing why a pipeline ran (e.g., proving to a stakeholder that a specific run was human-initiated, not an unexpected automatic fire).
- **No retry/backfill semantics** — a manual run is a one-shot execution; if it fails, nothing automatically retries it (same limitation as Schedule triggers, by design, since there's no "window" concept for a manual run).
- **Permission model**: in a real production factory with RBAC-restricted roles, "who can click Trigger now" is itself a governance decision — Data Factory Contributor-level roles can trigger runs; more restricted custom RBAC roles can be built to allow only monitoring, not execution — a good point to raise if asked about production access control.

---

## 7. Trigger Parameters and Passing Values to Pipelines

### 7.1 WHAT
The mechanism by which a trigger passes data into a pipeline's declared **parameters** at run time, via the **Trigger Run Parameters** page you saw in every trigger-creation flow above, using the expression `@trigger().outputs...` (or the shorthand `@triggerBody()...` for storage/custom event triggers) inside pipeline parameter value fields.

### 7.2 WHY
A pipeline built with hard-coded folder paths or file names only works for one file, forever. Real pipelines are reusable templates — the *trigger* decides which specific window, file, or event context applies at that moment, and hands that context to the pipeline as parameters. This is what makes one generic `PL_CopyBlobToSink_A6` pipeline usable by a schedule trigger (which might pass yesterday's date), a tumbling window trigger (which passes `windowStartTime`/`windowEndTime`), and a storage event trigger (which passes the exact file path that arrived) — all without three separate pipelines.

### 7.3 WHERE ELSE it applies
- **Databricks Job parameters / widget values** injected by a Databricks trigger/schedule — conceptually identical "orchestrator hands the job runtime context" pattern.
- **CI/CD pipeline variables** (GitHub Actions `github.event.*` context, Azure DevOps pipeline trigger variables) — the trigger event's metadata flowing into the job is a universal orchestration pattern, not ADF-specific.
- Downstream, this is also exactly how **Execute Pipeline activity** passes parameters from a parent to a child pipeline — same mental model, different origin (a trigger vs. another pipeline).

### 7.4 HOW — step by step in ADF Studio
1. First, your pipeline must **declare** parameters to receive values. Open `PL_CopyBlobToSink_A6` → click empty canvas → bottom panel → **Parameters** tab → confirm/add `p_folderPath` (String) and `p_fileName` (String).
2. Open (or create/edit) any trigger → after configuring the type-specific settings, click **Next** to reach the **Trigger Run Parameters** page — this page lists every parameter your pipeline declared, with an input box next to each.
3. **For a Schedule or Tumbling Window trigger**, useful expressions to type into the value box (click the box, then the small expression `fx` icon, or just type `@` to enter expression mode):
   - `@formatDateTime(trigger().scheduledTime, 'yyyy-MM-dd')` — passes the scheduled fire date as a string, common for date-partitioned folder paths.
   - For Tumbling Window specifically: `@trigger().outputs.windowStartTime` and `@trigger().outputs.windowEndTime` are the two most-used built-ins, letting the pipeline filter source data to exactly that window.
4. **For a Storage Event trigger**, ADF exposes special built-in properties via `@triggerBody()`:
   - `@triggerBody().folderPath` — the folder path of the blob that fired the event.
   - `@triggerBody().fileName` — the file name.
   - Map `p_folderPath` = `@triggerBody().folderPath` and `p_fileName` = `@triggerBody().fileName` — this is exactly what you configured in step 3.11 of the Storage Event Trigger walkthrough (subtopic 3) and is the single most common real-world use of trigger parameters.
5. **For a Custom Event trigger**, ADF exposes:
   - `@triggerBody().subject`, `@triggerBody().data`, `@triggerBody().eventType` — letting your custom event's `data` object (whatever JSON you published) flow straight into pipeline parameters, e.g. `@triggerBody().data.note` for the test event you published in subtopic 5.
6. Click **Next**, review, **OK**, **Publish all**.
7. **Verify it actually worked**: after a run, go to **Monitor → Pipeline runs**, click the specific run, open the **Parameters** tab in the run details pane — you'll see the resolved (actual) values that were passed in, not just the expression text. This is your primary debugging tool whenever "the pipeline ran but processed the wrong file" tickets come in.

### 7.5 EDGE CASES & gotchas
- **`@trigger()` vs `@triggerBody()`**: `@trigger()` gives you the full trigger metadata object (varies significantly by trigger type — Tumbling Window exposes `.outputs.windowStartTime`; Schedule exposes `.scheduledTime`); `@triggerBody()` is specifically the shorthand for the event **body** payload (used by Storage Event and Custom Event triggers). Using the wrong one for a given trigger type is one of the most common ADF beginner errors and a favorite "spot the bug" interview question.
- **If the pipeline parameter has no mapped value and no default, the pipeline run fails immediately** at validation with a clear "parameter X was not provided" error — always give pipeline parameters sensible **default values** in the pipeline's own Parameters tab as a safety net for manual/Debug runs where you might forget to supply one.
- **Trigger Run Parameters are evaluated at trigger *definition* time for the *expression*, but the expression itself is evaluated at *run* time** — i.e., you write `@triggerBody().fileName` once when authoring the trigger, and ADF re-evaluates that expression fresh on every single fire; it is not baked to a static value at publish time. This distinction matters for understanding why the same trigger can pass different values on different runs.
- **Case-sensitivity and exact property names matter** — `@triggerBody().folderPath` is correct; typos like `folderpath` (wrong case) fail silently in some expression contexts or throw an evaluation error — always test with a real fired event, not just Debug, since Debug runs don't have real trigger context to draw from (see next point).
- **Debug runs cannot supply real trigger-derived values** — since Debug isn't backed by an actual trigger, `@trigger()`/`@triggerBody()` expressions have no real data to resolve during a Debug run; Studio will prompt you to manually type placeholder values for testing instead. Don't be confused when Debug "works differently" from a live trigger fire — this is expected, not a bug.
- **Parameter values are visible in Monitor, including anything sensitive** — never pass secrets (connection strings, keys) as trigger parameters; use Key Vault-backed Linked Service authentication instead. This is both a security gotcha and a common interview trap ("can trigger parameters carry a password safely?" — no).

---

## 8. Trigger Activation & Deactivation

### 8.1 WHAT
Every trigger has a **runtime state**: `Started` (active, will fire) or `Stopped` (exists, published, but will not fire). You control this via **Start**/**Stop** actions in ADF Studio's **Manage** hub, independent of editing or deleting the trigger definition itself.

### 8.2 WHY
You frequently need a trigger to exist (its configuration preserved, versioned in Git, ready to go) without actively running — during initial development and testing, during planned maintenance windows on the source or sink system, when temporarily pausing a cost-incurring downstream process, or when doing a controlled cutover between an old and new version of a pipeline. Deleting and recreating triggers every time you need a pause is wasteful and risks losing configuration; Start/Stop is the correct lightweight lever.

### 8.3 WHERE ELSE it applies
- Nearly identical to **enabling/disabling a scheduled task** in Windows Task Scheduler, **pausing a cron job**, or **disabling a GitHub Actions workflow** without deleting the `.yml` file — a universal "keep the definition, pause the execution" pattern across automation tooling.
- **Logic Apps** has an identical Enable/Disable toggle at the workflow level.

### 8.4 HOW — step by step in ADF Studio
1. Left nav → **Manage** (toolbox icon) → **Author** section → **Triggers**.
2. You'll see a list of all triggers in the factory with a **Status** column showing `Started` or `Stopped`.
3. To stop: select the trigger's row checkbox (or open it) → click **Deactivate** (or the three-dot `...` menu → **Deactivate**) → confirm.
4. To start: same location → select → **Activate** → confirm.
5. **Important nuance**: a newly created trigger, right after first publish, is typically created in `Stopped` state by default in some flows (specifically if you didn't explicitly start it during the wizard) — always check the **Manage → Triggers** status column after publishing a brand-new trigger; "I published it but it never fired" is almost always a `Stopped`-state issue.
6. From the pipeline **Author** canvas, you can also right-click a trigger under **Add trigger** and use **Activate**/**Deactivate** directly without navigating to Manage.

### 8.5 EDGE CASES & gotchas
- **Stopping a Tumbling Window trigger does not clear its window state** — when you restart it, it resumes exactly where it left off (including any backlog of unprocessed past windows), which can cause a burst of catch-up runs you might not expect. If you truly want to "reset," you generally need a new trigger name (window state is tied to the trigger's identity).
- **Editing most trigger properties requires stopping first** — ADF Studio will often force you to Deactivate before it allows certain edits (especially for Tumbling Window's dependency/retry settings), then you must reactivate afterward. Forgetting the reactivate step is the single most common "why did my trigger stop working after I changed one setting" support ticket.
- **A `Stopped` trigger still shows up in ARM template exports and Git** — stopping is a runtime state change, not a deletion, so your source-controlled trigger JSON does not automatically reflect `Stopped`/`Started` status by default unless you explicitly manage `runtimeState` in the JSON — be aware that redeploying from an ARM template can re-activate a trigger you'd manually stopped, depending on how the template parameterizes `runtimeState`.
- **Cost discipline reminder**: this is your primary end-of-module lever (see section 10) — Deactivate every trigger you built in this lesson once you're done practicing, rather than deleting them, so you keep the artifacts for your portfolio/Git history while incurring zero further runs.

---

## 9. Multiple Triggers per Pipeline

### 9.1 WHAT
A single pipeline can have **more than one trigger** attached to it simultaneously — e.g., the same pipeline can be run by a daily Schedule trigger **and** a Storage Event trigger **and** be available for Manual "Trigger now" — all independently, all logged distinctly in Monitor by trigger name and type.

### 9.2 WHY
Real pipelines often need multiple entry points: "run automatically every night, but also let a file arriving early trigger an immediate run, and let an operator force a run on demand for troubleshooting." Building three separate near-duplicate pipelines just to have three different triggering mechanisms is a maintainability anti-pattern — ADF's trigger-to-pipeline relationship is intentionally many-to-many (also many-to-one: one trigger can drive multiple pipelines, as noted back in subtopic 1) precisely to avoid that duplication.

### 9.3 WHERE ELSE it applies
- Databricks Jobs can have multiple job triggers (schedule + file arrival + manual) pointed at the same job definition — same underlying flexibility.
- Kubernetes CronJobs paired with manually-invoked Jobs referencing the same container image/config is the closest infra-level analogy: one "unit of work" definition, multiple invocation paths.

### 9.4 HOW — step by step in ADF Studio
1. **Author** → open `PL_CopyBlobToSink_A6` → **Add trigger** → **New/Edit**.
2. In the **Choose trigger** dropdown, you can select **multiple existing triggers** at once (it's a multi-select list, not single-select) — tick both `TR_Schedule_A6_Daily0600` and `TR_StorageEvent_A6_BlobCreated`.
3. Click through **Next** for each trigger's own Trigger Run Parameters page (each trigger keeps its *own independent* parameter mapping — they don't share one mapping).
4. **OK** → **Publish all** → **Publish**.
5. Confirm in **Manage → Triggers**: both triggers now show this pipeline referenced, and in the pipeline canvas's **Add trigger → New/Edit** panel, both appear checked.
6. Test both paths independently (wait for the schedule, and separately upload a test file) and confirm in **Monitor → Trigger runs** that you get two distinct trigger-run rows, each correctly attributed to its own trigger name, both pointing at pipeline runs of the same `PL_CopyBlobToSink_A6`.

### 9.5 EDGE CASES & gotchas
- **Each trigger's parameter mapping is independent** — if your Schedule trigger and your Storage Event trigger both feed `p_folderPath`, they can (and usually should) map completely different expressions, since a schedule fire has no real file context while a storage event does. Don't assume "set it once, applies everywhere."
- **Pipeline-level Concurrency setting is shared across all triggers** — if trigger A and trigger B both fire around the same time and the pipeline's Concurrency = 1, one of them queues behind the other regardless of which trigger caused it; concurrency is a pipeline-scoped setting, not a per-trigger setting. This is a frequent point of confusion and a good interview question to be ready for.
- **Monitor filtering becomes essential** — with multiple triggers on one pipeline, the **Monitor → Pipeline runs** list mixes runs from all of them; always use the **Triggered by** filter/column to disambiguate which trigger caused which run when debugging.
- **Naming discipline matters more here than anywhere else in the module** — this is exactly why your conventions file's `TR_` prefix plus a descriptive suffix (`TR_Schedule_...` vs `TR_StorageEvent_...`) exists: once a pipeline has 3+ triggers, ambiguous names make Monitor unreadable.
- **Deleting a pipeline does not automatically clean up its triggers** — orphaned triggers referencing a deleted pipeline will fail to publish/fire; always deactivate and delete triggers *before* deleting the pipeline they point to (a good general Basic-track habit to build now, before Intermediate modules add more complex dependency graphs).

---

## 10. Trigger Dependency / Chaining Patterns

### 10.1 WHAT
Building **multi-step automation chains** where one unit of work's completion causes the next to begin — in ADF this is achieved through a combination of: (a) native **Tumbling Window trigger dependency** (trigger B depends on trigger A's *same or related* window, not just self-dependency — cross-trigger dependency, an extension of subtopic 2's self-dependency), (b) the **Execute Pipeline activity** for in-pipeline orchestration (calling a child pipeline directly, no trigger involved), and (c) **custom event chaining** (pipeline A's completion publishes a custom event that pipeline B's Custom Event trigger reacts to — the pattern introduced in subtopic 5's "where else it applies").

### 10.2 WHY
Production data platforms are rarely one pipeline — they're a **DAG of stages** (bronze ingest → silver clean/conform → gold aggregate → downstream export), and each stage typically must not start until the *correct* upstream data for that time window is fully and successfully available. Understanding which chaining mechanism fits which situation (tight, same-factory, time-aligned chains vs. loose, cross-factory, event-driven chains) is exactly the skill your roadmap's "What I Must Be Able To Do" line for this module calls out: *"wire up a tumbling-window chain."*

### 10.3 WHERE ELSE it applies
- This is the **exact same problem** solved by Apache Airflow DAG dependencies (`task_a >> task_b`), dbt's `ref()`-based model dependency graph, and Databricks Workflow task dependencies — every orchestration tool eventually needs a "don't start until upstream finished" primitive; ADF's tumbling-window dependency and Execute Pipeline activity are its two native answers.
- **Medallion architecture** is the textbook applied example: silver-layer tumbling window triggers commonly depend on the corresponding bronze-layer window trigger.

### 10.4 HOW — step by step: build a 2-stage chained tumbling window pipeline in ADF Studio
This is your **required hands-on chain artifact** for this module (also listed again in section 11's Practice Target).

1. **Create a second pipeline** to represent "stage 2": `PL_AggregateStaged_A6` (a simple Copy or Data Flow that reads from `staged/A6/` and writes to `curated/A6/` — reuse the same minimal Copy Activity pattern as `PL_CopyBlobToSink_A6` if you want to keep this exercise fast; the point is the trigger wiring, not pipeline complexity).
2. Build **Tumbling Window Trigger A** (stage 1, "bronze→silver"): `TR_TumblingWindow_A6_Stage1_BronzeToSilver`, attached to `PL_CopyBlobToSink_A6`, 1-hour windows, same settings pattern as subtopic 2 (**without** self-dependency this time — keep it simple for the chain exercise). Publish and confirm it's `Started`.
3. Build **Tumbling Window Trigger B** (stage 2, "silver→gold"): `TR_TumblingWindow_A6_Stage2_SilverToGold`, attached to `PL_AggregateStaged_A6`, also 1-hour windows.
4. In Trigger B's **Advanced** section, instead of (or in addition to) self-dependency, add a **Trigger dependency**: **Type** = `TumblingWindowTriggerDependencyReference`, **Reference trigger** = `TR_TumblingWindow_A6_Stage1_BronzeToSilver`, **Offset** = `00:00:00` (same window as stage 1's corresponding window; use a negative offset if stage 2 should depend on an *earlier* window of stage 1 instead of the aligned one), **Size** = leave default (matches the size of the *child* trigger unless overridden).
5. **Publish all** → both triggers `Started`.
6. **Observe the chain in Monitor**: watch Stage 1 windows fire and complete; Stage 2's corresponding windows should sit in `Waiting on dependency` until the matching Stage 1 window succeeds, then fire automatically — this is the live proof that the chain works, and the artifact you'll screenshot for your `screenshots/` folder and README.

**Alternative chaining pattern worth building as a comparison exercise (Execute Pipeline, no separate triggers at all):**
- In `PL_CopyBlobToSink_A6`, add an **Execute Pipeline** activity at the end, referencing `PL_AggregateStaged_A6`, with **Wait on completion** ticked. Now a *single* trigger on `PL_CopyBlobToSink_A6` drives both stages sequentially, in-pipeline, with no separate trigger objects or window-dependency complexity at all. This is the right choice when stage 2 doesn't need its *own* independent schedule/backfill/retry semantics — just "run right after stage 1, same execution."

### 10.5 EDGE CASES & gotchas
- **Trigger dependency vs. self-dependency are the same underlying `dependsOn` mechanism, different reference type** — `TumblingWindowTriggerDependencyReference` (cross-trigger) vs `SelfDependencyTumblingWindowTriggerReference` (subtopic 2) — a trigger can have **both** simultaneously (depend on its own prior window *and* on another trigger's window), which is exactly the real-world bronze→silver→gold multi-stage-with-ordering pattern.
- **Window size mismatches are a common design bug**: if Stage 1 runs hourly and Stage 2 is set to daily, the dependency's `offset`/`size` math must correctly span "all of Stage 1's windows that make up one Stage 2 window" — getting this wrong causes Stage 2 to either fire too early (before all needed Stage 1 windows finished) or never resolve. Always sanity-check window-size alignment before publishing a cross-trigger dependency in production.
- **7-day dependency timeout applies here too** (same as self-dependency, subtopic 2) — if Stage 1 never completes a window, Stage 2's dependent window waits up to 7 days before timing out; monitor for stuck chains, especially right after you first build this pattern while still learning.
- **Execute Pipeline chaining vs. trigger-dependency chaining is a real architecture decision, not just a syntax choice** — Execute Pipeline gives you tight coupling, simpler monitoring (one pipeline run tree), and immediate execution, but no independent retry/backfill semantics per stage; trigger dependency gives you loose coupling, independent per-stage retry/backfill/monitoring, but more moving parts and the 7-day-hang risk. Be ready to argue both sides — this is a very common senior-leaning interview question ("how would you chain a 3-stage medallion pipeline, and why?").
- **Cross-factory chaining (Custom Event pattern from subtopic 5) has no ordering guarantee** — if you ever build "Factory A's pipeline finishes → publishes custom event → Factory B's custom event trigger fires," remember Event Grid is at-least-once, no-ordering delivery; Factory B's pipeline must be idempotent and should not assume events arrive in the order Factory A published them if multiple events could be in flight.

---

## 11. Git — end of module

Export and commit everything you built:

```bash
# From ADF Studio, if NOT already in Git-mode publish:
#   Author -> ARM Template (toolbar) -> Export ARM Template -> download zip
#   Unzip into modules/A6-triggers-scheduling/arm/

git add modules/A6-triggers-scheduling/
git status   # confirm: pipelines/, triggers/, arm/, sample-data/, screenshots/, README.md

git commit -m "A6: Triggers & Scheduling - schedule, tumbling window (incl. self-dependency + retry), storage event, custom event triggers, trigger parameters, multi-trigger and cross-trigger chaining exercises"

git push origin feature/A6-triggers-scheduling
```

Open a PR: `feature/A6-triggers-scheduling` → `main`, title `A6: Triggers & Scheduling`, description listing the 10 subtopics covered (paste the recap list from section 13 below). Merge once you've self-reviewed against the Mastery Check checklist (section 14).

Write/update `modules/A6-triggers-scheduling/README.md` with: a one-paragraph module summary, the list of triggers you built and their names, the two chaining artifacts (tumbling-window-dependency chain and Execute Pipeline chain), and any screenshots of Monitor showing successful fires.

---

## 12. Cleanup / Pause Steps (do this before you stop working)

1. **Manage → Triggers**: select every trigger you created this module (`TR_Schedule_A6_Daily0600`, `TR_TumblingWindow_A6_Hourly`, `TR_StorageEvent_A6_BlobCreated`, `TR_CustomEvent_A6_LoadReady`, `TR_TumblingWindow_A6_Stage1_BronzeToSilver`, `TR_TumblingWindow_A6_Stage2_SilverToGold`) → **Deactivate** each one. Confirm the **Status** column shows `Stopped` for all of them before you close the browser.
2. **Delete test blobs** you uploaded for the event-trigger exercises from `raw/A6/` if you don't need them for review (optional — storage cost here is negligible, but it's good hygiene and keeps your container clean for A7).
3. **Delete the Event Grid Topic** created in subtopic 5 if you're not continuing to Intermediate modules within the next day or two: Portal → `egt-adf-learning-a6` → **Delete**. (It costs effectively nothing at this scale, but deleting anything you're not actively using is the right default habit — consistent with your conventions file's cost-control section.)
4. Confirm `adf-learning-dev` itself, `stadflearningdev`, and `rg-adf-learning` stay — you need them for every future module; only the *triggers* and (optionally) the Event Grid topic are module-specific enough to pause/remove.
5. Double-check the Azure Portal **Cost Management + Billing → Cost analysis** for `rg-adf-learning`, filtered to today, to confirm nothing unexpected is accruing — a 30-second habit worth building now, before modules get more resource-heavy from I4 onward (Databricks, dedicated SQL pools, etc.).

---

## 13. Recap — every subtopic covered in A6

- [x] Schedule trigger (recurrence, start/end time, time zone)
- [x] Tumbling window trigger (window size, delay, self-dependency, retry)
- [x] Event-based trigger (Storage blob created/deleted)
- [x] Event scope & prefix/suffix filtering
- [x] Custom event trigger (Event Grid custom topics)
- [x] Manual / on-demand trigger execution
- [x] Trigger parameters and passing values to pipelines
- [x] Trigger activation & deactivation
- [x] Multiple triggers per pipeline
- [x] Trigger dependency / chaining patterns

Self-check: if any of the above doesn't feel solid, re-read that subtopic's HOW + EDGE CASES sections before moving to A7 — don't just skim the checkbox.

---

## 14. Practice Questions (20–25, unseen scenarios, no answers shown)

Work through all of these as design/troubleshooting exercises — for each, decide the trigger type(s) and specific settings you'd use, or diagnose what's wrong.

1. A retailer wants nightly sales data loaded at 2 AM IST, every day, forever, with no strict guarantee needed that a missed night gets auto-retried (ops will manually rerun if it fails). Which trigger type, and what specific settings?
2. A finance team needs hourly settlement files processed with a hard guarantee that every hour is processed exactly once, in order, and any failure is retried automatically twice before paging on-call. Design the trigger.
3. A partner SFTPs a file to `raw/partnerX/` at an unpredictable time each day, sometime between 1 AM and 5 AM. What trigger, and what filter values, avoid reacting to any other folder in the same container?
4. Your storage event trigger for `raw/partnerX/` is also firing when files land in `raw/partnerX_backup/`. What's the bug, and how do you fix it?
5. You need a pipeline to run both on a nightly schedule *and* be forceable by an operator during a P1 incident without waiting for the schedule. What do you configure?
6. A tumbling window trigger with self-dependency (offset `-01:00:00`) has a window stuck in `Waiting on dependency` for 3 days because an upstream credential expired 3 days ago. What state is it in, and what's the maximum time before it stops waiting?
7. You published a new Tumbling Window trigger with a 1-hour window size, ran it for a week, then decided you actually need 4-hour windows. What must you do?
8. Design a bronze→silver→gold 3-stage chain where each stage needs independent retry/backfill history per stage. Which mechanism do you use to connect stage boundaries?
9. Now design the same 3-stage chain but where independent retry/backfill per stage is *not* needed — you just want simple sequential execution. Which mechanism, and why is it simpler operationally?
10. An external non-Azure application needs to notify ADF the moment a business event occurs (not a file, not a schedule). Outline the full setup from scratch, including the one resource you must create before touching ADF Studio.
11. Your custom event trigger never fires even though your publisher script gets a `200 OK` from Event Grid. List three possible causes tied to what you learned in subtopic 5.
12. A colleague set a Schedule trigger's End Date to "No End" on a temporary test trigger eight months ago and forgot about it. What's the operational risk, and how would you find all such "orphaned" active triggers in a factory today?
13. You need to pass yesterday's date (not today's) into a pipeline parameter from a daily Schedule trigger that fires at 1 AM. Write the expression concept (not exact syntax memorization — explain what function and adjustment you'd use).
14. A storage event trigger's pipeline is receiving the wrong file name — always the *previous* file, one run behind. What two things would you check first, given what subtopic 7 taught about `@triggerBody()`?
15. Explain the difference between a Copy Activity's own retry setting, a Tumbling Window trigger's retryPolicy, and a manual "rerun from failed activity" in Monitor — in terms of *what actually gets re-executed* in each case.
16. You have one pipeline with three triggers attached (Schedule, Storage Event, Manual-capable). Concurrency is set to 1 on the pipeline. Schedule fires at 6:00:00 and a Storage Event fires at 6:00:05 while the 6:00:00 run is still executing. What happens to the second run?
17. Design a Tumbling Window trigger scenario where you deliberately want a Start Date in the past to trigger backfill — describe a real business situation where that's the *correct* choice, and one where it would be a costly mistake.
18. A production incident: an operator accidentally deleted a pipeline that still had two active triggers pointing at it. What's the correct remediation sequence, and what should have been done *before* deleting the pipeline to avoid this?
19. You're asked whether a storage event trigger can filter based on the contents of the file (e.g., only fire if a specific column has a specific value). What's the accurate answer, and what alternative approach would you propose instead?
20. Explain, in interview-answer form, why a Tumbling Window trigger is described as "heavier" than a Schedule trigger, listing at least three concrete capability differences.
21. A Custom Event trigger's Event Type filter is set to `Order.Shipped`, but the publishing application sends `eventType: "order.shipped"` (lowercase). Will the trigger fire? Justify your answer using what subtopic 5 stated about matching behavior.
22. You need Stage 2 of a chain to depend on the *previous* window of Stage 1 (not the aligned, same-time window) — e.g., Stage 2's 3 PM window should depend on Stage 1's 2 PM window finishing. What dependency property controls this, and what value would express "one window earlier"?
23. List two Azure governance controls (mentioned in this module) that can silently break a storage event trigger even though the trigger's own configuration is correct.
24. A teammate asks why you didn't just build a `While` loop with a `Wait` activity that polls the storage container every 30 seconds, instead of using a storage event trigger. Give the cost/architecture argument against polling.
25. Summarize, in your own words, when you'd pick each of the five trigger types covered in this module for a brand-new pipeline design — one sentence per type.

---

## 15. Practice Target — mini-pipeline/artifact to build

Per your roadmap's Practice Target (**20–25 trigger-configuration exercises, including a chained tumbling-window pipeline**), your concrete deliverable for A6 is:

1. All six triggers built in this module, published, and demonstrated firing at least once each in **Monitor → Trigger runs** (Schedule, Tumbling Window with self-dependency+retry, Storage Event with prefix/suffix filtering, Custom Event, the Stage-1/Stage-2 cross-trigger-dependency chain).
2. The **2-stage chained tumbling window pipeline** from subtopic 10 (`TR_TumblingWindow_A6_Stage1_BronzeToSilver` → `TR_TumblingWindow_A6_Stage2_SilverToGold`), with a Monitor screenshot showing at least one Stage 2 window transitioning from `Waiting on dependency` to a successful run after its Stage 1 dependency completed.
3. Written (short, bullet-point, in your README) answers to at least 20 of the 25 practice questions in section 14 — this is your self-assessment gate before moving on.
4. All artifacts exported and committed per section 11.

---

## 16. "You are ready for A7 if…" checklist

- [ ] You can explain, without looking anything up, the difference between Schedule and Tumbling Window triggers in terms of state tracking, retry, and backfill.
- [ ] You can correctly choose `@trigger()` vs `@triggerBody()` for a given trigger type without guessing.
- [ ] You've watched a real Tumbling Window self-dependency chain execute in order in Monitor, not just read about it.
- [ ] You've watched a real cross-trigger dependency chain (Stage 1 → Stage 2) resolve from `Waiting on dependency` to success.
- [ ] You can explain prefix/suffix filtering well enough to debug "my storage trigger fired on the wrong file" without re-reading this document.
- [ ] You know, off the top of your head, the one Azure resource a Custom Event trigger requires that a Storage Event trigger does not.
- [ ] You've deactivated every trigger built in this module and verified `Stopped` status in Manage → Triggers.
- [ ] Your PR for `feature/A6-triggers-scheduling` is merged into `main`.

If any box is unchecked, revisit that subtopic before starting **A7**. When you're ready, tell me to begin A7 and paste its purpose/subtopics/practice target exactly as you did for A6, and I'll follow this same structure.
