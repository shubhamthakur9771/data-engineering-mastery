# Module A3 — Pipelines, Activities & Control Flow Basics
## Part 3 of 3 (Final Part)

> **Continuing from Parts 1–2.** Already covered: Pipeline canvas & authoring; Activity types overview; Activity dependency conditions; ForEach; If Condition; Switch; Until; Wait; Execute Pipeline; Lookup; Get Metadata; Set Variable / Append Variable; Filter.
> **This part covers:** Web activity; Stored Procedure activity; Validation activity; Publishing pipelines; Pipeline JSON structure — then the **full Module A3 mastery check**.

---

## 0. Module Setup — Continuing A3 (Final Part)

### 0.1 New Azure resources required for Part 3

Four of the five remaining subtopics (Web, Validation, Publishing, Pipeline JSON) need **no new resource** — they run entirely against `adf-learning-dev` and `stadflearningdev`, exactly as in Parts 1–2.

**One new resource is required: an Azure SQL Database**, because **Stored Procedure activity** has no meaning without a database that has stored procedures in it. This is the first module in the roadmap where a SQL DB is genuinely needed, per your roadmap's "provision only when first needed" rule.

**Provision the cheapest possible option — SQL Database on the Free offer (or Basic tier if Free isn't available in your subscription/region):**

Portal steps:
1. Portal → **+ Create a resource** → search **SQL Database** → **Create**.
2. **Basics** tab:
   - Resource group: `rg-adf-learning` (reuse existing).
   - Database name: `sqldb-adf-learning`.
   - Server: click **Create new** → Server name: `sql-adf-learning-dev` (must be globally unique — append your initials/numbers if taken) → Location: same region as your other resources (`eastus`) → Authentication method: **Use SQL authentication** → Server admin login: `adfadmin` → set a strong password and **save it somewhere safe**, you'll need it for the linked service.
   - **Want to use SQL elastic pool?** → No.
   - **Compute + storage** → click **Configure database** → select **Free offer** if your subscription shows one (look for the "Try Azure SQL Database free" banner); if not offered, choose **General Purpose – Serverless**, and set **Auto-pause delay** to the minimum (60 minutes) so it scales to zero and costs nothing while idle. Avoid **Provisioned** compute tiers for this learning DB — Serverless auto-pause is what keeps this free/near-free.
3. **Networking** tab: **Connectivity method** = Public endpoint → **Allow Azure services and resources to access this server** = **Yes** (required so ADF's Azure Integration Runtime can reach it) → also toggle **Add current client IP address** = Yes, so you can connect from SSMS/Azure Data Studio locally to create the stored procedure.
4. **Additional settings** tab → **Use existing data** = None → leave **Sample data (AdventureWorksLT)** unchecked (we'll create our own tiny schema).
5. **Review + create** → **Create**. Provisioning takes a few minutes.

**Cost/quota note:** If you get the Free offer, the database is free up to its monthly free-tier vCore/storage limits (ample for this exercise) for 12 months per subscription. If you're on Serverless General Purpose without the free offer, you're billed per-second only while the DB is **online** — with auto-pause at 60 minutes idle, realistic cost for the few minutes of hands-on time in this module is a few cents at most. Either way, this is still one of the cheapest resources in the entire roadmap — the real cost driver later in the roadmap is Databricks compute, not this.

**Warning — billable resource:** creating the logical SQL Server + Database itself is free to provision, but the database enters a billable "online" state once created (unless it lands on the Free offer). Follow the **cleanup steps in Section 8** at the end of this part once you're done practicing — don't leave it running between study sessions.

### 0.2 Git workflow — continuing the branch

Same branch as Parts 1–2, no new branch needed:

```bash
cd adf-learning
git checkout feature/A3-pipelines-control-flow
git pull origin feature/A3-pipelines-control-flow
```

Keep committing per subtopic as before:

```bash
git add .
git commit -m "A3: add Web activity + Stored Procedure activity exercises"
```

### 0.3 Dataset / schema for this part

**Decision: Option (a) — tiny inline schema**, run directly against the new SQL DB. This is data used to *demonstrate a stored procedure call*, not a dataset to move — so a hand-written schema is the right, lowest-noise choice (matches the same reasoning used for `regions.csv`/`orders_control.json` in Parts 1–2).

Connect to `sql-adf-learning-dev.database.windows.net` using Azure Data Studio, SSMS, or the Portal's built-in **Query editor** (Portal → your SQL Database → left nav → **Query editor (preview)** → sign in with `adfadmin`), then run:

```sql
CREATE TABLE dbo.RegionLoadLog (
    LogId INT IDENTITY(1,1) PRIMARY KEY,
    RegionName NVARCHAR(100) NOT NULL,
    LoadType NVARCHAR(50) NOT NULL,
    LoadedAtUtc DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

CREATE PROCEDURE dbo.usp_LogRegionLoad
    @RegionName NVARCHAR(100),
    @LoadType NVARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.RegionLoadLog (RegionName, LoadType)
    VALUES (@RegionName, @LoadType);
END
GO
```

This gives you exactly one table and one parameterized stored procedure — enough to demonstrate the Stored Procedure activity's parameter-passing without any unnecessary schema complexity. We'll keep reusing `regions.csv`/`orders_control.json` from Parts 1–2 for the Web and Validation activity exercises (no new files needed there).

---

## 1. Web Activity

### 1.1 WHAT

**Web activity** makes an outbound HTTP call (GET, POST, PUT, DELETE, and other verbs) to any publicly reachable REST endpoint — or an Azure-internal one via Managed Identity/Service Principal auth — and exposes the response (status code, headers, body) as its activity output for downstream activities to reference. It is *not* a data-movement activity (it doesn't use the Copy engine's connectors, partitioning, or throughput features) — it's a thin, generic HTTP client wrapped as a pipeline activity.

### 1.2 WHY

Real orchestration constantly needs to talk to systems that aren't "a dataset with rows" — trigger a downstream Azure Function or Logic App, post a Slack/Teams notification, call a third-party SaaS API to kick off or check an export job, hit a webhook, or call Azure Resource Manager itself (e.g., to start/stop a Databricks cluster or scale a resource up before running a job and back down after). Web activity is ADF's general-purpose "reach outside the data-movement world" tool, and it's the backbone of the Until/polling pattern from Part 2 when the thing you're polling is an HTTP API rather than a file.

### 1.3 WHERE ELSE

Directly analogous to `requests.get()`/`requests.post()` in Python, Airflow's `SimpleHttpOperator`, Step Functions' direct service-integration calls or a Lambda-invoking state, Postman/curl for manual testing of the same endpoints. The "orchestrator calls a REST API as one step in a larger workflow" pattern is universal across every integration and DevOps tool, not specific to ADF.

### 1.4 HOW — step by step in ADF Studio

1. Search "Web" in the Activities pane (**General** category), drag onto canvas, rename `Web_PingTestEndpoint`.
2. Select it → bottom pane → **Settings** tab:
   - **URL**: for a safe, free, no-signup test target, use `https://httpbin.org/get` (GET) or `https://httpbin.org/post` (POST) — these are public request-echoing endpoints commonly used for exactly this kind of learning exercise; alternatively use `https://reqres.in/api/users` if you want a JSON-shaped fake-data response.
   - **Method**: dropdown — `GET`, `POST`, `PUT`, `DELETE`, etc. Start with `GET`.
   - **Headers**: **+ New** to add e.g. `Content-Type: application/json` (required if you're sending a JSON Body on POST/PUT).
   - **Body**: only enabled for POST/PUT/PATCH — this is where you'd pass a JSON payload, e.g. `@json(concat('{"region":"', item().region_name, '"}'))` if wired inside a ForEach.
   - **Authentication**: dropdown — **None** (our httpbin exercise), **Basic**, **Client Certificate**, **System Assigned/User Assigned Managed Identity**, or **Service Principal** — the latter two are how you'd securely call another Azure resource (e.g., an Azure Function with an Azure AD-protected endpoint) without embedding a secret in the pipeline.
3. Debug and inspect the **Output** tab: for `https://httpbin.org/get`, you'll see the full echoed request (your headers, origin IP, URL) nested inside the activity's `output` object, plus an implicit HTTP status — a non-2xx response causes the Web activity itself to fail, which then flows naturally into your Failed dependency-condition branch (Part 1) for error handling.
4. Chain a downstream activity that reads a value out of the response, e.g. an If Condition on `@equals(activity('Web_PingTestEndpoint').output.url, 'https://httpbin.org/get')`, just to prove response-field referencing works.

### 1.5 EDGE CASES & gotchas

- **Web activity always runs on the associated Integration Runtime, and by default that's the Azure IR** — if you need to call an endpoint only reachable from inside a private network (e.g., an on-prem or VNet-isolated API), you must associate the Web activity with a **Self-Hosted IR**, exactly like Copy activities do for private sources — a very common "why does my Web activity time out / fail to resolve the host" production issue.
- **30-second-class timeouts are much shorter than Copy's**: Web activity is designed for quick request/response calls, not for triggering something and waiting minutes/hours for it to finish — if the downstream system does long-running async work, the correct pattern is Web activity (fire the job, get back a job ID) → Until + Wait + a second Web activity (poll job status by ID), not one Web activity call that blocks until the whole job completes.
- **No native retry-with-backoff beyond the generic activity Retry setting**: the **General** tab's Retry/Retry interval applies, but there's no exponential backoff or jitter built in — for calling rate-limited third-party APIs at scale, this is a known limitation, and production designs sometimes move that logic into an Azure Function called by Web activity instead of relying on ADF's simple linear retry.
- **Secrets in URL/Headers/Body are visible in the Monitor tab's Input/Output pane** unless you use Azure Key Vault-backed dynamic content (`@{pipeline().globalParameters...}` sourced from Key Vault via a linked service, or the Web activity's own **Authentication → Service Principal** flow) — never hardcode an API key directly into the URL or a header value in plaintext; this is a very common junior-engineer security mistake and a strong interview red flag if you say you'd do otherwise.
- **Interview angle**: "How would you call an Azure Function securely from ADF?" — the strong answer: use the Web activity's built-in **Azure Function** activity type if calling a Function specifically (a dedicated, slightly more convenient sibling of Web activity that handles the function key/auth header for you), or use Web activity with **Managed Identity** authentication against an Azure AD-protected endpoint — never a hardcoded function key in the URL.

---

## 2. Stored Procedure Activity

### 2.1 WHAT

**Stored Procedure activity** executes a stored procedure against a database (SQL Server, Azure SQL DB, Azure Synapse, etc.) via a Linked Service, optionally passing typed parameters in and reading back any output the procedure produces through its own return mechanism (not a full result set — see gotchas). It's the standard way to trigger existing database-side logic from a pipeline without doing a data-movement Copy.

### 2.2 WHY

A huge amount of real enterprise logic already lives in stored procedures — incremental-load watermark updates, slowly-changing-dimension merge logic, audit/logging inserts, data-quality check procedures — often written and owned by a DBA team well before ADF entered the picture. Rather than re-implementing that logic in ADF expressions or Data Flows, Stored Procedure activity lets a pipeline simply *invoke* it at the right point in the orchestration, which is both a pragmatic reuse of existing, tested SQL logic and a common enterprise pattern where SQL-side logic and pipeline-side orchestration are deliberately kept separate and owned by different teams.

### 2.3 WHERE ELSE

The same "orchestrator calls into a database's own procedural logic" pattern appears in every ETL tool that talks to relational databases — SSIS's **Execute SQL Task**, Informatica's **Stored Procedure Transformation**, dbt's `run-operation` for calling macros that wrap procedural logic, and even simple cron-triggered `sqlcmd`/`psql -c "CALL proc()"` scripts. Anywhere a database already has procedural business logic and you need an external scheduler to kick it off at the right point in a broader workflow, this exact pattern shows up.

### 2.4 HOW — step by step in ADF Studio

1. **Create the Linked Service first** (if not already done): Manage (toolbox icon) → **Linked services** → **+ New** → search **Azure SQL Database** → Name: `LS_A3_SqlAdfLearning` → **Server name**: `sql-adf-learning-dev` → **Database name**: `sqldb-adf-learning` → **Authentication type**: **SQL authentication** → **User name**: `adfadmin` → **Password**: enter directly for now, or (better practice, and the standard production pattern) **Azure Key Vault** reference if you already have a Key Vault from an earlier module — for this learning exercise, direct entry is acceptable, but note in your README that production would never do this → **Test connection** → must succeed (this is also where you'll discover if your Networking firewall rule from Section 0.1 step 3 was missed) → **Create**.
2. Search "Stored Procedure" in Activities, drag onto canvas, rename `SP_LogRegionLoad`.
3. Select it → bottom pane → **Settings** tab:
   - **Linked service**: `LS_A3_SqlAdfLearning`.
   - **Stored procedure name**: dropdown auto-populates from the connected DB — select `[dbo].[usp_LogRegionLoad]`.
   - Click **Import parameter** — ADF introspects the procedure's signature and auto-lists `@RegionName` and `@LoadType` as parameter rows for you to fill in.
   - Fill **Value** for each: e.g. `@item().region_name` and `@item().load_type` (if wired inside the Part 1 ForEach over `regions.csv`).
4. Wire this activity **inside** the ForEach's inner canvas so it fires once per region, logging each into `dbo.RegionLoadLog`.
5. Debug, then verify by querying the table directly (Portal Query editor or Azure Data Studio): `SELECT * FROM dbo.RegionLoadLog;` — you should see one row per region processed.

### 2.5 EDGE CASES & gotchas

- **Stored Procedure activity does NOT return a tabular result set to the pipeline** — if your procedure does a `SELECT` for the caller to consume, ADF does not expose those rows as activity output the way Lookup does. If you need a procedure's *query results* available to downstream pipeline logic, the correct tool is **Lookup activity** (Part 2) with its **Use stored procedure** query-type option — not Stored Procedure activity, which is designed for *executing* logic (inserts/updates/merges), not retrieving rows. Confusing these two is one of the single most common ADF beginner mistakes.
- **Parameter types must match**: `Import parameter` gets you the names and inferred types, but dynamic content values must resolve to a compatible type at runtime (e.g., don't pass a string where the procedure expects an `INT`) — a type mismatch fails at execution, not at authoring/validation time, so test with Debug before assuming it's correct.
- **Long-running procedures and Command Timeout**: there's a **Timeout** setting on the activity's **General** tab (not Settings) that governs how long ADF waits for the procedure call — a heavy procedure (large MERGE, big index rebuild) can exceed defaults; set this deliberately for known-slow procedures rather than accepting silent timeout failures.
- **Firewall/networking is the #1 failure point for beginners**: "Test connection succeeded in Portal but Debug run fails with a connectivity error" almost always means the SQL Server's firewall doesn't have **Allow Azure services** enabled (Section 0.1) — the ADF managed/Azure IR's outbound IP isn't fixed, so IP-specific firewall rules don't reliably cover it; the "Allow Azure services and resources" toggle is the standard fix.
- **Interview angle**: "When do you use Stored Procedure activity vs Lookup with a stored-procedure query vs a Copy activity with a SQL sink?" — the crisp answer: **Stored Procedure activity** = execute procedural logic, no rows returned to the pipeline (inserts, updates, merges, logging). **Lookup** = need to read rows/a single value back into the pipeline for branching or looping, whether via a plain query or a `SELECT`-returning stored procedure. **Copy activity with SQL sink** = bulk-loading a dataset's worth of rows into a table, using the Copy engine's staging/partitioning/performance features — a fundamentally different, higher-throughput path than a single procedure call.

---

## 3. Validation Activity

### 3.1 WHAT

**Validation** pauses the pipeline until a specified dataset (a file/folder, most commonly) satisfies a condition — by default, that it **exists** — polling automatically at a configurable interval up to a timeout, and optionally also checking a **minimum size** (for files) or **minimum child items** (for folders) before considering the condition met. It's conceptually a purpose-built, no-code shortcut for exactly the "does this file exist and is it non-trivially sized yet" polling check you'd otherwise hand-build with Get Metadata + Until + Wait (Section 1 and Part 2).

### 3.2 WHY

The Get-Metadata-plus-Until pattern (Part 2, Section 1) is fully general but requires you to hand-wire three activities and an expression every time you need "wait for a file to land." Validation collapses that into a single activity with built-in polling settings, which is faster to author and easier for a teammate to recognize at a glance as "this step is a landing-zone gate," at the cost of being less flexible than a hand-rolled Until loop (e.g., you can't easily add arbitrary custom conditions beyond exists/size/child-item-count).

### 3.3 WHERE ELSE

Directly comparable to Airflow's `FileSensor` (which is essentially "poll until exists, with a timeout" as a first-class primitive rather than a hand-built loop), and to file-watcher utilities in general (e.g., a Logic App's "When a file is added" trigger, or a simple `inotifywait`-based shell script pattern). Any ingestion pipeline that depends on an upstream system dropping a file on a schedule you don't fully control needs some form of this "gate on file arrival" logic — Validation is ADF's dedicated, low-effort version of it.

### 3.4 HOW — step by step in ADF Studio

1. Search "Validation" in Activities, drag onto canvas, rename `Validate_OrdersFileLanded`.
2. Select it → bottom pane → **Settings** tab:
   - **Dataset**: select (or reuse) `DS_A3_OrdersJSON` pointing at `raw/A3/orders_control.json`.
   - **Timeout**: `D.HH:MM:SS` format, e.g. `0.00:05:00` for a 5-minute wait window during testing (keep this short while learning, exactly per the Until-activity cost caution in Part 2).
   - **Sleep (in seconds)**: the polling interval between existence checks, e.g. `10`.
   - **Minimum size (in KBs)** (files only): optional — e.g. `0.01` to also require the file to be non-empty, not just present (guards against a source system creating a zero-byte placeholder file before the real write completes).
   - **Child items** (folders only): if the dataset points at a folder instead of a file, you can instead require a **minimum number of child items**.
3. Debug — since `orders_control.json` already exists in `raw/A3/`, Validation should succeed almost immediately; to actually observe it *polling*, temporarily rename/move the file in Storage Browser before hitting Debug, then rename it back mid-run to watch the activity pick it up on its next Sleep-interval check before the Timeout expires.
4. Wire a downstream activity after Validation exactly as you would after any Succeeded dependency — the rest of the pipeline only proceeds once the gate condition is met.

### 3.5 EDGE CASES & gotchas

- **Validation only checks existence/size/child-count — never file content**: you cannot use Validation to check "does this CSV have the expected 5 columns" or "is this JSON valid" — that requires Get Metadata's **Structure** field or a downstream schema-validation step in a Data Flow; Validation is a landing-zone gate, not a data-quality gate.
- **Timeout failure is a hard pipeline failure**: if the file never arrives within the Timeout, the Validation activity fails, which (per Part 1's dependency-condition rules) you should route through a **Failed** dependency into an alerting branch — don't let a missed-file scenario silently kill the whole pipeline run without notification in a real production design.
- **Minimum size is a blunt instrument**: it guards against zero-byte or partially-written files but says nothing about whether the *content* is correct — pair it with real schema/row-count validation further downstream if data correctness (not just "a file showed up") genuinely matters.
- **Validation vs hand-rolled Get Metadata+Until**: choose Validation when the check is a simple exists/size/child-count gate on one dataset; choose the Get Metadata+Until+Wait combo (Part 2) when you need custom conditions (e.g., "exists AND last-modified is within the last hour" or checking two different datasets with combined logic) — Validation's Settings tab has no room for compound expressions.
- **Interview angle**: "Validation vs Get Metadata — what's actually different?" — Get Metadata is a single, one-shot metadata *read* (you build the polling yourself with Until); Validation is a purpose-built activity that has polling (Sleep/Timeout) *built directly into its own settings*, trading flexibility for authoring speed on the common existence/size-gate case specifically.

---

## 4. Publishing Pipelines

### 4.1 WHAT

**Publishing** is the act of taking everything you've authored in the ADF Studio canvas (pipelines, datasets, linked services, triggers, data flows) — which exists only in a **draft** state in the Git collaboration branch (or in the factory's internal "author" storage, if not Git-connected) — and pushing it into the **live, runnable "Data Factory" (published) branch** that triggers and Debug (partially) actually execute against. Until you Publish, changes are visible to you in Studio but are not the active configuration Azure Data Factory uses for real (non-Debug) pipeline runs.

### 4.2 WHY

Separating "authoring/draft" from "published/live" gives you a deliberate, reviewable gate before changes affect anything that matters — you can iterate freely on the canvas, run Debug executions against your draft state without touching production, and only Publish once you're confident. In a Git-integrated factory (which yours is, per your conventions from A1), Publish specifically means: merge your feature branch into the **collaboration branch** (typically `main`) via a PR, then Publish generates/updates ARM templates into a dedicated **`adf_publish`** branch and applies them to the live factory — this is the mechanism that makes ADF's "infrastructure as code" story work, and mirrors how any CI/CD-gated deployment process works.

### 4.3 WHERE ELSE

The draft-vs-live separation is the same core idea as a database's *deployed* schema vs a pending migration file not yet applied, a Kubernetes manifest sitting in Git vs actually `kubectl apply`-ed to a live cluster, or Terraform's `plan` (what *would* change) vs `apply` (what actually changed the live infrastructure). Anywhere infrastructure-as-code is involved, this authored-vs-applied distinction is a universal, load-bearing concept — not an ADF quirk.

### 4.4 HOW — step by step in ADF Studio

1. Confirm you're Git-connected: **Manage** → **Git configuration** → should show your repo, collaboration branch `main`, and your current working branch `feature/A3-pipelines-control-flow`.
2. While on your feature branch, author/edit pipelines as usual — every save (Ctrl+S or the **Save** button) commits to your **feature branch** in Git, not to `main` and not to the live factory.
3. When ready to actually run this outside of Debug (e.g., you want a real Trigger to fire it later, once you cover Triggers in a later module), you must first get your feature branch into `main`:
   - In ADF Studio (or directly in GitHub), open a **Pull Request** from `feature/A3-pipelines-control-flow` into `main`.
   - Review the diff (ADF Studio shows a **Pull Request** button directly in the top toolbar that deep-links to GitHub's compare view for your branch).
   - Merge the PR into `main`.
4. Switch your ADF Studio working branch dropdown (top toolbar) to `main`.
5. Click the **Publish** button (top toolbar, only enabled/highlighted when there are pending changes to publish) → ADF Studio shows a **Pending changes** pane listing every pipeline/dataset/linked service that will be published → review it → **Publish**.
6. Behind the scenes, ADF Studio generates an ARM template representing the entire factory state and commits it to the `adf_publish` branch (auto-created the first time you publish a Git-connected factory) → then applies that ARM template to the live `adf-learning-dev` factory.
7. Confirm: **Manage** → **ARM template** → **Export ARM template** at any time gives you the same JSON that's now live — useful both for manual inspection and for your GitHub export step (Section 8 below).

### 4.5 EDGE CASES & gotchas

- **Debug does NOT require Publish** — Debug runs execute your current *draft* canvas state directly, which is exactly why Debug is the safe, fast iteration loop used throughout this whole module; only real triggered/scheduled runs and Execute Pipeline calls made *from outside* ADF Studio (e.g., via REST API, PowerShell, or another factory) require the target pipeline to actually be published.
- **Publishing publishes the whole factory's pending changes, not just the one pipeline you were focused on** — if a teammate's unrelated half-finished change is sitting in `main` when you Publish, it goes live too; this is exactly why disciplined PR review before merging to `main` matters in a real team, not just as a formality.
- **`adf_publish` branch is machine-generated — never hand-edit it**: it's ADF Studio's own output artifact (ARM template JSON + a parameters file); treating it as a normal source branch you edit by hand will conflict with what Studio expects to find there on the next Publish.
- **Non-Git-connected factories work differently and are riskier**: if a factory is *not* Git-connected (a "live mode" factory), there is no draft/collaboration-branch separation at all — every Save is immediately equivalent to Publish, straight to the live factory, with no PR/review gate and no full version history beyond ADF's limited internal change log. This is why your conventions file mandated Git-mode from A1 onward — never use live-mode ADF for anything beyond the most disposable, throwaway experimentation.
- **Interview angle**: "Walk me through your ADF deployment process across environments (dev/test/prod)." — the strong answer references exactly this flow: feature branch → PR → merge to collaboration branch → Publish (dev factory only) → the generated ARM template (from `adf_publish`) is then what a CI/CD pipeline (Azure DevOps/GitHub Actions) takes and deploys via `az deployment group create` (or the ADF-specific ARM deployment task) into test/prod factories, which are themselves **not** Git-connected — only the dev factory authors via Git; test/prod are pure ARM-template deployment targets. Being able to state this cleanly is one of the most common ADF interview differentiators between "used the UI a bit" and "shipped this in a real environment."

---

## 5. Pipeline JSON Structure

### 5.1 WHAT

Every pipeline you build visually in ADF Studio is, underneath, a JSON document with a well-defined schema: a `name`, a `properties` object containing `activities` (an array), `parameters`, `variables`, and `annotations`, where each entry in `activities` has its own `name`, `type`, `dependsOn`, `typeProperties`, and (for container activities) nested activity arrays. Understanding this structure is what lets you read a pipeline's JSON directly, hand-edit it for changes the UI makes tedious (e.g., bulk-renaming, bulk dependency changes), or understand a diff in a pull request without opening ADF Studio at all.

### 5.2 WHY

Production ADF work regularly requires touching JSON directly: reviewing a teammate's PR (you're reading a JSON diff in GitHub, not clicking through their canvas), bulk-editing something tedious in the UI (e.g., changing a dozen activities' `dependsOn` conditions), copy-pasting an activity between pipelines by pasting its JSON block, or debugging a Git merge conflict where two people edited the same pipeline's JSON concurrently. An engineer who can only operate ADF through clicking is significantly slower and more limited than one who's comfortable reading/editing the underlying JSON — this is explicitly called out in your roadmap's "What I Must Be Able To Do" for this module.

### 5.3 WHERE ELSE

Every low-code/visual orchestration tool has an underlying declarative representation you can inspect and often hand-edit: Airflow DAGs are plain Python (arguably *more* code-first, but the same "the visual DAG graph is a rendering of underlying declarative/code structure" idea), AWS Step Functions' visual workflow designer is a rendering of the underlying **Amazon States Language** JSON, Kubernetes' dashboard UI is a view over YAML manifests you could equally `kubectl apply -f` by hand. The general principle — "the GUI is a convenience layer over a text-based source of truth you can read/version/diff independently" — is foundational to modern infrastructure and orchestration tooling generally.

### 5.4 HOW — step by step: inspecting and hand-editing pipeline JSON

1. In ADF Studio, open any pipeline (e.g., your Part 1 `PL_A3_ControlFlowDemo`) → top-right toolbar → **{ } Code** button (available on the pipeline canvas) → opens a side panel showing the full JSON for that pipeline, live-synced with the visual canvas.
2. Read the top-level shape:
   ```json
   {
       "name": "PL_A3_ControlFlowDemo",
       "properties": {
           "activities": [
               {
                   "name": "Lookup_Regions",
                   "type": "Lookup",
                   "dependsOn": [],
                   "typeProperties": { "..." : "..." }
               },
               {
                   "name": "ForEach_Regions",
                   "type": "ForEach",
                   "dependsOn": [
                       { "activity": "Lookup_Regions", "dependencyConditions": ["Succeeded"] }
                   ],
                   "typeProperties": {
                       "items": { "value": "@activity('Lookup_Regions').output.value", "type": "Expression" },
                       "isSequential": true,
                       "activities": [ "... nested activities of the ForEach ..." ]
                   }
               }
           ],
           "parameters": {},
           "variables": {
               "ProcessedRegions": { "type": "Array" }
           },
           "annotations": []
       }
   }
   ```
3. Note the recurring shape: `name` + `type` identify the activity; `dependsOn` is an array of `{activity, dependencyConditions}` objects — this is literally where Part 1's Succeeded/Failed/Skipped/Completed arrows live in JSON form; `typeProperties` holds everything specific to that activity type (a Lookup's dataset reference and query, a ForEach's `items`/`isSequential`/`batchCount` and its own nested `activities` array, an If Condition's `expression`/`ifTrueActivities`/`ifFalseActivities`, etc.).
4. Try a **safe hand-edit**: in the Code panel, change an activity's `name` field directly (e.g., rename `"Lookup_Regions"` to `"Lookup_AllRegions"`) — you must also update every `dependsOn` reference elsewhere in the JSON that names the old activity name, since dependencies are matched by string name, not by a hidden ID; save (the canvas updates to reflect your JSON edit) and confirm the visual canvas still shows correct dependency arrows.
5. Try a **bulk edit** that the UI makes tedious: suppose you want every top-level activity's Retry (General tab) set to `3` — in JSON, each activity object has a `policy` field, e.g. `"policy": { "timeout": "0.12:00:00", "retry": 0, "retryIntervalInSeconds": 30 }`; find-and-replace `"retry": 0` → `"retry": 3` across the whole document in the Code panel in one pass, instead of clicking into every single activity's General tab individually.
6. Alternative full-factory view: **Manage** → **ARM template** → **Export ARM template** downloads a zip containing `arm_template.json` (every pipeline/dataset/linked service/trigger in the factory, in ARM resource format, which is a further wrapping layer *around* the same pipeline JSON structure) plus `arm_template_parameters.json` — this is the format actually used for cross-environment (dev→test→prod) deployment, distinct from a single pipeline's Code-panel JSON.

### 5.5 EDGE CASES & gotchas

- **Renaming an activity via JSON breaks any `dependsOn` or `@activity('OldName')` expression elsewhere that isn't updated in the same edit** — this is the single most common hand-edit mistake; always search the whole document for the old name after any rename, not just the one `name` field.
- **The Code panel edits the *draft* pipeline exactly like the visual canvas does** — it does not bypass Save/Publish; a JSON edit still needs Save (and eventually Publish, per Section 4) to take effect, and Debug will pick up unsaved Code-panel edits the same way it picks up unsaved canvas edits.
- **Pipeline-level Code JSON vs the full factory ARM template are different things at different scopes**: the Code panel shows one pipeline's `properties` object; **Export ARM template** shows the *entire factory* wrapped in ARM's `resources[]` array format with `Microsoft.DataFactory/factories/pipelines` resource types, parameterized linked-service connection strings, etc. — know which one a teammate/interviewer means when they say "the pipeline JSON."
- **Git diffs on pipeline JSON can be noisy**: ADF Studio sometimes reorders or reformats unrelated whitespace/property-ordering on save, which can make a genuinely tiny logical change look like a large diff in a PR — reviewing PRs on ADF pipeline JSON benefits from focusing on which `name`/`type`/`typeProperties` values actually changed rather than treating every line of diff as meaningful.
- **Interview angle**: "Have you ever had to hand-edit a pipeline's JSON — why?" — strong, concrete answers reference exactly the scenarios above: bulk-changing a policy/retry setting across many activities faster than clicking through each one, resolving a Git merge conflict by understanding which JSON blocks corresponded to which teammate's change, or reconstructing/copy-pasting an activity between pipelines by moving its JSON block directly rather than manually rebuilding it click-by-click in the UI — demonstrates real hands-on depth beyond "I used the drag-and-drop canvas."

---

## 6. End-of-Module Cleanup / Pause Steps

Per your conventions file's Section 5 — since this is the **final part** of A3, clean up everything provisioned across all three parts before stepping away:

1. **Azure SQL Database (new in this part)** — this is the only genuinely billable new resource in A3:
   - If you're on the **Free offer**: no action strictly required (it's free within monthly limits), but if you want it fully gone: Portal → `sqldb-adf-learning` → **Delete**.
   - If you're on **Serverless General Purpose**: it will auto-pause after 60 minutes idle on its own (no action needed), but to guarantee zero further cost while you're away for an extended period, delete the database and its logical server entirely:
     ```bash
     az sql db delete --resource-group rg-adf-learning --server sql-adf-learning-dev --name sqldb-adf-learning --yes
     az sql server delete --resource-group rg-adf-learning --name sql-adf-learning-dev --yes
     ```
     (If you delete the server, you'll re-run the Section 0.1 provisioning steps and re-run the Section 0.3 schema script next time you need Stored Procedure activity again in a later module — the ARM template you exported in Section 4 does **not** capture SQL DB schema/data, only the ADF factory objects, so keep the `CREATE TABLE`/`CREATE PROCEDURE` script itself saved in your repo, e.g. under `/modules/A3-pipelines-control-flow/sql/`.)
2. **Data Factory (`adf-learning-dev`) and Storage (`stadflearningdev`)**: no action needed — as established in Parts 1–2, ADF itself has no "stopped" billable state for pipeline-authoring/idle time, and Storage's Cool-tier cost for a few small files is negligible; leave both running for the next module.
3. **Delete any temporary test containers/folders** you created solely for the "make Validation actually poll" exercise (Section 3.4) if you left the file renamed/moved — confirm `raw/A3/orders_control.json` is back in its original location for future modules that may reuse it.

---

## 7. Git Workflow — End of Module A3

Export and commit everything from all three parts now that the module is complete:

1. **Export the ARM template** (captures every pipeline/dataset/linked service/trigger currently published):
   - ADF Studio → **Manage** → **ARM template** → **Export ARM template** → downloads a zip.
   - Extract it into `/modules/A3-pipelines-control-flow/arm/` in your local repo clone.
2. **Save the SQL schema script** from Section 0.3 into `/modules/A3-pipelines-control-flow/sql/schema.sql`.
3. **Write/update the module README** at `/modules/A3-pipelines-control-flow/README.md` — summarize what was built (list the pipelines: `PL_A3_ControlFlowDemo`, `PL_A3_ChildRegionLoader`, `PL_A3_ParentOrchestrator`, etc.), which activities were exercised, and any screenshots of Debug output you want to keep as evidence of working pipelines (e.g., the Filter activity's `ItemsCount`/`FilteredItemsCount` output, the `RegionLoadLog` table's populated rows).
4. **Commit and push:**
   ```bash
   git add .
   git commit -m "A3: complete pipelines, activities & control flow module (Parts 1-3)"
   git push origin feature/A3-pipelines-control-flow
   ```
5. **Open the Pull Request** into `main` (via GitHub UI, or the **Pull Request** button in ADF Studio's top toolbar which deep-links to the same GitHub compare view) → review your own diff one more time → **Merge**.
6. Switch your ADF Studio working branch to `main` and **Publish** (Section 4.4) if you haven't already published from this branch — this is what actually pushes your A3 pipelines into the live, runnable factory state and generates the corresponding commit into `adf_publish`.
7. Locally, clean up the feature branch (optional, but tidy):
   ```bash
   git checkout main
   git pull origin main
   git branch -d feature/A3-pipelines-control-flow
   ```

---

## 8. 📋 Module A3 — Full Recap (All 18 Subtopics)

| # | Subtopic | Covered in |
|---|---|---|
| 1 | Pipeline canvas & authoring | Part 1 |
| 2 | Activity types overview (movement / transformation / control) | Part 1 |
| 3 | Activity dependency conditions (Succeeded / Failed / Skipped / Completed) | Part 1 |
| 4 | ForEach activity (sequential vs parallel, batch count) | Part 1 |
| 5 | If Condition activity | Part 1 |
| 6 | Switch activity | Part 1 |
| 7 | Until activity | Part 2 |
| 8 | Wait activity | Part 2 |
| 9 | Execute Pipeline activity (invoking child pipelines) | Part 2 |
| 10 | Lookup activity | Part 2 |
| 11 | Get Metadata activity | Part 2 |
| 12 | Set Variable / Append Variable | Part 2 |
| 13 | Filter activity | Part 2 |
| 14 | Web activity | Part 3 |
| 15 | Stored Procedure activity | Part 3 |
| 16 | Validation activity | Part 3 |
| 17 | Publishing pipelines | Part 3 |
| 18 | Pipeline JSON structure | Part 3 |

**Self-check:** go through this table and confirm you can, for each row, state the WHAT/WHY/WHERE ELSE/HOW/EDGE CASES from memory (or by skimming the relevant part) without looking anything up cold — that's the bar for "ready for the mastery questions" below.

---

## 9. Mastery Check — Scenario-Based Practice Questions (Unseen, No Answers Shown)

Work through these without referring back to the module text first — they're deliberately scenario-shaped, not "define X" recall questions, matching how ADF is actually tested in interviews and used in production troubleshooting.

1. A ForEach over 200 file names needs to process them 20-at-a-time in parallel, but item #147 always throws a transient network error on the source system. What two separate activity-level settings would you check/configure, and why would you *not* just wrap the whole ForEach in a Try/Catch-style pattern?
2. You have a Lookup returning a control table where a `Priority` column is sometimes `NULL`. Your downstream Switch activity needs to route `NULL` priorities to a `"Unknown"` case. Walk through the expression you'd write and why a raw `@item().Priority` reference in the Switch's Value field would misbehave.
3. Design the activity chain (name each activity and its type) for: "poll an external vendor's SFTP-landed file every 2 minutes for up to 3 hours; once it exists, log its size and last-modified time into a SQL logging table; if it never arrives, send a Teams webhook alert instead."
4. A colleague built a pipeline where a Set Variable inside an If Condition's True branch is supposed to "reset" back to its prior value once the branch exits, and they're confused why it doesn't. Explain the actual scoping behavior and what they misunderstood.
5. You need "if RegionType is 'Domestic', do path A; if 'International-EU', do path B; if 'International-APAC', do path C; anything else, alert and stop." Would you build this with nested If Conditions or a Switch, and specifically what about the Default case matters here?
6. An Execute Pipeline call has "Wait on completion" unchecked. Two weeks later, a teammate asks why a downstream step that depends on the child pipeline's output never seems to have the right data. Diagnose exactly what's going wrong architecturally.
7. Your Get Metadata activity, configured with fields `Exists`, `Size`, and `Last modified` against a path that turns out not to exist, fails the whole pipeline run instead of gracefully reporting `exists: false`. Explain precisely why, and redesign the check to fail gracefully.
8. A parallel ForEach (batch count 10) is meant to accumulate a list of "successfully processed order IDs" into an Append Variable inside the loop, but the final array is sometimes missing a few entries and the order is inconsistent across runs. Diagnose the root cause and propose two different fixes with different tradeoffs.
9. Explain, with a concrete example query difference, why filtering `WHERE load_type != 'skip'` inside a Lookup's SQL query is generally preferable to Lookup-everything-then-Filter-activity, and identify one realistic scenario where Filter activity is still the right tool despite a SQL source being available.
10. A Stored Procedure activity call fails in a Debug run with a connectivity timeout, even though "Test connection" succeeded fine when you created the Linked Service in the Portal a week ago. List the two most likely root causes and how you'd confirm which one it is.
11. Someone asks you to make a pipeline "call a REST API, wait for an async export job to finish (can take anywhere from 30 seconds to 20 minutes), then Copy the resulting file once it's ready." Name every activity type you'd use, in order, and justify why a single Web activity call can't do this alone.
12. You need to gate a downstream Copy activity on "the source file exists AND is larger than 1KB AND was modified in the last 24 hours." Explain specifically why Validation activity alone cannot fully express this condition, and what combination of activities would.
13. A teammate's PR shows a pipeline JSON diff where an activity's `name` changed from `"Copy_Orders"` to `"Copy_OrdersData"` but nothing else changed in that activity's block. You notice the pipeline now fails validation on Publish. What's the most likely thing they forgot to update, and where in the JSON would you look for it?
14. Explain the practical difference between what happens when you click **Debug** versus what happens when you click **Publish**, specifically in terms of which "version" of the pipeline each one executes/activates, and why a hotfix tested only via Debug is not actually "deployed" yet.
15. Design (activity types + rough wiring, no need for full JSON) a mini-pipeline that: looks up all rows from `regions.csv`, filters out any with `load_type = 'skip'`, loops over the remainder sequentially, and for each one calls the `usp_LogRegionLoad` stored procedure — then, after the loop completes, calls a Web activity to post a one-line summary containing the count of regions processed.

---

## 10. Practice Target — Your 30–35 Control-Flow Pipeline Exercises

Your roadmap's Practice Target for A3 is **30–35 control-flow pipeline exercises (ForEach, If, Switch, Lookup chains)**. Structure your practice as a set of small, focused pipelines (not one giant pipeline) so each exercise is independently debuggable and reviewable — this also gives you 30–35 natural, small Git commits, which is good practice for the workflow habit itself.

**Suggested exercise breakdown (adapt freely, but hit each category at least this many times):**

- **6–8 ForEach variants**: sequential vs parallel; different batch counts (1, 5, 20); ForEach whose Items comes from a Filter activity's output instead of raw Lookup output; a ForEach containing a nested Execute Pipeline call (to work around no-nested-ForEach); a ForEach with an inner If Condition branching per item; a ForEach with an inner Append Variable accumulating results.
- **5–6 If Condition variants**: a numeric comparison (`@greater`); a string equality check; a compound `@and()`/`@or()` condition; an If Condition nested inside another If Condition's False branch (to feel *why* this gets messy, motivating Switch); an If Condition gating a Copy based on a Get Metadata `exists` check.
- **4–5 Switch variants**: routing on `region_name` (5 cases + Default); routing on a numeric field cast to string; a Switch with an intentionally-unhandled case value to observe Default firing; a Switch nested inside a ForEach iteration.
- **5–6 Lookup chains**: a plain Lookup returning `firstRowOnly = false` feeding a ForEach; a Lookup with `firstRowOnly = true` feeding a single-value If Condition check; a Lookup using a SQL query against your new `RegionLoadLog` table; a Lookup-then-Filter-then-ForEach three-activity chain; a Lookup whose output feeds an Execute Pipeline's parameters.
- **4–5 mixed Until/Wait/Validation exercises**: a hand-built Get Metadata + Until + Wait polling loop; a Validation activity achieving the same landing-zone-gate result, to directly compare the two approaches; an Until loop with an intentionally-tight Timeout to observe and read a timeout failure in the Monitor tab.
- **3–4 Web/Stored Procedure/child-pipeline exercises**: a Web activity call to `httpbin.org` with a dynamic Body; a Stored Procedure activity call wired from a ForEach; a full Execute Pipeline parent/child parameter-passing exercise with "Wait on completion" toggled both ways so you see the architectural difference from Question 6 above firsthand.
- **2–3 "read/hand-edit the JSON" exercises**: open the Code panel on three different pipelines you built above and manually make one small edit each (a rename with correct `dependsOn` updates, a bulk `retry` policy change, and one Export ARM template inspection) — these count toward your target because "read and hand-edit pipeline JSON when needed" is explicitly in this module's required outcomes.

Aim for roughly this spread rather than 30 near-identical ForEach loops — the Practice Target is about touching every control-flow pattern with enough repetition to be fluent, not maximizing raw exercise count in one category.

---

## 11. ✅ You Are Ready for the Next Module If…

- [ ] You can explain, without notes, the difference between dependency conditions (Succeeded/Failed/Skipped/Completed) and an If Condition's boolean expression — and give a concrete example of when confusing the two causes a bug.
- [ ] You can decide, for a new branching requirement, whether If Condition or Switch is the right tool, and articulate why past 2–3 mutually exclusive outcomes you'd reach for Switch.
- [ ] You can explain why ForEach can't be nested inside ForEach, and describe the Execute Pipeline workaround from memory.
- [ ] You can state the precise difference between Lookup, Get Metadata, and Stored Procedure activity in terms of "what each one returns to the pipeline" — this is the single most-tested conceptual boundary in this module.
- [ ] You understand why Append Variable + parallel ForEach is a known race-condition risk, and can name at least one production mitigation.
- [ ] You can explain, in your own words, the difference between what Debug executes and what Publish activates, and why a Git-connected factory's `main`-branch merge is a prerequisite for a real (non-Debug) triggered run.
- [ ] You've opened at least one pipeline's Code (JSON) panel and made a real, working hand-edit — not just read about it.
- [ ] All 30–35 Practice Target exercises exist as Debug-tested pipelines in your factory and are committed to your feature branch history (not all squashed into one commit).
- [ ] You've completed the Section 6 cleanup (SQL DB paused/deleted or confirmed auto-pause) and the Section 7 Git/PR/Publish workflow end-to-end at least once.

If most boxes are unchecked, revisit the relevant section above (or the corresponding Part 1/2 section) before moving on — Intermediate-level modules (I1+) build directly on fluent, no-hesitation use of ForEach/If/Switch/Lookup chains, so gaps here compound quickly.

---

**Module A3 — Pipelines, Activities & Control Flow Basics: complete.**
