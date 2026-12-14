# Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 3 of 3 — Final)

Continuing from Part 2. Covered so far: Control table design, ForEach over metadata config table, Dynamic linked service & dataset referencing, Parameter-driven pipeline templates, Config-driven ingestion framework pattern, Pipeline template reuse across sources.

---

## Subtopic 7 — Lookup + ForEach Fan-Out Pattern

### WHAT
"Fan-out" is the formal name for what you've already built: **one Lookup call returns N rows → one ForEach spawns N parallel/sequential execution branches**, each operating independently on its own row. This subtopic isolates that pattern as a named concept and covers the variations you'll be asked about: fan-out with a **second-level fan-out** (nested), and fan-out **followed by a fan-in** (aggregating results back together after all branches finish).

### WHY
Interviewers and architecture reviews specifically use the term "fan-out/fan-in" because it's a general distributed-systems vocabulary word (map-reduce, scatter-gather, parallel dispatch) — being able to name and reason about the pattern (not just click through the UI) signals you understand *why* the shape works, not just *that* it works. Fan-in also matters practically: often you need a single summary/notification/status-write **after** all N branches complete, and that requires understanding ADF's completion semantics for ForEach.

### WHERE ELSE
- MapReduce / Spark's `map` then `reduce` — fan-out (map over partitions) then fan-in (reduce results).
- Durable Functions "fan-out/fan-in" pattern (Azure Functions) — literally the same named pattern, same problem, different Azure product.
- Microservices "scatter-gather" — call N services in parallel, wait for all, combine responses.

### HOW — build it step by step

**Step 1 — Understand the built-in fan-in point.** In ADF, the ForEach activity **itself is the fan-in boundary** — any activity connected to the ForEach's own "On Success" output (i.e., placed on the parent canvas *after* the ForEach box, not inside it) will only run once **all** iterations of the ForEach have completed (in both sequential and parallel mode). You don't need extra plumbing for basic fan-in — you get it for free by placing the aggregation activity outside/after the ForEach.

**Step 2 — Add a fan-in summary step.** On the main canvas of `PL_I2_MetadataDrivenIngestion`, after `FE_ForEachTable`, add a **Stored Procedure** (or **Script**) activity, `SP_LogBatchSummary`, connected to the ForEach's green "On Success" output. Have it run something like:
```sql
SELECT COUNT(*) AS TablesProcessed,
       SUM(CASE WHEN LastRunStatus='Succeeded' THEN 1 ELSE 0 END) AS Succeeded,
       SUM(CASE WHEN LastRunStatus='Failed' THEN 1 ELSE 0 END) AS Failed
FROM dbo.PipelineControlTable
WHERE IsActive = 1;
```
This only makes sense once the status-write-back step from Subtopic 5, Step 6 is in place.

**Step 3 — Build a nested fan-out for practice (optional but valuable).** Imagine each source *table* (outer fan-out) also has multiple *partitions* or *date folders* to copy (inner fan-out). Since ADF disallows a ForEach directly inside another ForEach's canvas cleanly in the UI, implement it as: outer ForEach → Execute Pipeline → child pipeline that itself contains an inner Lookup + inner ForEach (e.g., listing files under a folder via **Get Metadata** activity's `childItems` output, then ForEach-ing over those files). This two-level nesting via Execute Pipeline is the standard, Microsoft-recommended way to achieve "ForEach inside ForEach" semantics.

**Step 4 — Add a fan-out failure path.** Connect a second downstream activity to the ForEach's **red "On Failure"** output (e.g., a "Send alert email" Web activity or Logic App trigger) so that if *any* iteration fails, a human gets notified — this is the fan-in equivalent for the failure case, separate from the success-path summary in Step 2.

### EDGE CASES & Gotchas
- **On Success fires only if ALL iterations succeed (parallel mode) — partial failure routes to On Failure, not On Success**, meaning your summary-logging Stored Procedure in Step 2 would NOT run if even 1 of 5 tables failed, unless you also connect it to On Failure (or better, to "On Completion", which fires regardless of success/failure, and have the summary query itself report the failure count). Many learners assume "On Success" means "the loop finished" — it actually means "the loop finished with zero failed iterations."
- **"On Completion" vs "On Success" vs "On Failure" precedence** — an activity can have multiple outgoing paths of different types; ADF evaluates them based on the upstream activity's actual outcome. For fan-in summary/logging purposes, "On Completion" is almost always the semantically correct choice, not "On Success."
- **Parallel fan-out has no guaranteed ordering of side effects** — if two iterations both write to a shared log table, don't assume iteration order = write order; if global ordering matters, you must go Sequential (accepting the throughput cost) or add per-row ordering logic outside the loop.
- **Fan-out concurrency isn't infinite** — `batchCount` caps concurrent iterations, but the underlying data store (SQL DB DTUs, storage account request limits) has its own throttling ceiling; a fan-out that's "correct" in ADF can still cause `429 Too Many Requests` errors on a small/serverless-paused SQL DB if `batchCount` is set too aggressively relative to that resource's tier — directly relevant given you're using a low-cost Serverless SQL DB in this module.
- **Nested Execute-Pipeline fan-out multiplies run history clutter** — each inner pipeline run is a separate, billable, monitorable pipeline run; at scale this is both a cost consideration (small per-activity charges) and a monitoring-UX consideration (you'll be clicking through many nested run links) — foreshadowing why Subtopic 9's scaling strategies favor batching over one-row-one-run wherever possible.

---

## Subtopic 8 — Metadata Table Maintenance Strategy

### WHAT
This is the **operational discipline** around the control table once it's live: how new rows get added (onboarding a table), how rows get modified safely, how you detect and fix stale/incorrect metadata, and how changes to the table are reviewed and audited — i.e., treating the control table as a piece of production configuration, not a one-time setup artifact you forget about.

### WHY
A metadata-driven framework is only as correct as its metadata. In real incidents, "the pipeline is broken" often traces back to "someone hand-edited a row in the control table and typo'd a folder path" rather than a pipeline bug — so a mature team invests as much rigor into *how the control table changes* as into the pipeline code itself. This subtopic is what turns your I2 framework from "a cool demo" into "something you could actually hand off to an ops team."

### WHERE ELSE
- Feature-flag systems (LaunchDarkly, Azure App Configuration) — exact same "small piece of config drives large system behavior, so changing it needs review/audit/rollback" concerns.
- DNS zone files, firewall rule tables, IAM policy tables — any "small table, big blast radius" config store needs the same maintenance discipline.
- Database schema migrations (Flyway/Liquibase) — the idea of versioned, reviewed, rollback-able changes to structural config, applied here to control-table *rows* instead of table *schema*.

### HOW — build it step by step

**Step 1 — Version-control the seed data, not just the schema.** In your repo, keep `/modules/I2-metadata-driven-pipelines/control-table/control_table_seed.sql` as the source of truth for what rows *should* exist; any change to control-table contents goes through a PR that updates this file, then gets applied to the live table (manually for now at your learning scale; via a deployment pipeline/Flyway-style migration at real production scale).

**Step 2 — Add auditing columns you may have skipped.** If you haven't already, ensure `CreatedDate`, `ModifiedDate` (from Subtopic 1's schema) are actually maintained — add a trigger or require callers to explicitly set `ModifiedDate = SYSUTCDATETIME()` on every `UPDATE`.

**Step 3 — Build a "health check" query/pipeline.** Create a simple validation script (can be a Stored Procedure activity at the start of your pipeline, or a standalone Script activity) that flags obviously broken rows before the ForEach even runs — e.g.:
```sql
SELECT * FROM dbo.PipelineControlTable
WHERE IsActive = 1
  AND (
    (SourceType = 'DelimitedText' AND (SourceFolderPath IS NULL OR SourceContainer IS NULL))
    OR (SourceType = 'Sql' AND (SourceSchemaName IS NULL OR SourceTableName IS NULL))
    OR TargetFolderPath IS NULL
  );
```
Wire this as a Lookup at the very top of `PL_I2_MetadataDrivenIngestion`, followed by an **If Condition** (`@greater(activity('LKP_ValidateConfig').output.count, 0)`) that fails the pipeline early with a clear message rather than letting bad rows fail deep inside a ForEach iteration with a cryptic error.

**Step 4 — Define an onboarding runbook** (write this as `README.md` in your module folder): the exact steps a teammate follows to onboard a new table — (1) confirm source connectivity exists via an existing/new Linked Service, (2) INSERT a row via a reviewed PR to `control_table_seed.sql`, (3) run the health-check query manually once, (4) enable `IsActive = 1`, (5) trigger a Debug run scoped to just that row (see Edge Cases below) before relying on the scheduled trigger.

**Step 5 — Set up a lightweight change log.** Either a `PipelineControlTable_History` table populated via an `UPDATE`/`DELETE` trigger, or (simpler at your scale) just relying on git history of `control_table_seed.sql` plus the `ModifiedDate` column, so "who changed row X and when" is always answerable.

### EDGE CASES & Gotchas
- **Testing a single new row without accidentally re-running all rows** — parameterize your top-level pipeline with an optional `pTestControlId` parameter; if supplied, the Lookup query becomes `WHERE IsActive = 1 AND (@pTestControlId = -1 OR ControlId = @pTestControlId)` (with `-1` as "no filter" default) so you can safely test-onboard one table without a full production run.
- **`IsActive = 0` is a soft delete, but old data doesn't disappear** — deactivating a row stops future ingestion but doesn't retroactively clean up previously-landed data in `bronze`; your maintenance runbook should explicitly state what happens to historical data on deactivation (usually: nothing automatic, a separate manual/retention-policy decision).
- **Schema drift at the source isn't caught by the control table itself** — if a source table adds/removes/renames a column, your control table has no way to know unless you add an explicit schema-validation step (e.g., a Get Metadata "structure" check compared against a stored expected-schema JSON per row) — a common "what would you add to make this production-ready" interview follow-up.
- **Concurrent edits to the control table during a running pipeline** — if someone updates a row's `SourceFolderPath` while a ForEach iteration for that exact row is mid-flight, the running iteration already has its `@item()` values snapshotted from the Lookup at pipeline start, so it finishes with the *old* values, and the *next* run picks up the new ones — this is usually fine, but is worth knowing explicitly rather than assuming (incorrectly) that live edits affect in-flight runs.
- **Don't let the control table become a dumping ground for pipeline logic via ever-more special-case columns** — if you find yourself adding a 10th boolean flag column just to handle one table's quirk, that's a signal to revisit Subtopic 6's override-table or per-source-type-template approach instead.

---

## Subtopic 9 — Scaling the Pattern to 100s of Tables

### WHAT
This subtopic addresses what specifically breaks (or gets expensive/slow) as you go from the 5–6 rows you built in this module to a realistic enterprise scale of hundreds of source tables, and the concrete mitigations for each bottleneck: Lookup row/size limits, ForEach concurrency ceilings, monitoring/observability at scale, and cost control at scale.

### WHY
"Design it for 5, explain how it holds up at 500" is almost always the actual bar in a senior data engineering interview or architecture review — anyone can build a ForEach over 5 rows; knowing *where it breaks* and *how you'd fix it* is what's actually being evaluated.

### WHERE ELSE
- Any horizontally-scaling system design question ("how would this design handle 100x the load") — the general skill of identifying bottlenecks (a hard limit, a shared resource, a monitoring blind spot) transfers directly to system design interviews outside of ADF entirely.
- Kafka partition-count planning, database connection-pool sizing, API rate-limit budgeting — same "what's the actual ceiling, and what happens when we hit it" analysis.

### HOW — the scaling playbook

**1. Lookup activity's 5,000-row / ~4MB output limit.**
- **Mitigation**: page the control table. Add a `BatchGroup` column (e.g., group tables into batches of 500), and either (a) run the master pipeline once per `BatchGroup` via a trigger-per-group or an outer "batch of batches" ForEach with the Lookup query parameterized by `@pipeline().parameters.pBatchGroup`, or (b) if truly at massive scale, replace the Lookup+ForEach with a **Mapping Data Flow** or a **Databricks notebook** that reads the full control table into a Spark DataFrame (no row-count ceiling) and drives ingestion from there instead of native ADF ForEach.

**2. ForEach's 50-item `batchCount` ceiling and practical concurrency limits.**
- **Mitigation**: don't try to raise `batchCount`; instead, restructure into a **batch-of-batches**: outer ForEach (sequential, over ~10–20 batch groups) → each batch group triggers an inner Execute Pipeline containing a ForEach with `batchCount=20-50` over that batch's ~20-50 tables. This bounds peak concurrency against any one source/sink resource while still processing hundreds of tables per overall run.

**3. Source-system throttling.**
- **Mitigation**: right-size `batchCount` per **source system type**, not globally — a cloud-native ADLS source can handle high parallelism; a small on-prem SQL Server behind a Self-hosted Integration Runtime cannot. Add a `MaxConcurrency` column to the control table per `SourceSystem`, and read/apply it when setting up each batch's ForEach (this requires the batch grouping to be by source system, which is itself a common real-world grouping choice).

**4. Monitoring/observability at scale.**
- At 5 tables, eyeballing the ADF Studio Monitor tab is fine. At 500, it isn't. **Mitigation**: rely on the status write-back pattern from Subtopic 5/7 as your primary "is everything healthy" signal (query the control table, not the ADF UI), and pipe pipeline-run telemetry into **Azure Monitor / Log Analytics** (Manage → **Diagnostic settings** → send pipeline-run and activity-run logs to a Log Analytics workspace) so you can build a Kusto-query-based dashboard/alert instead of manually clicking through hundreds of nested Execute-Pipeline run links.

**5. Cost at scale.**
- More rows = more Copy activity executions = more Data Integration Unit (DIU) consumption and more orchestration/activity-run charges (ADF bills per activity run, currently at a small fraction of a cent each, but it adds up at scale). **Mitigation**: batch small/related tables into fewer, larger Copy operations where the source technology allows it (e.g., a single Data Flow processing multiple tables via a parameterized dataset loop is sometimes cheaper than N separate Copy activities), and always right-size DIUs per source-file-size rather than defaulting to "Auto" everywhere blindly.

**6. Deployment/CI-CD at scale.**
- With 100s of control-table rows spread across dev/test/prod environments, hand-editing rows per environment doesn't scale. **Mitigation**: parameterize environment-specific values (server names, container names) via **ADF Global Parameters** + **ARM template parameterization** (Manage → ARM template → Edit parameter configuration) combined with environment-specific control-table seed scripts deployed via your CI/CD pipeline (Azure DevOps/GitHub Actions) rather than manual SQL execution.

### EDGE CASES & Gotchas
- **The "just increase batchCount" instinct is almost always wrong** — it treats a resource-contention problem as an ADF-setting problem; always ask "what's the actual bottleneck resource" before touching concurrency settings.
- **Batch-of-batches adds orchestration overhead and monitoring depth** — going from 1 level of ForEach to 2–3 nested levels makes debugging genuinely harder; only add nesting when you've actually hit a real limit, not preemptively "in case we scale someday" — premature complexity is itself a maintenance cost.
- **A control table with hundreds of rows needs its own data quality process** — apply the same rigor to the control table that you'd apply to any other critical dataset (the Subtopic 8 health-check pattern), because at 500 rows, manual eyeballing for typos is no longer viable.
- **Self-hosted Integration Runtime (SHIR) throughput is a hidden ceiling** — if many of your 100s of tables are on-prem sources routed through one SHIR machine/cluster, that machine's CPU/network becomes the real bottleneck long before ADF's own service-side limits do; scaling SHIR (adding nodes to the SHIR cluster) is often the actual fix, not anything inside the pipeline design.
- **Know the current official limits before an interview or a real design** — these numeric ceilings (5,000-row Lookup output, 50 max ForEach batch count, ~4MB Lookup payload) are the kind of exact-number detail interviewers use to separate "has actually built this" candidates from "has read about this" candidates; if you're ever unsure whether a limit has changed, verify against the current Microsoft Learn "Data Factory and Synapse pipeline limits" page rather than trusting memory, since Microsoft does periodically revise these ceilings.

---

## End-of-Module Git Workflow

**Step 1 — Export pipeline/dataset/linked-service JSON.**
ADF Studio → **Manage** → **ARM template** → **Export ARM template** → downloads a zip containing the full JSON definitions of everything you built (pipelines, datasets, linked services, the parameterized objects). Alternatively, if your factory is in **Git mode** (recommended — check Manage → Git configuration), every **Publish** or even every save-to-collaboration-branch already writes the equivalent JSON directly into your repo's `/pipeline/`, `/dataset/`, `/linkedService/` factory-resource folders automatically — in that case this manual export step is redundant; just make sure you've clicked **Save all** in ADF Studio while on your `feature/I2-metadata-driven-pipelines` branch.

**Step 2 — Organize into your module folder** (if not already auto-placed by Git mode):
```
/modules/I2-metadata-driven-pipelines/
    /control-table/
        create_control_table.sql
        control_table_seed.sql
    /pipelines/
        PL_I2_MetadataDrivenIngestion.json
        PL_I2_CopyGeneric.json
    /datasets/
        DS_SQL_ControlTable.json
        DS_ADLS_Generic_CSV.json
        DS_ADLS_Generic_Sink_CSV.json
        DS_SQL_Generic.json
    /linkedservices/
        LS_SQL_ControlDB.json
        LS_SQL_Generic.json
    README.md   <- your onboarding runbook from Subtopic 8, Step 4
    screenshots/ <- Monitor tab screenshot showing all 6 rows processed successfully
```

**Step 3 — Commit and push.**
```bash
git add modules/I2-metadata-driven-pipelines/
git commit -m "I2: metadata-driven ingestion framework - control table, generic templates, fan-out pattern, scaling notes"
git push origin feature/I2-metadata-driven-pipelines
```

**Step 4 — Open PR and merge.**
```bash
# Via GitHub CLI
gh pr create --base main --head feature/I2-metadata-driven-pipelines \
  --title "I2: Metadata-Driven & Dynamic Pipeline Frameworks" \
  --body "Adds control-table-driven ingestion framework covering 6 source rows (5 file + 1 SQL), reusable copy template, fan-out/fan-in pattern, maintenance runbook, scaling notes."
# Review the diff, then:
gh pr merge --squash
```
Then locally:
```bash
git checkout main
git pull origin main
git branch -d feature/I2-metadata-driven-pipelines
```

---

## Cleanup / Pause Steps (Cost Control — do this now)

1. **Pause is automatic** for `sqldb-adf-controltables` (serverless, auto-pause-delay 60 min) — no action needed if you're moving to another module within a day or two; it'll suspend itself.
2. **If you're stepping away for an extended period (weeks+)**, delete the SQL DB and server entirely (you have the CREATE TABLE + seed data scripts safely in git, so recreating it later is a 2-minute job):
   ```bash
   az sql db delete --resource-group rg-adf-learning --server sql-adf-learning-dev --name sqldb-adf-controltables --yes
   az sql server delete --resource-group rg-adf-learning --name sql-adf-learning-dev --yes
   ```
3. **ADF pipelines/datasets/linked services themselves cost nothing at rest** — only pipeline *runs* and Copy activity DIU-hours are billed, and Debug runs stop the moment you close the Studio tab or after the default debug session timeout, so there's nothing further to "pause" for the ADF factory itself.
4. **Delete the test files in `bronze/I2/`** if you want to fully zero out storage costs from this module (negligible for these tiny CSVs, but good hygiene):
   ```bash
   az storage fs directory delete --file-system bronze --name I2 --account-name stadflearningdev
   ```
   (Leave `raw/I2/` in place — you'll likely reuse these 5 sample tables in later Intermediate modules.)

---

## Mastery Check

### Recap — every subtopic covered in Module I2
1. ✅ Control table design (source/target metadata) — schema, columns, why secrets don't belong in it
2. ✅ ForEach over a metadata-driven config table — Lookup + ForEach wiring, `firstRowOnly`, `@item()`
3. ✅ Dynamic linked service & dataset referencing — dataset parameters, linked service parameters, the binding chain
4. ✅ Parameter-driven pipeline templates — pipeline-level Parameters vs Variables, the reusable `PL_I2_CopyGeneric`
5. ✅ Config-driven ingestion framework pattern — full Lookup→ForEach→ExecutePipeline wiring, status write-back
6. ✅ Pipeline template reuse across sources — If-Condition branching by `SourceType`, when to split into per-type templates
7. ✅ Lookup + ForEach fan-out pattern — fan-in via On Success/On Completion, nested fan-out via Execute Pipeline
8. ✅ Metadata table maintenance strategy — seed-file-as-source-of-truth, health-check validation, onboarding runbook
9. ✅ Scaling the pattern to 100s of tables — Lookup/ForEach limits, batch-of-batches, monitoring, cost, CI/CD at scale

### Practice Target — the artifact you should build
**1 full metadata-driven framework covering 5+ source tables**, specifically:
- `dbo.PipelineControlTable` populated with your 6 rows (5 file sources + 1 SQL source)
- `PL_I2_MetadataDrivenIngestion` (parent: validate → Lookup → ForEach → Execute Pipeline → fan-in summary)
- `PL_I2_CopyGeneric` (reusable child template with If-Condition source-type branching)
- A successful Debug run screenshot showing all 6 rows processed, saved to your repo's `screenshots/` folder
- Your `README.md` onboarding runbook (Subtopic 8)

If you haven't built all of the above yet, pause here and do it before moving on — the scenario questions below assume you've actually run this end-to-end at least once.

### 15 Scenario-Based Practice Questions (no answers shown — self-check only)

1. Your control table has `IsActive = 1` for 8 rows, but your pipeline's Monitor output shows the ForEach only ran 5 iterations. What are the two most likely causes, and how would you confirm which one it is?
2. A teammate parameterized the Dataset but forgot to bind the dataset parameter to `@item()` inside the Copy activity's Source tab. What symptom would you observe when debugging?
3. You need `pWriteBehavior = 'Upsert'` to actually perform a row-level upsert into a SQL sink, not just overwrite a file. What two additional pieces of Copy-activity/dataset configuration does a true SQL upsert require beyond what a file-overwrite needs?
4. Explain the difference between a pipeline Parameter and a pipeline Variable, and give a concrete example from this module where using the wrong one would break the framework.
5. Your ForEach is set to Sequential with 500 control-table rows and a 2-second average per-row runtime. Roughly how long does the full run take, and what's the first thing you'd change to speed it up — and what risk does that change introduce?
6. A new hire proposes adding 12 new boolean columns to the control table, one per special case they've encountered. What's your architectural pushback, and what alternative would you propose?
7. Why does the Lookup activity's "First row only" checkbox default matter so much in this pattern, and what exact symptom does forgetting to uncheck it produce?
8. Design the control-table row(s) needed to onboard a brand-new REST API source into this exact framework, without modifying `PL_I2_MetadataDrivenIngestion`. What (if anything) would need to change in `PL_I2_CopyGeneric`?
9. Your fan-in summary Stored Procedure activity, connected to the ForEach's "On Success" path, never runs even though 4 of 5 tables clearly succeeded in the Monitor tab. Why, and what's the one-word fix?
10. At what row count would you seriously consider replacing the Lookup+ForEach approach with a Databricks-notebook-driven approach instead, and what specific ADF limit is the trigger for that decision?
11. Someone edits `SourceFolderPath` on row `ControlId = 3` in the SQL table directly (not via git) while a pipeline run that includes that row is mid-flight. What value does that in-flight iteration actually use, and why?
12. You're asked to guarantee dimension tables always finish loading before fact tables in this framework. Name two different mechanisms within ADF that could enforce this ordering, and the tradeoff between them.
13. Why is storing a database password as a plain pipeline parameter considered a security anti-pattern here, even if the pipeline itself is never made public? What's the correct alternative end-to-end?
14. Explain, in interview-answer form, why "batch-of-batches" nesting is preferred over simply raising the ForEach `batchCount` above its actual ceiling, tying your answer back to a specific real-world bottleneck.
15. Your control table's health-check Lookup (Subtopic 8) flags 3 rows as invalid before the main ForEach even starts. Design the exact pipeline behavior you want in that case — should the whole run fail, or should it proceed with only the 5 valid rows? Justify your choice, including how you'd communicate the skipped rows to whoever owns this pipeline.

### "You are ready for the next module if..." Checklist

- [ ] You can explain, without looking anything up, why a control table beats one-pipeline-per-table at both 5 tables and 500 tables.
- [ ] You have a working `PL_I2_MetadataDrivenIngestion` + `PL_I2_CopyGeneric` pair in your own ADF factory, tested against 5+ genuinely different source tables (not 5 copies of the same schema).
- [ ] You can correctly explain the parameter-binding chain: pipeline `@item()` → dataset parameter → linked service parameter — and identify which hop is broken from a given symptom.
- [ ] You know, from memory, the difference between "On Success," "On Failure," and "On Completion" paths off a ForEach, and which one is correct for a fan-in summary step.
- [ ] You can name at least 3 concrete things that break (not just "it gets slower") between 5 and 500 control-table rows, and the specific mitigation for each.
- [ ] Your control table's secrets (if any) are in Key Vault, not in plaintext columns — you can point to exactly how.
- [ ] You've committed and merged this module's artifacts to `main` via a PR, following the `/modules/I2-metadata-driven-pipelines/` structure.
- [ ] You've either paused or scheduled deletion of the SQL DB so it isn't silently billing you.

---

## Final Module I2 Progress Tracker

| # | Subtopic | Status |
|---|---|---|
| 1 | Control table design (source/target metadata) | ✅ Done |
| 2 | ForEach over a metadata-driven config table | ✅ Done |
| 3 | Dynamic linked service & dataset referencing | ✅ Done |
| 4 | Parameter-driven pipeline templates | ✅ Done |
| 5 | Config-driven ingestion framework pattern | ✅ Done |
| 6 | Pipeline template reuse across sources | ✅ Done |
| 7 | Lookup + ForEach fan-out pattern | ✅ Done |
| 8 | Metadata table maintenance strategy | ✅ Done |
| 9 | Scaling the pattern to 100s of tables | ✅ Done |

**Module I2 complete.** When you're ready, send me the next module code + purpose + subtopics + practice target from your roadmap (I3), in the same format you used for I2, and I'll start it the same way.
