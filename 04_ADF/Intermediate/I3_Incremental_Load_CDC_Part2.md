# Module I3 — Incremental Load & Change Data Capture Patterns (Part 2 of 2)

> Continuing directly from Part 1. Same caveat applies: no live web search was used to verify today's exact ADF Studio menu wording — flagged steps marked **⚠ VERIFY IN PORTAL** are the ones most likely to have shifted since training-data time.

---

## Subtopic 6 — Merge/Upsert Loading via Data Flow Alter Row

### 1. WHAT
The **Alter Row** transformation inside an ADF **Mapping Data Flow** lets you explicitly tag each row flowing through the pipeline as an **Insert**, **Update**, **Upsert**, **Delete**, or **None**, based on a condition you write (e.g., "if this OrderID already exists in the sink, mark as Update; otherwise Insert"). The sink then honors those per-row policies when writing to a database target.

### 2. WHY
A plain Copy activity can only do one blanket write behavior for the whole batch (all-insert, or all-upsert-by-key). Real incremental loads often need row-level branching logic — e.g., "if this is a cancelled order, delete it from the target; otherwise upsert it" — and that per-row conditional routing is exactly what Alter Row exists for. It's the Data-Flow-native equivalent of writing a hand-rolled `MERGE` statement, but visual and reusable across sinks (SQL, Delta, Synapse).

### 3. WHERE ELSE it applies
- This is the same concept as a `MERGE INTO` statement in T-SQL/Spark SQL, or Delta Lake's `MERGE INTO ... WHEN MATCHED ... WHEN NOT MATCHED` syntax — Alter Row is ADF's low-code way of expressing the same branching merge logic.
- Databricks Delta Live Tables' `APPLY CHANGES INTO` and any CDC-consuming ELT tool (Fivetran, Airbyte) implement conceptually the same row-level insert/update/delete routing internally.

### 4. HOW — build it in ADF Studio
1. **Author** → **Data flows** → **+ New data flow** → name `DF_I3_UpsertOrders`.
2. **Add Source** → point at your incrementally-landed raw data (e.g., `DS_ADLS_OrdersIncremental` from subtopic 3, or directly at the CDC resource's output table). Name it `SourceIncrementalOrders`.
3. **Add a second Source** (or use a **Lookup**-style Exists/Join transform) pointing at the current sink table (`dbo.OrdersCurated`) — needed so Alter Row can compare "does this key already exist downstream."
4. Add an **Exists** transformation: `SourceIncrementalOrders` → `+` → **Exists** → compare against the sink-read stream on `OrderID = OrderID` → this produces two logical outcomes you can branch on (`Exists` = update candidate, `Doesn't Exist` = insert candidate) — or, simpler for a first build, skip Exists and let Alter Row's own conditions do the branching directly against a key match expression.
5. Add **Alter Row** transformation → conditions, evaluated top-to-bottom, first match wins:
   - **Insert if:** `!exists(sinkKeys, OrderID)` (row key not already in target)
   - **Update if:** `exists(sinkKeys, OrderID) && isNull(IsDeletedFlag) == true`
   - **Delete if:** `IsDeletedFlag == true` (if your CDC feed surfaces deletes as a flagged row rather than a physical row removal)
6. **Add Sink** → target dataset `DS_SQL_OrdersCurated` → **Settings** tab → **Allow insert / Allow upsert / Allow update / Allow delete** — check the boxes matching the Alter Row policies you actually use → **Key columns**: `OrderID`.
7. Reference this Data Flow from a pipeline: new pipeline `PL_I3_UpsertViaDataFlow` → drag a **Data flow** activity → select `DF_I3_UpsertOrders` → set the data flow's compute (Data Flow debug/execution cluster) to the smallest size available (General Purpose, 4 vCores — the minimum) for cost control.

### 5. EDGE CASES & gotchas
- **Alter Row policies only take effect on database-family sinks (SQL, Synapse, Cosmos DB, Delta)** — if your sink is a flat file (CSV/Parquet on ADLS/Blob), Alter Row conditions are silently ignored and everything is written as an insert/append; this trips people up constantly when they try to "upsert into a Parquet folder."
- **Mapping Data Flows run on a Spark cluster ADF spins up behind the scenes** — this is one of the more expensive ADF compute types per minute; always check the **Data flow debug** toggle is OFF when not actively developing (it keeps a cluster warm and billing for up to the debug session TTL you set, default 60 minutes) and pick the smallest core count for practice.
- **Order of Alter Row conditions matters** — they evaluate top-to-bottom and the first true condition wins; a common bug is writing an Update condition before a more specific Delete condition, so rows that should be deleted get updated instead.
- **Interview angle:** "How would you handle a hard delete arriving from a CDC feed when your sink is an append-only Parquet lake?" — correct answer: you generally can't do a true row-level delete cheaply in a plain Parquet lake; you either route deletes to a separate "tombstone" table/flag and filter at query time, or use a format that supports deletes natively (Delta Lake, which does support `DELETE`/`MERGE`).

---

## Subtopic 7 — Slowly Changing Dimension Type 1 Orchestration

### 1. WHAT
SCD Type 1 means: when a dimension attribute changes (e.g., a customer's address), you **overwrite** the old value in place — no history is kept. "Orchestration" here means the ADF pipeline/data flow structure that reliably applies this overwrite behavior on every incremental run.

### 2. WHY
Not every attribute needs history — for corrections (a misspelled name, a typo'd phone number) or attributes where only the *current* value is ever meaningful for reporting (e.g., "current email on file"), SCD1 is simpler, cheaper, and avoids dimension-table bloat that SCD2 would otherwise cause. Knowing when SCD1 is the *right* choice (not just how to build it) is itself a design skill interviewers probe.

### 3. WHERE ELSE it applies
- This is standard Kimball-methodology dimensional modeling — the same concept applies identically whether you're building the dimension in a SQL Data Warehouse, Synapse dedicated pool, Snowflake, or a Databricks Delta table; ADF is just the orchestration layer moving/transforming the data.

### 4. HOW — build it in ADF Studio
This reuses the exact Alter Row mechanics from subtopic 6, with a narrower policy set:
1. New Data Flow `DF_I3_SCD1_Customers`.
2. Source: incremental customer change feed (from your CDC resource or watermark pipeline). Second source: current `dbo.DimCustomer` table.
3. **Exists** transform comparing on the natural/business key (`CustomerID`, not the surrogate key) to classify Insert vs Update candidates.
4. **Alter Row**:
   - Insert if: key doesn't exist in dimension.
   - Update if: key exists in dimension (overwrite all changed attribute columns — no history columns needed).
5. Sink → `DimCustomer` → Settings → Allow insert + Allow update checked, Allow upsert unchecked (being explicit about insert vs update, rather than using generic "upsert," makes the mapping clearer when you later need to distinguish SCD1 columns from SCD2 columns on a mixed dimension — see subtopic 8's "hybrid" note).
6. Column mapping tab → map all attribute columns straight through 1:1 (source column → same-named target column) — no `EffectiveFrom`/`EffectiveTo`/`IsCurrent` columns are needed for a pure SCD1 dimension.

### 5. EDGE CASES & gotchas
- **Mixing SCD1 and SCD2 columns on the *same* dimension row is common in production** (e.g., "current email" is SCD1, but "customer segment" needs full SCD2 history) — this is more complex than either pure pattern and requires splitting your Alter Row/Sink mapping logic per-column-group rather than per-row; flag it now even though this module builds the pure cases separately, because "how would you handle a hybrid dimension" is a very common interview follow-up.
- **Overwriting destroys audit trail** — if compliance/audit requirements later demand "what did this customer's record look like on March 1st," a pure SCD1 dimension cannot answer that; this is the primary argument for choosing SCD2 (subtopic 8) even when it's more work.
- **Interview angle:** "Give an example of an attribute that should always be SCD1 even on an otherwise SCD2 dimension." — correct-flavored answer: a "last login timestamp" or "record last updated" audit column — you never want dimension history bloat purely because someone logged in.

---

## Subtopic 8 — Slowly Changing Dimension Type 2 Orchestration

### 1. WHAT
SCD Type 2 means: when a tracked attribute changes, you **do not overwrite** — instead you close out the old row (set an `EffectiveTo`/`IsCurrent = 0`) and insert a **new row** with a new surrogate key, the new attribute value, and `EffectiveFrom = now`, `IsCurrent = 1`. The dimension table grows over time and preserves full history.

### 2. WHY
Business questions like "what sales region was this customer assigned to at the time of that historical sale" are only answerable if you kept the old row instead of overwriting it. SCD2 is the standard pattern for any attribute where historical accuracy of *point-in-time* reporting matters — which is most "real" dimensional attributes in a mature warehouse (customer segment, product category, employee department, etc.).

### 3. WHERE ELSE it applies
- Universal Kimball dimensional-modeling pattern, same in Synapse, Snowflake, Redshift, BigQuery, Databricks (Delta Lake's `MERGE` makes SCD2 upserts especially clean because it supports conditional multi-row `WHEN MATCHED`/`WHEN NOT MATCHED` logic in one statement).

### 4. HOW — build it in ADF Studio
This is a two-write-operation pattern per changed row (close the old row + insert the new row), which is more than a single Alter Row policy set can express in one pass — you typically split it into two Data Flow branches or two sink passes:
1. New Data Flow `DF_I3_SCD2_Customers`.
2. Source: incremental customer changes. Second source: current `DimCustomer` filtered to `IsCurrent = 1` rows only.
3. **Exists/Join** on business key (`CustomerID`) to classify: brand-new customer (insert), existing customer with a changed tracked attribute (needs a close+insert pair), existing customer with no tracked change (do nothing — filter these out).
4. **Derived Column** to compute change detection: e.g. `hasChanged = iif(sha2(256, CustomerSegment) != sha2(256, DimCustomer@CustomerSegment), true, false)` — hashing the tracked columns is the standard trick for detecting "did anything I care about actually change" without listing every column in a giant OR condition.
5. **Branch the stream (Conditional Split or two parallel paths):**
   - **Path A — close old row:** filter to `hasChanged == true`, Derived Column sets `EffectiveTo = currentUTC()`, `IsCurrent = false` → Sink to `DimCustomer` with **Allow update** only, keyed on the **surrogate key** of the existing row (not the business key — you're updating one specific historical row, not matching by business key which would now be ambiguous across history rows).
   - **Path B — insert new row:** filter to `hasChanged == true OR isNewCustomer == true`, Derived Column sets a new surrogate key (`sk = uuid()` or an identity-seeded value), `EffectiveFrom = currentUTC()`, `EffectiveTo = '9999-12-31'`, `IsCurrent = true` → Sink to `DimCustomer` with **Allow insert** only.
6. Both sinks write to the same `DimCustomer` table but as two separate Sink transformations in the same Data Flow, each with its own Allow-insert/Allow-update policy — this is the standard way ADF Data Flows express "two different write behaviors against one target" in a single flow.

### 5. EDGE CASES & gotchas
- **Surrogate key generation must be collision-safe and deterministic enough for re-runs** — using `uuid()` is fine for uniqueness but makes idempotent reruns (subtopic 10) harder to reason about, since a rerun would mint a *different* new surrogate key for what should be the same logical historical row; a safer pattern is a database `IDENTITY`/sequence column generated only at insert time inside the sink, or a deterministic hash-based key if true idempotency across reruns is required.
- **Late-arriving facts referencing an old dimension version** — if a fact table row needs to join against "the dimension row that was current at the time of the transaction" rather than "whatever's current now," your fact-load logic must look up the surrogate key by `EffectiveFrom <= TransactionDate < EffectiveTo`, not just take the current row — a very common SCD2 mistake is joining facts to dimensions on business key only, silently losing the point-in-time correctness SCD2 was built to provide.
- **`EffectiveTo = '9999-12-31'` sentinel vs `NULL`** — either works, but pick one convention and use it everywhere; mixing `NULL` and a sentinel date across different dimension tables in the same warehouse causes constant `WHERE EffectiveTo IS NULL OR EffectiveTo > @asOfDate`-style query bugs.
- **Interview angle:** "How do you decide which columns trigger a new SCD2 row versus an SCD1 overwrite on the same dimension?" — correct-flavored answer: business/analytical requirement, not a technical default — ask "does anyone need to report historically by the old value of this attribute?"; if no, SCD1 it and save the row growth.

---

## Subtopic 9 — Full-Load vs Incremental-Load Pipeline Switch Pattern

### 1. WHAT
A single pipeline (or pair of pipelines sharing common sub-pipelines/data flows) that can run in either **Full Load mode** (ignore the watermark entirely, pull everything, typically used for first-ever load or disaster recovery) or **Incremental mode** (normal watermark-filtered run), controlled by a parameter/flag rather than being two entirely separate, divergent pipeline builds.

### 2. WHY
Every incremental pipeline needs a full-load mode at least once (initial historical backfill) and potentially again later (source watermark got corrupted, a new dimension attribute needs full history recomputed, disaster recovery after data loss). Building this as a parameter-driven switch on the *same* pipeline avoids maintaining two parallel, drifting copies of the same transformation logic — a very real production maintenance cost if done wrong.

### 3. WHERE ELSE it applies
- dbt's `is_incremental()` macro is the exact same concept expressed in a transformation-tool context instead of an orchestration-tool context.
- Airflow DAGs commonly expose a `--full-refresh` CLI/DAG-run-config flag doing the identical thing.

### 4. HOW — build it in ADF Studio
1. Add a pipeline parameter to `PL_I3_WatermarkIncrementalLoad`: **Parameters** tab → `+ New` → name `LoadMode`, type String, default value `Incremental`.
2. Add an **If Condition** activity right after the pipeline start, named `IF_CheckLoadMode`:
   - Expression: `@equals(pipeline().parameters.LoadMode, 'Full')`
3. **True branch (Full Load):**
   - Set the source query to unfiltered: `SELECT * FROM dbo.Orders` (no watermark predicate at all).
   - Skip the `LK_GetOldWatermark` lookup entirely — instead, before the Copy runs, set the watermark to a fixed low sentinel value so the *next* incremental run's lower bound starts fresh: a Stored Procedure or Set Variable step writing `WatermarkValue = '1900-01-01'` into `WatermarkTable`, then let `LK_GetNewWatermark`'s live `MAX()` query still compute the correct upper bound to write back after the load.
4. **False branch (Incremental):**
   - The full `LK_GetOldWatermark` → `LK_GetNewWatermark` → filtered `CP_CopyIncrementalOrders` → `SP_UpdateWatermark` chain from subtopics 1–2, unmodified.
5. To trigger a one-off full load manually: **Trigger now** → in the parameters dialog, override `LoadMode` = `Full`. Your normal scheduled trigger (subtopic-agnostic, but relevant here) should always pass `LoadMode` = `Incremental` (or simply rely on the default value and not override it).

### 5. EDGE CASES & gotchas
- **Full load into an upsert-mode sink is usually fine (upsert of everything = safe overwrite of everything)**, but full load into an **append-only** sink (like the raw-zone Parquet landing pattern from subtopic 3) will duplicate every historical row already landed unless you also clear/version the target folder — always pair a Full-mode run with either an upsert sink or a distinct, clearly-dated landing path.
- **Forgetting to reset the watermark after a full load** means your very next incremental run re-pulls everything again (because the old watermark is still stale relative to what a full load just landed) — this is exactly why step 3 above explicitly resets the watermark low, letting the subsequent `LK_GetNewWatermark` step naturally re-anchor it correctly.
- **Interview angle:** "Would you build full-load and incremental-load as two separate pipelines or one parameterized pipeline, and why?" — correct-flavored answer: one parameterized pipeline for any nontrivial transformation logic, to avoid drift between two copies of business logic; separate pipelines are only justified when the full-load path is *structurally* very different (e.g., bulk-loading from an entirely different source system for historical backfill).

---

## Subtopic 10 — Idempotent Reruns for Incremental Pipelines

### 1. WHAT
Idempotency means: running the same pipeline invocation twice (whether because of a manual rerun, a failure retry, or an accidental duplicate trigger) produces the **same end state** as running it once — no duplicate rows, no double-counted aggregates, no corrupted watermark.

### 2. WHY
Failures are inevitable in production — a Copy activity times out halfway, a transient network blip triggers an automatic retry, an on-call engineer manually reruns a failed pipeline at 2 AM without fully understanding what already landed. If your pipeline isn't idempotent, every one of those routine operational events becomes a data-quality incident (duplicate orders, double-counted revenue in a dashboard). Idempotency is what lets you treat "just rerun it" as a safe, boring default operational response instead of a risky judgment call.

### 3. WHERE ELSE it applies
- This is a universal distributed-systems/data-engineering principle, not ADF-specific — the same reasoning applies to Airflow task retries, Kafka consumer at-least-once delivery semantics (idempotent consumers are how you get effectively-once behavior on top of at-least-once delivery), and REST API design (idempotency keys on POST requests).

### 4. HOW — build it in ADF Studio (the concrete techniques, tying together everything above)
1. **Upsert instead of insert everywhere data lands in a queryable sink.** Every Copy activity or Data Flow sink writing to SQL/Delta in this module should use **Upsert**/**Allow update** keyed on a real business key (`OrderID`) rather than a blind append — this alone makes a rerun of the same watermark window produce identical rows instead of duplicates.
2. **Only advance the watermark after confirmed sink success**, exactly as built in subtopic 2 — this ensures a failed run's *next* attempt re-processes the same window rather than skipping it, and because step 1 makes reprocessing that window safe, this combination is what actually delivers idempotency (watermark-correctness alone is not enough without upsert-safety, and upsert-safety alone is not enough without correct watermark sequencing — you need both).
3. **Make the SCD2 surrogate-key generation deterministic or existence-checked**, per subtopic 8's edge case — add an explicit Exists check keyed on `(BusinessKey, EffectiveFrom-date-truncated-to-run-window)` before minting a new SCD2 row, so a rerun of the same incremental window doesn't create a second "new version" row for a change it already processed.
4. **Add a pipeline run-log/audit table** (`dbo.PipelineRunLog`: RunId, PipelineName, WatermarkStart, WatermarkEnd, RowsProcessed, Status, RunTimestamp) written via a Stored Procedure activity at the end of every run — not strictly required for idempotency itself, but it's what lets you *prove* a rerun was safe (rows processed should match, or be explainably different if genuinely new data arrived) and is exactly what an interviewer or a senior engineer reviewing your design will ask "how do you know it's idempotent?"
5. **For file-based landing zones (subtopic 3's raw layer), make the file path itself deterministic per watermark window** rather than per wall-clock run time — e.g., name the folder `orders_@{formatDateTime(pipeline().parameters.WindowStart,'yyyyMMddHHmmss')}` instead of `orders_@{utcnow()}` — so a rerun of the same logical window **overwrites** the same file/folder instead of creating a sibling duplicate folder next to it.

### 5. EDGE CASES & gotchas
- **Idempotency and "exactly-once" are not quite the same claim** — idempotency guarantees *re-running the same input produces the same output*; it does not, by itself, guarantee you'll never accidentally process an input twice with a *different* watermark window due to a config error — always pair idempotent writes with correct watermark-advance logic (point 2 above).
- **Aggregation/summary tables built downstream of an idempotent raw load are not automatically idempotent themselves** — if a downstream summary pipeline does `INSERT INTO DailySummary SELECT SUM(...)` without first deleting/upserting the target day's row, a rerun of the raw load (now safely deduplicated) will still double-count in the *summary* layer unless that layer is also built with delete-then-insert or upsert logic for its own grain.
- **Retry policies configured on individual ADF activities** (Activity → **General** tab → **Retry** count/interval) interact with idempotency — a Copy activity with `Retry = 3` will silently re-attempt on transient failure *within the same pipeline run*, so if that Copy is upserting (idempotent), retries are safe by construction; if it's blind-appending, built-in activity retries alone will duplicate rows even without you manually rerunning anything.
- **Interview angle — this is one of the most commonly asked ADF interview questions overall:** "How do you make an ADF incremental pipeline safe to rerun?" — a strong answer touches: upsert-not-append sinks, watermark-advance-only-on-confirmed-success, deterministic file paths for file sinks, and an audit/run-log table to verify the claim rather than just asserting it.

---

## Mastery Check — Module I3

### Recap of every subtopic covered
1. High-watermark column pattern (source-side filter design, monotonic column selection)
2. Watermark table read/update via Lookup + Stored Procedure (external state persistence)
3. Delta/incremental Copy activity design (sink write behavior, landing-zone folder strategy)
4. ADF native Change Data Capture (CDC) resource (managed continuous/scheduled change capture)
5. CDC connectors — SQL (Change Tracking / native CDC) and Cosmos DB (Change Feed)
6. Merge/upsert loading via Data Flow Alter Row (row-level insert/update/delete routing)
7. SCD Type 1 orchestration (overwrite-in-place dimension updates)
8. SCD Type 2 orchestration (close-old-row + insert-new-row historized dimension updates)
9. Full-load vs incremental-load pipeline switch pattern (parameter-driven mode toggle)
10. Idempotent reruns for incremental pipelines (upsert + watermark-sequencing + deterministic paths)

### 20–25 unseen scenario-based practice questions (no answers given — self-test)

1. Your watermark column is `ModifiedDate`, but a nightly batch job does `UPDATE Orders SET Status = Status` on every row as a no-op to refresh a full-text index, and it does *not* bump `ModifiedDate`. A business analyst says "the incremental load missed 200 status changes last week." Diagnose the likely root cause.
2. You're asked to add delete-detection to an existing watermark-based pipeline that currently has no CDC or Change Tracking enabled on the source. What are your two realistic options, and what's the tradeoff between them?
3. A Lookup activity meant to fetch the current watermark starts failing with a truncation/size error after the control table accidentally accumulated 6,000 rows (one per erroneous re-insert). What's wrong with using Lookup here, and how do you prevent recurrence?
4. Design the `WHERE` clause for a watermark pipeline where the source table's audit column is a SQL Server `rowversion` (binary) rather than a `datetime2`. What has to change in your Lookup/Copy activity design?
5. Your incremental raw-zone landing folder structure is `raw/orders/@{utcnow()}/`. After switching to a parameterized Full-vs-Incremental pipeline, a full load run and its downstream reprocessing produce duplicate historical rows in the curated table even though the sink uses Upsert. Explain the bug.
6. You enable the ADF native CDC resource against an Azure SQL DB source that has neither Change Tracking nor native CDC enabled at the database level. Does the CDC resource still work, and what quality tradeoff exists if so?
7. A stakeholder wants "at least 30 days" of guaranteed change-history recovery even if the pipeline is down. Which SQL Server feature setting from this module directly controls that, and what happens if the pipeline outage exceeds it?
8. Explain why Cosmos DB's Change Feed alone is insufficient to fully replicate delete operations downstream, and describe the upstream pattern needed to compensate.
9. You're asked to build an Alter Row-based upsert into a sink that turns out to be a CSV file in Blob Storage, not a SQL table. What will actually happen when the pipeline runs, and why?
10. In an SCD2 dimension, a fact table is joined to `DimCustomer` using only `CustomerID` (the business key) instead of the surrogate key with an `EffectiveFrom/EffectiveTo` range join. What class of reporting bug does this cause, and give a concrete example.
11. Design the Alter Row / Derived Column logic to detect "has this row actually changed" for an SCD2 dimension with 15 tracked attribute columns, without writing 15 individual not-equal comparisons.
12. Your DimProduct table needs `CurrentPrice` to always reflect today's price (SCD1) but `ProductCategory` to preserve full history (SCD2) on the same table. Sketch how you'd structure the Data Flow(s) to handle both behaviors on one target table.
13. A pipeline rerun after a mid-run failure results in two rows in `DimCustomer` both marked `IsCurrent = 1` for the same `CustomerID`. What upstream design flaw from subtopic 8/10 most likely caused this?
14. Explain, in one or two sentences each, the difference between "idempotent" and "exactly-once," using this module's watermark pattern as the concrete example.
15. You add `Retry = 3` to a Copy activity that does a blind (non-upsert) insert into a SQL sink. A transient network blip triggers one retry mid-run. What's the data-quality consequence, and how would upsert change the outcome?
16. Design a full-load-vs-incremental parameter switch for a pipeline where the full-load path must pull from a *different* source system entirely (a legacy on-prem export) rather than just an unfiltered query against the same source. Would you still keep it as one pipeline? Justify your answer.
17. Your control table stores one watermark row per table name. The team now wants to onboard 25 more incrementally-loaded tables. Redesign the pipeline to be metadata-driven instead of hardcoded per table (name the ADF activity you'd introduce to loop over the control table).
18. A Mapping Data Flow with an Alter Row transformation is taking 8 minutes to process 500 changed rows, far slower than expected. List two Data Flow-specific cost/performance levers you'd check first.
19. Explain why a deterministic, hash-based surrogate key might be preferred over `uuid()`/`identity` for SCD2 rows in a system that must support safe pipeline reruns.
20. Your organization's audit team asks: "Prove that last Tuesday's pipeline rerun didn't create any duplicate financial records." What artifact from this module lets you answer that question with evidence rather than assertion?
21. A source system occasionally **backdates** corrections (writes a `ModifiedDate` earlier than the current watermark) for legal/compliance reasons. Why does this break the high-watermark pattern outright, and what architectural change (not just a bigger date range) would you propose?
22. Compare the cost profile of (a) a 15-minute-scheduled watermark pipeline using Copy activity only, versus (b) an ADF native CDC resource in near-real-time mode, for the same source table. When would (b)'s extra cost be justified?
23. You need to backfill exactly one missing day of data (day X) without re-running the full historical load or disturbing the current watermark, which has since advanced 40 days past day X. Design the pipeline parameters/approach to do this safely.
24. Explain why "Allow schema drift" matters specifically for the raw-zone landing dataset in this module's architecture, and what breaks if it's left off when the source table gains a new column.
25. A colleague proposes skipping the `WatermarkTable` entirely and instead storing the last watermark value in an ADF **pipeline-level Variable**, persisted "between runs." Explain concretely why this won't work in ADF and what actually happens to pipeline variables between separate trigger executions.

### Practice Target artifact to build

Per your roadmap's Practice Target (20–25 incremental-load exercises + 1 CDC-based mini pipeline), the concrete build for this module is:

**Mini-pipeline: `PL_I3_CDC_OrdersToCustomerDim`**
- A working watermark-based incremental Copy pipeline (subtopics 1–3) landing `Orders` changes into raw ADLS.
- A working ADF native CDC resource OR SQL Change-Tracking-driven feed (subtopics 4–5) monitoring the same `Orders` table, landing into a second target for comparison.
- A Data Flow implementing SCD2 orchestration (subtopic 8) against a `DimCustomer`-style table fed by the incremental changes.
- The Full-vs-Incremental parameter switch (subtopic 9) wired into the watermark pipeline.
- Demonstrated idempotency (subtopic 10): run the pipeline twice against the same watermark window on purpose and show, via the `PipelineRunLog` audit table, that row counts in the curated table did not change on the second run.
- Work through as many of the 25 scenario questions above as you can answer from your own build, in writing, before moving on — that self-check is what confirms mastery, not just having a pipeline that runs once successfully.

### "You are ready for the next module if…" checklist

- [ ] You can explain, without looking anything up, why watermark-advance must happen strictly *after* confirmed sink success.
- [ ] You can name at least one source scenario where a high-watermark column pattern is insufficient and native CDC is required.
- [ ] You built and successfully ran an SCD2 Data Flow that correctly closes an old row and inserts a new one on a real attribute change.
- [ ] You can explain the difference between SQL Server Change Tracking and full native CDC, including the SQL Agent limitation on Azure SQL DB.
- [ ] You proved idempotency empirically (ran the same window twice, showed no duplicate rows via the audit log) rather than just asserting the pipeline "should" be idempotent.
- [ ] You can sketch, on a whiteboard with no reference material, the full activity chain: Lookup → Lookup → Copy/Data Flow → Stored Procedure, and explain what each step's failure would mean for data correctness.

If any box is unchecked, redo that specific subtopic's hands-on build before moving to I4 — don't proceed on partial understanding of the watermark-advance ordering or idempotency proof in particular, since every later module in the Intermediate track assumes these are solid.

---

## End-of-Module: Git Export

1. Export the pipeline definitions (Git-mode publish, since your ADF should already be connected to this repo — if using "Export ARM Template" instead because you're not in Git-integrated mode, use that path):
   - ADF Studio → **Author** → select each new pipeline/data flow/CDC resource → they auto-save to your connected Git branch (`feature/I3-incremental-cdc`) if ADF is in Git mode. If not in Git mode: **Manage** → **ARM template** → **Export ARM Template** → download and place under `modules/I3-incremental-cdc/arm/`.
2. Save the SQL DDL/scripts you ran manually (control table, stored procedure, Change Tracking enable statements, Northwind load) into `modules/I3-incremental-cdc/sql/`.
3. Write a short README for the module folder summarizing what was built and any manual portal-only steps (e.g., CDC resource creation) that don't get captured in ARM/Git automatically.
4. Commit and push:
   ```bash
   git add modules/I3-incremental-cdc/
   git commit -m "I3: watermark incremental load, native CDC resource, SCD1/SCD2, idempotent rerun pattern"
   git push origin feature/I3-incremental-cdc
   ```
5. Open a PR from `feature/I3-incremental-cdc` into `main`, review your own diff for anything accidentally hardcoded (connection strings, passwords — should never appear; confirm Key Vault linked service was used), then merge.

## End-of-Module: Cleanup / Pause (Cost Control)

1. **Delete or pause the ADF native CDC resource** (subtopic 4) first — this is the most expensive always-on artifact from this module: Author → Change Data Capture → select `CDC_Orders` → Delete (or Stop, if your ADF version exposes pause separately from delete).
2. **Turn off Data Flow debug mode** if it's still on: Data flow debug toggle (top of Author canvas) → Off.
3. **Confirm Azure SQL DB auto-pause is active** rather than manually pausing (serverless auto-pauses itself after the configured idle delay) — verify in portal: SQL DB → Overview → status should show "Paused" after ~60 minutes of no queries. If you need it paused immediately for cost certainty:
   ```bash
   az sql db update --resource-group rg-adf-learning --server sql-adf-learning-dev --name sqldb-adf-learning --auto-pause-delay 0
   # then set it back to 60 before your next session:
   az sql db update --resource-group rg-adf-learning --server sql-adf-learning-dev --name sqldb-adf-learning --auto-pause-delay 60
   ```
4. **Delete the ADLS test containers/folders** created purely for this module's throwaway experiments (not the `raw/I3-incremental-cdc/` history you want to keep for the mini-pipeline artifact) — leave the actual practice-target landing data in place since you'll reference it in the mastery-check writeup.
5. **Disable any triggers** you attached to `PL_I3_WatermarkIncrementalLoad` for scheduled testing (Manage → Triggers → select → Deactivate) so it doesn't keep running against a possibly-paused SQL DB and generating failure-alert noise.
6. Confirm nothing billable is left running: Azure Portal → **Cost Management + Billing** → **Cost analysis**, filter to `rg-adf-learning`, and check today's/this-week's spend trend flattens out after these steps.
