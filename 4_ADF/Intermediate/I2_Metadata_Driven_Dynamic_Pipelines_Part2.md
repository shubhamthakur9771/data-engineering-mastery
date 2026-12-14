# Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 2 of 3)

Continuing from Part 1. Covered so far: Control table design, ForEach over metadata config table, Dynamic linked service & dataset referencing.

---

## Subtopic 4 — Parameter-Driven Pipeline Templates

### WHAT
A **parameter-driven pipeline template** is a pipeline built with **pipeline-level parameters** (declared in the pipeline's **Parameters** tab, not to be confused with dataset/linked-service parameters from Subtopic 3) so that the *entire pipeline's behavior* — which activities run, which datasets they touch, how they handle failure — is controlled by values passed in at trigger/execution time, rather than being different for each table by having different pipelines.

### WHY
This is the layer that makes a pipeline **reusable as a unit**, not just its datasets. Once your Copy activity's Source/Sink are wired to dataset parameters (Subtopic 3), the *pipeline itself* becomes a generic "copy any one table" template. That template can then be invoked repeatedly — once per control-table row — either from inside the ForEach directly, or (better, as you'll see in Subtopic 6) via an `ExecutePipeline` call, so the actual copy logic lives in exactly one place and everything else is just orchestration.

### WHERE ELSE
- Function-as-a-service patterns (Azure Functions, AWS Lambda) — one function, many trigger payloads, same idea of "logic once, parameters vary."
- CI/CD pipeline templates (Azure DevOps YAML templates, GitHub Actions reusable workflows) — a single `template.yml` parameterized by inputs like `environment`, `region`.
- SQL stored procedures with parameters — exactly the same "write the logic once, pass different arguments" principle, just at the database layer instead of the orchestration layer.

### HOW — build it step by step

**Step 1 — Create the reusable child pipeline.**
Author → Pipelines → **+ New pipeline** → rename `PL_I2_CopyGeneric`.

**Step 2 — Declare pipeline parameters.**
Click empty canvas → **Parameters** tab (bottom panel) → **+ New** and add:

| Name | Type | Default value |
|---|---|---|
| `pSourceContainer` | String | `raw` |
| `pSourceFolderPath` | String | (blank) |
| `pSourceFileName` | String | (blank) |
| `pTargetContainer` | String | `bronze` |
| `pTargetFolderPath` | String | (blank) |
| `pWriteBehavior` | String | `Overwrite` |

**Step 3 — Add a Copy activity that consumes these parameters.**
Drag **Copy data** onto canvas → rename `CPY_GenericCopy`.
- **Source** tab → Source dataset: `DS_ADLS_Generic_CSV` → dataset parameters appear inline:
  - `p_Container` → `@pipeline().parameters.pSourceContainer`
  - `p_FolderPath` → `@pipeline().parameters.pSourceFolderPath`
  - `p_FileName` → `@pipeline().parameters.pSourceFileName`
- **Sink** tab → Sink dataset: create/select a matching generic sink dataset `DS_ADLS_Generic_Sink_CSV` (same pattern as Subtopic 3, but pointed at your `bronze` container) → wire its parameters similarly to `pTargetContainer` / `pTargetFolderPath`.
- Note `pWriteBehavior` isn't natively a Copy-activity dropdown you can dynamically swap between "Overwrite file" and "Append rows" for file sinks (file sinks are naturally overwrite-by-path); this parameter becomes meaningful once your sink is a **database** table (Subtopic 5) where Upsert/Append/Overwrite really are distinct write behaviors via **Sink → Write behavior** dynamic content, or via a stored-procedure sink for upserts.

**Step 4 — Test the template standalone.**
Click **Debug** → a dialog pops up asking you to fill in the pipeline parameters manually (since there's no ForEach feeding it yet) → type in `I2/customers`, `customers.csv`, etc. → confirm the Copy activity succeeds and a file lands in `bronze/I2/customers/`.

**Step 5 — Save this as your reusable template going forward.** Everything from Subtopic 6 onward will call `PL_I2_CopyGeneric` rather than duplicating its Copy activity logic elsewhere.

### EDGE CASES & Gotchas
- **Pipeline parameters are immutable during a run** — unlike Variables (`Set Variable` activity), you cannot reassign a pipeline parameter's value mid-run. If you need a value that changes as the pipeline executes, use a **Variable**, not a parameter. Interview trap: "what's the difference between a pipeline Parameter and a pipeline Variable?" — Parameters = input, read-only, set at invocation. Variables = internal state, mutable during the run.
- **No parameter type coercion safety net** — if the control table stores `WriteBehavior` as text and you typo `'OverWrite'` vs `'Overwrite'`, ADF will not error at design time; it'll either silently no-op or throw a runtime expression/activity error deep in the run. Always validate control-table values against an allowed list (a `CHECK` constraint in SQL, or a validation `If Condition` activity early in the pipeline) rather than trusting free text.
- **Debug-run parameter defaults vs triggered-run parameter defaults** — default values you set on the Parameters tab are used both when you manually Debug without supplying values AND as a fallback if a trigger doesn't pass a value; this can mask a bug where a caller forgot to pass a required parameter, because it'll "just work" using the default in dev but may be wrong data in a different environment. Best practice: never rely on defaults for anything that must always be explicitly supplied by the caller — leave sensitive defaults blank and let missing-required-parameter validation fail loudly.
- **Parameter names are case-sensitive in expressions** (`pipeline().parameters.pSourceFolderPath` must match exactly) but ADF Studio's UI autocomplete mostly protects you here — the risk is higher when you hand-edit pipeline JSON directly.
- **Max 50 parameters per pipeline** — rarely hit, but shows up in "scaling" interview questions; if you're near it, it's usually a sign you should be passing a single structured JSON object parameter instead of dozens of scalar ones (ADF parameters do support type `Object`/array for exactly this reason).

---

## Subtopic 5 — Config-Driven Ingestion Framework Pattern

### WHAT
This is the point where Subtopics 1–4 are wired together into one coherent, running framework: **Control table → Lookup → ForEach → (per item) invoke the parameter-driven template, passing that row's config values as parameters.** "Config-driven" specifically emphasizes that *no part of the ingestion logic branches based on hardcoded table names* — every decision the framework makes is a lookup into that row's column values.

### WHY
This is the payoff subtopic — it's the actual architecture pattern that answers the module's stated goal ("stop building one pipeline per table"). Production data platforms at companies ingesting from dozens-to-hundreds of source systems (Snowflake, Databricks, ADF, Fivetran shops alike) run almost exactly this shape of framework as their ingestion backbone. Getting this pattern solid is one of the highest-leverage things you can learn in the entire ADF curriculum — it's very frequently the "design a system" interview question for a Data Engineer II/III role.

### WHERE ELSE
- This is literally what Microsoft's own "Copy Data Tool: metadata-driven copy task" wizard auto-generates for you (Manage/Author → **Copy Data tool** → "Metadata-driven copy task" option) — worth knowing this exists as an accelerator, though building it manually (as you're doing) teaches you what's actually happening under the hood, which the wizard hides.
- Fabric Data Factory (the successor product) uses this identical pattern for its "Copy Job" and pipeline templates.
- Any "config-as-code" system: Kubernetes manifests driving deployments, Ansible inventory files driving playbook runs — same "declare desired state in data, let a generic engine reconcile it" philosophy.

### HOW — build it step by step

**Step 1 — Return to `PL_I2_MetadataDrivenIngestion`** (from Subtopic 2). Go inside `FE_ForEachTable`'s scope (pencil icon).

**Step 2 — Remove the placeholder Set Variable/Wait activity** you added in Subtopic 2 for testing.

**Step 3 — Add an Execute Pipeline activity.**
Expand **General** activities → drag **Execute Pipeline** into the ForEach scope → rename `EXEC_CopyGeneric`.
- **Settings** tab → Invoked pipeline: `PL_I2_CopyGeneric`.
- **Wait on completion**: check this box (so the parent ForEach iteration doesn't mark "success" before the child actually finishes — leaving this unchecked is a common bug that makes pipelines look like they succeeded when child copies are still silently running or failing).
- Under **Parameters**, ADF Studio auto-lists every parameter `PL_I2_CopyGeneric` declared. Bind each to the current control-table row:
  - `pSourceContainer` → `@item().SourceContainer`
  - `pSourceFolderPath` → `@item().SourceFolderPath`
  - `pSourceFileName` → `@item().SourceFileName`
  - `pTargetContainer` → `@item().TargetContainer`
  - `pTargetFolderPath` → `@item().TargetFolderPath`
  - `pWriteBehavior` → `@item().WriteBehavior`

**Step 4 — Debug the full parent pipeline.** Watch the Output pane: you should see `LKP_GetActiveTables` return 5 rows, then `FE_ForEachTable` spawn 5 iterations, each calling `EXEC_CopyGeneric`, each landing a file in `bronze/I2/<table>/`.

**Step 5 — Verify results in storage.** Go to `stadflearningdev` → `bronze` container → confirm all 5 folders (`I2/customers`, `I2/products`, `I2/orders`, `I2/suppliers`, `I2/employees`) now contain a copied CSV.

**Step 6 — (Optional but recommended) write back run status to the control table.** Add a **Stored Procedure** or **Script** activity after `EXEC_CopyGeneric` (still inside the ForEach, on its "On Completion" or split "On Success"/"On Failure" paths) that updates `LastRunStatus`, `LastRunStartTime`, `LastRunEndTime` on that row using `@item().ControlId` in the `WHERE` clause. This closes the loop and gives you self-service observability directly in the control table (a huge deal for support teams — "which tables failed last night" becomes a `SELECT` instead of a log dive).

### EDGE CASES & Gotchas
- **"Wait on completion" unchecked is a silent trap** — the parent pipeline will report the ForEach iteration as successful the instant the child pipeline is *triggered*, not when it *finishes*. Any downstream activity that assumes the copy is done (e.g., a "send success email") would fire prematurely.
- **Execute Pipeline invocation counts against Activity/second throttling limits** — ADF has factory-level limits on concurrent pipeline runs (default 10,000 concurrent, but concurrent *Execute Pipeline*-spawned child runs inside one parent can hit lower practical ceilings around 100–1,000 depending on region/tier); at genuinely large table counts this interacts with the Scaling subtopic (9) — you may need to throttle `batchCount` more conservatively than "5" once you go from 5 tables to 500.
- **Debugging is two-hops-deep** — when `EXEC_CopyGeneric` fails, the parent pipeline's Output pane shows only "Execute Pipeline failed"; you must click through to the **child pipeline run** (there's a link/icon in the output row) to see the actual Copy activity error. New users often waste time staring at the parent's generic failure message.
- **Status write-back activities must be idempotent** — if the pipeline is rerun (e.g., after a partial failure), make sure your status-update `UPDATE` statement doesn't assume it's the first run for that `ControlId`; use `UPDATE ... SET ... WHERE ControlId = @item().ControlId`, not an `INSERT`, or you'll get duplicate audit rows.
- **A row with bad/missing config data will fail that one iteration only** (in parallel mode) — good news for resilience, bad news if you don't have alerting, because 4 tables can succeed silently while 1 fails and nobody notices without monitoring (see Subtopic 8 for maintenance strategy, which should include a "look for failed rows" step).

---

## Subtopic 6 — Pipeline Template Reuse Across Sources

### WHAT
This subtopic is about proving — and hardening — that `PL_I2_CopyGeneric` genuinely works as a **template across heterogeneous sources**, not just across multiple files of the identical shape. "Reuse across sources" means: the same template pipeline should be callable whether the source is a delimited file in ADLS, a table in Azure SQL DB, a JSON file, or (later modules) a REST API — by having the *dataset* swapped/parameterized appropriately, while the *pipeline* stays untouched.

### WHY
A framework that only works for "many CSVs that look alike" is a narrow win. A framework that survives "today it's 5 CSVs, tomorrow someone adds a SQL table source, next month someone adds a partner's REST API" is the actual production-grade version — and this is what separates a junior "I made ForEach work once" implementation from a senior "I designed an extensible ingestion platform" implementation, which is exactly the distinction a hiring panel is listening for.

### WHERE ELSE
- Data virtualization / federation layers (Presto, Trino, Denodo) — one query engine, pluggable connectors per source type, same idea of "one execution engine, many source adapters."
- ORMs (SQLAlchemy, Entity Framework) — one code path, different database dialects underneath, achieved via a pluggable driver/dialect abstraction — directly analogous to swapping Linked Service *type* while keeping pipeline logic constant.
- Kafka Connect — one Connect framework, dozens of interchangeable source/sink connector plugins.

### HOW — build it step by step

**Step 1 — Add a second control-table row family representing a different source type.** For practice, insert a 6th row that models a **SQL-to-file** copy scenario (even reusing your control-table's own database as a pretend "source system" is fine for practice purposes):

```sql
INSERT INTO dbo.PipelineControlTable
 (SourceSystem, SourceType, SourceSchemaName, SourceTableName,
  TargetContainer, TargetFolderPath, WriteBehavior, IsActive, Priority)
VALUES
 ('SQL_ControlDB','Sql','dbo','PipelineControlTable','bronze','I2/controltable_snapshot','Overwrite',1,60);
```

**Step 2 — Extend `PL_I2_CopyGeneric` to branch on `SourceType`.**
Because a SQL source and a file source need genuinely different Copy-activity source configuration (SQL query vs. file path), add an **If Condition** activity at the top of the pipeline:
- Expression: `@equals(pipeline().parameters.pSourceType, 'Sql')`
- **True branch**: a Copy activity using a *generic parameterized SQL dataset* (`DS_SQL_Generic`, built the same way as Subtopic 3 but for SQL tables — parameters `p_SchemaName`, `p_TableName`) as Source, generic ADLS dataset as Sink.
- **False branch**: your existing file-to-file Copy activity from Subtopic 4.

Add `pSourceType`, `pSourceSchemaName`, `pSourceTableName` to the pipeline's Parameters tab, and map them from `@item()` in the parent's `EXEC_CopyGeneric` call (Subtopic 5, Step 3) alongside the existing parameters.

**Step 3 — Re-run the full parent pipeline.** All 6 rows should now process correctly — 5 via the file branch, 1 via the SQL branch — through the exact same parent orchestration and exact same child template pipeline.

**Step 4 — Export this as your first real git-tracked framework artifact** (see git steps at the end of Part 3).

### EDGE CASES & Gotchas
- **If Condition branches can each only contain activities, not further parameter declarations** — all type-specific parameters must be declared once at the top-level pipeline Parameters tab, even though only one branch uses them per run; this is normal and not a design flaw, just something that surprises people expecting branch-scoped parameters.
- **Too many source-type branches inside one template pipeline becomes its own sprawl problem** — once you have more than ~3–4 distinct source *shapes*, many real teams switch from "one big pipeline with many If-branches" to "one small dispatcher pipeline that Execute-Pipelines into a *per-source-type* template (`PL_CopyGeneric_File`, `PL_CopyGeneric_Sql`, `PL_CopyGeneric_Rest`)" — effectively nesting the pattern one level deeper. Know both variants; which one is "correct" is a design tradeoff interviewers like to probe ("how would you decide?").
- **Schema drift across "similar" sources breaks the illusion of genericness** — a generic Copy activity with **no explicit schema/column mapping** (letting ADF do schema-on-read passthrough) works great until two sources you're treating identically actually have incompatible column orders/types; always test with intentionally *different* schemas (as your 5 practice CSVs already are) rather than 5 copies of the same file, which is why the practice target insists on 5+ **distinct** tables, not 5 duplicates.
- **Not every "variation" belongs in the control table** — a common over-engineering mistake is adding a control-table column for something that's actually a one-off exception, bloating the schema. A good heuristic: if a config dimension applies to more than ~20% of your rows, it belongs as a column; if it's truly one table with a weird one-off requirement, a small hardcoded exception path (or a separate "override" table joined in) is more maintainable than a control table with 40 mostly-NULL columns.

---

## Module I2 Progress Tracker (End of Part 2)

| # | Subtopic | Status |
|---|---|---|
| 1 | Control table design (source/target metadata) | ✅ Done |
| 2 | ForEach over a metadata-driven config table | ✅ Done |
| 3 | Dynamic linked service & dataset referencing | ✅ Done |
| 4 | Parameter-driven pipeline templates | ✅ Done |
| 5 | Config-driven ingestion framework pattern | ✅ Done |
| 6 | Pipeline template reuse across sources | ✅ Done |
| 7 | Lookup + ForEach fan-out pattern | ⬜ Remaining |
| 8 | Metadata table maintenance strategy | ⬜ Remaining |
| 9 | Scaling the pattern to 100s of tables | ⬜ Remaining |

**Resources/artifacts added this part:** `PL_I2_CopyGeneric` (reusable template pipeline), `DS_ADLS_Generic_Sink_CSV`, `DS_SQL_Generic`, `EXEC_CopyGeneric` wired inside the ForEach, 6th control-table row (SQL source type), If-Condition branch by `SourceType`.

### ➡️ To continue, paste this back to me:

> Continue Module I2, Part 3 of 3 (final part). Already covered: Control table design, ForEach over metadata config table, Dynamic linked service & dataset referencing, Parameter-driven pipeline templates, Config-driven ingestion framework pattern, Pipeline template reuse across sources. Remaining subtopics: Lookup + ForEach fan-out pattern; Metadata table maintenance strategy; Scaling the pattern to 100s of tables. Also give me the end-of-module git/export steps, cleanup steps, and the full mastery check.
