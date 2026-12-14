# Module I1 — Mapping Data Flows: Advanced Transformations
## Part 3 of 3 (Final Part)

*(Continuing from Parts 1 & 2 — Window, Pivot/Unpivot, Rank, Surrogate Key, Flatten, Parse, Conditional Split, Alter Row, Assert, Cast are already covered.)*

---

# SUBTOPIC 11 — Schema Drift Handling & Auto-Mapping

### 1. WHAT
**Schema drift** is ADF's term for a Data Flow's ability to **gracefully accept source columns it wasn't explicitly designed for** — new columns appearing, columns disappearing, or column order changing between runs — **without redesigning the data flow**. **Auto-mapping** is the companion sink-side behavior: automatically mapping all incoming columns (known and drifted) to the sink by name, instead of a fixed, explicit column-by-column mapping.

### 2. WHY
Upstream source systems (especially SaaS APIs, partner file drops, and evolving application databases) **add or rename fields over time without notice**. In rigid ETL, this breaks pipelines the moment the schema changes. Enabling schema drift means your Data Flow **survives minor upstream changes automatically**, and — critically — lets you **capture new/unexpected columns** (e.g., via a Derived Column using `byName()`/`byPosition()` functions to reference drifted columns you didn't originally design for) instead of just dropping them.

### 3. WHERE ELSE
- Spark's schema-on-read + `mergeSchema` option for Parquet — same underlying philosophy of tolerating evolving schemas.
- Delta Lake's **schema evolution** (`mergeSchema` on write) — you'll meet this directly in I4+ Databricks modules; ADF's Schema drift is the no-code precursor to that concept.
- Any "raw/bronze" ingestion layer in a medallion architecture is designed around tolerating schema drift by definition — clean/strict schemas only get enforced later, at the silver/gold layer.

### 4. HOW
1. **On the Source transformation** → **Source options** (or **Projection**) tab → check **"Allow schema drift"**. This tells the Source to accept any columns present at runtime, not just the ones in its originally-imported projection/schema.
2. Optionally check **"Infer drifted column types"** — without this, drifted (unrecognized) columns are treated as generic `string` type; with it, ADF attempts to infer a proper type for new columns at runtime (small performance cost, since it requires sampling data).
3. **Referencing drifted columns inside transformations**: since drifted columns aren't in your fixed schema list, you reference them with special expression functions in a Derived Column or Select:
   - `byName('ColumnName')` — get a drifted column's value by exact name.
   - `byPosition(n)` — get a value by ordinal position.
   - `$$` — represents "all columns," useful in a Select transformation's rule-based mapping to pass through every column, known or drifted, without listing them individually.
4. **On the Sink transformation** → **Mapping** tab → switch from **Fixed mapping** to **Auto mapping** (toggle at the top of the Mapping tab). This makes the sink accept and write **whatever columns arrive**, matched **by name** — required if you want drifted columns to actually reach the destination rather than being silently dropped at the last mile.
5. **Rule-based mapping** (a middle ground): in transformations like **Select**, you can write pattern-based mapping rules (e.g., "map every column whose name matches a regex," or "map all columns except X and Y") — useful when you want most of the benefit of auto-mapping but still want to exclude a few known sensitive/irrelevant columns.

**Sample scenario dataset** — simulate drift by using two versions of the same file across two debug runs:

`customers_v1.csv`:
```csv
CustomerID,Name,City
C1,Alice,Hyderabad
C2,Bob,Pune
```

`customers_v2.csv` (simulates an upstream schema change — a new column appeared, order changed):
```csv
CustomerID,Name,City,LoyaltyTier
C1,Alice,Hyderabad,Gold
C2,Bob,Pune,Silver
```
Point your Source at `customers_v1.csv` first, debug, confirm output. Then swap the file reference to `customers_v2.csv` **without changing the data flow design** and re-run — with schema drift + auto-mapping enabled, `LoyaltyTier` should flow through automatically; without it, you'd need to manually re-import the schema and re-map.

### 5. EDGE CASES & gotchas
- **Schema drift ≠ "no schema management needed."** It's specifically for tolerating *minor, additive* changes gracefully. A wholesale restructuring of the source (e.g., splitting one file into three, or a completely renamed primary key) still requires redesigning the flow. Don't oversell drift-handling as a substitute for real schema governance/communication with upstream teams.
- **Performance cost of "Infer drifted column types"**: type inference requires ADF to sample actual data at runtime rather than trusting a pre-defined schema — on very wide or very large drifted datasets this adds meaningful debug/run overhead; only enable it if you actually need typed drifted columns downstream, otherwise treating drifted columns as generic strings (default) is faster.
- **Auto-mapping by name is exact-match, case-sensitive** in most sink types — a drifted column named `loyaltytier` won't auto-map to a target column named `LoyaltyTier`; naming consistency between source and sink remains important even with drift enabled.
- **Strongly-typed/schema-enforced sinks** (a SQL table with a fixed DDL, or a Delta table without `mergeSchema` semantics) will **reject or ignore drifted columns that don't already exist as target columns**, regardless of your Data Flow's own drift settings — schema drift on the Source/flow side does not automatically alter your target table's DDL; you still need a separate process (or manual `ALTER TABLE`) to accept genuinely new columns into a rigid sink schema. This is a classic "why isn't my new column showing up in SQL" support ticket.
- Common interview question: **"What's the difference between schema drift and auto-mapping?"** — Schema drift is a **Source-side** setting (what the flow is willing to *read* and carry through); auto-mapping is a **Sink-side** setting (how the flow decides what to *write* and where). You typically need **both** enabled together to get true end-to-end drift tolerance.

---

# SUBTOPIC 12 — Parameterized Data Flows (parameters from pipeline)

### 1. WHAT
**Data Flow parameters** let you define **placeholder values** (strings, integers, booleans, arrays, or complex objects) inside the data flow's design — like `p_StartDate`, `p_SourceContainerPath`, `p_MinAmountThreshold` — that get their **actual values supplied at run time by the calling pipeline's Data Flow activity**, rather than being hardcoded into the flow.

### 2. WHY
This is what makes a data flow **reusable across environments and runs** instead of a one-off script:
- **Environment portability**: the same data flow design can point at `dev`, `test`, and `prod` storage paths just by changing the parameter value passed in from the pipeline (which itself typically reads from **pipeline parameters / Global Parameters / Key Vault**, not hardcoded).
- **Incremental load windows**: pass `WindowStart`/`WindowEnd` dates from an upstream Lookup or trigger's scheduled time into the flow's filter logic, so the same flow processes "yesterday's data," "this month's data," etc., without redesign.
- **Dynamic thresholds**: business rules like "flag amounts over X" can be tuned per environment/run without redeploying the flow.

### 3. WHERE ELSE
- Regular ADF **pipeline parameters** — the same concept one layer up (you covered this in Module A3); Data Flow parameters are the equivalent mechanism *inside* a data flow.
- Functions/stored procedures accepting input arguments — same "don't hardcode, parameterize" software engineering principle.
- Databricks notebook **widgets/parameters** passed from a calling ADF pipeline — you'll do this exact pattern again in I4+.

### 4. HOW
1. Open your Data Flow → click the empty canvas area (not on a specific transformation) → **Parameters** tab at the bottom of the configuration panel.
2. Click **+ New** → define:
   - **Name** (e.g., `pMinAmount`)
   - **Type** (string, boolean, integer, array, etc.)
   - **Default value** (used only when debugging the data flow standalone, ignored once called properly from a pipeline)
3. **Use the parameter inside the flow**: in any transformation's expression box (Filter condition, Derived Column, Conditional Split, etc.), reference it with `$pMinAmount` (dollar-sign prefix distinguishes data flow parameters from regular columns).
4. **Wire it up from the calling pipeline**:
   - Add/open a **Data Flow activity** in your pipeline.
   - Go to its **Parameters** tab (on the activity, not the flow design surface) — every parameter you defined inside the data flow appears here.
   - Set each one's value using a **pipeline expression** — e.g., `@pipeline().parameters.MinAmount`, `@formatDateTime(pipeline().TriggerTime,'yyyy-MM-dd')`, or a value from a preceding **Lookup**/**Set Variable** activity.
5. **Dataset parameters vs. Data Flow parameters**: don't confuse the two — a **dataset** can also be parameterized (e.g., a parameterized file path), and you'd pass pipeline values into the **dataset's** parameters via the **Source/Sink transformation's dataset properties** inside the data flow, which is a *different* configuration surface than the Data Flow's own top-level Parameters tab. Production flows commonly use **both together** (a parameterized dataset for *where* to read/write, plus data flow parameters for *business logic values* like thresholds and dates).

### 5. EDGE CASES & gotchas
- **Debug mode uses default values**, not pipeline-supplied ones — if you're debugging the data flow standalone (not via a full pipeline run) and forget this, you may be confused why changing pipeline parameters doesn't seem to affect your debug preview; always double check whether you're testing the flow standalone (defaults apply) or via **Pipeline debug / Trigger now** (real passed-in values apply).
- **Type mismatches** between what the pipeline passes and what the data flow parameter expects (e.g., pipeline passes a string `"2024-01-05"` but the flow parameter is typed as `timestamp`) cause runtime failures — always match types carefully, or explicitly cast within the flow using `toTimestamp($pDateParam, 'yyyy-MM-dd')`.
- **Complex-type parameters** (arrays/objects) are supported but must be passed as **valid JSON strings** from the pipeline side and parsed appropriately inside the flow — a common gotcha when trying to pass, say, a list of allowed region codes.
- **Reusability payoff is the whole point** — a single well-parameterized "generic load" data flow, called by many different pipeline activities each supplying different parameter values (different source paths, different filter thresholds), is dramatically easier to maintain than 10 near-duplicate hardcoded flows. This is exactly the mindset tested in Subtopic 14 (Reusable/generic data flow patterns) — parameterization is the foundational technique that makes reusable patterns possible at all.

---

# SUBTOPIC 13 — Data Flow Debug Settings & Row Limits

### 1. WHAT
**Debug settings** control how ADF Studio behaves while you're **interactively designing and previewing** a data flow — including which debug cluster size/TTL is used (covered in Part 1's cost warning), and crucially, **row limits and source sampling** that let you preview transformation results on a **small subset of data** instead of your full production volume while you build.

### 2. WHY
Iterating on transformation logic against your **full multi-million-row production dataset** during design/debugging would be slow and expensive (remember: debug mode bills per vCore-hour for the whole session). Row limits and sampling let you **design against a fast, cheap, representative slice** of data, catching logic errors quickly, before ever running the full flow against full volume in a scheduled/triggered pipeline run.

### 3. WHERE ELSE
- Spark's `.limit(n)` / `.sample()` methods used constantly during interactive notebook development — same underlying engineering discipline (never iterate against full data while still debugging logic).
- SQL developers running `SELECT TOP 100 *` while writing/testing a query before removing the limit for the real report.
- Any "dev mode uses a small fixture dataset" pattern across software engineering broadly.

### 4. HOW
1. **Turning on debug**: top of ADF Studio canvas → **Data flow debug** toggle → **ON**. Choose:
   - **Integration runtime**: usually `AutoResolveIntegrationRuntime`.
   - **Compute type / Core count**: pick the **smallest available size** for learning/dev work (per the cost warning in Part 1).
   - **Time to live (TTL)**: how long the cluster stays warm after your last debug action before auto-terminating — lower this (e.g., to the minimum allowed) while learning, to reduce accidental idle billing, then raise it later in real project work only if you're doing many rapid iterative debug runs back-to-back and want to avoid cold-start delay each time.
2. **Debug Settings** (separate small link/button near the debug toggle, or under the **Data flow debug** dropdown): here you configure, **per Source transformation**, a **row limit** for debug previews specifically — e.g., "only read the first 1,000 rows" — independent of your actual dataset size. This does NOT affect the real triggered pipeline run, only interactive debug preview sessions.
3. **Data preview tab**: on any transformation, click the **Data preview** tab in the configuration panel (requires debug mode ON) to see a live sample of what that transformation's output looks like at that point in the chain — this is your primary iterative-development tool; use it after adding every single transformation to catch mistakes immediately rather than discovering them at the end of a long chain.
4. **Staging linked service for large previews** (for very large sources where even a sample read is heavy, e.g., a huge Synapse/SQL DW source) — some sources require configuring a **staging storage location** used internally during debug to materialize sample data efficiently; ADF Studio will prompt for this if required for your specific source type.

### 5. EDGE CASES & gotchas
- **Row limits apply to debug/preview only — never to your actual production pipeline run.** A very common early confusion: "why did my scheduled pipeline process way more rows than what I saw in debug preview?" — because debug row limits are a design-time convenience, completely separate from the real Data Flow activity execution, which always processes the full dataset (unless you've explicitly parameterized a row-count/date-window filter into the flow's actual logic, which is a different thing entirely from the debug-only row limit setting).
- **Idle debug clusters keep billing** until TTL expires or you explicitly click **Stop** — this is the single most common way beginners rack up unexpected ADF learning-environment charges; make "Stop Data flow debug" a genuine end-of-session habit, the same way you'd close a running VM.
- **Data preview does not reflect Sink-side effects** — the preview shows you transformation logic results, but it does **not actually write anything** to your sink, even if a Sink transformation is present in the chain; you must do a real **pipeline debug run** (or trigger the pipeline) to actually test end-to-end writes.
- **Debug session state can go stale** if you change a Source dataset's underlying schema externally (e.g., you added a column to the source file) — you may need to explicitly **re-import projection/schema** on the Source and/or restart the debug session to see updated results.

---

# SUBTOPIC 14 — Reusable / Generic Data Flow Patterns

### 1. WHAT
This is a **design discipline**, not a single UI feature: building data flows so that **one flow handles many similar loading scenarios** via parameterization (Subtopic 12), schema drift (Subtopic 11), and generic/metadata-driven logic — instead of hand-building a near-duplicate data flow for every single table or source file.

### 2. WHY
Real data platforms often need to ingest **dozens or hundreds of similarly-shaped source tables/files** (e.g., every table in a source database, or every daily partner file drop). Building one bespoke data flow per table doesn't scale from a maintenance perspective — a single bug fix would need to be replicated N times. A **generic, parameterized "load any table" pattern**, driven by a **control/metadata table** and a wrapping **ForEach pipeline** (which you already learned in Module A3), is the standard senior-engineer approach.

### 3. WHERE ELSE
- This is the **metadata-driven ELT framework** pattern used across the industry (dbt's model-generation macros, Databricks' Auto Loader with generic ingestion notebooks, and commercial tools like Matillion/Talend all converge on the same idea): **describe *what* to load in a config table, and have one generic engine do the loading.**
- Enterprise data platforms almost universally build exactly this kind of framework rather than one-pipeline-per-table, precisely because of the maintenance argument above.

### 4. HOW — building the pattern
1. **Design the generic Data Flow** using everything from this module:
   - Source with **schema drift enabled** (Subtopic 11) and a **parameterized dataset** (file path / table name driven by a pipeline parameter).
   - **Parameters** (Subtopic 12) for things like: source path, target table name, key column name(s), incremental filter column/date.
   - Generic transformations that work regardless of the specific table's business columns — e.g., a **Surrogate Key** step, an **Alter Row upsert** step keyed dynamically off a parameter-driven key column (using `byName($pKeyColumnName)` in expressions to reference a column whose *name* itself is a parameter — this is the real trick that makes true genericity possible), and a **Sink with auto-mapping** enabled so it writes whatever columns are present without a hardcoded column list.
2. **Build a metadata/control table** (a small CSV or SQL table) listing every table/file to process, one row per source, with columns like: `SourceName, SourcePath, TargetTable, KeyColumn, IncrementalColumn, IsActive`.
3. **Wrap it in a pipeline** (reusing skills from Module A3): a **Lookup activity** reads the control table → a **ForEach activity** iterates each row → inside the ForEach, a **Data Flow activity** calls your generic flow, passing that row's metadata values in as the Data Flow's parameters.
4. This single pipeline + single generic data flow now handles **every table listed in the control table** — adding a new table to ingest becomes "add one row to a config table," not "build a new data flow."

**Sample control-table dataset** (`ingestion_control.csv`):
```csv
SourceName,SourcePath,TargetTable,KeyColumn,IsActive
Customers,raw/generic/customers.csv,DimCustomer,CustomerID,true
Products,raw/generic/products.csv,DimProduct,ProductID,true
Orders,raw/generic/orders.csv,FactOrder,OrderID,false
```
(Notice the `IsActive` flag — a standard pattern for temporarily disabling a source from the ForEach loop without deleting its config row; filter the Lookup's output or add an `If Condition` inside the ForEach checking `IsActive == true`.)

### 5. EDGE CASES & gotchas
- **Genericity has real limits**: sources with genuinely different transformation *logic* (not just different column names) — e.g., one table needs a Flatten and another doesn't — either need to be **excluded from the generic pattern** and handled with a bespoke flow, or the generic flow needs **conditional branches** (Conditional Split, Subtopic 7) driven by a metadata flag to apply optional steps only when needed. Don't over-engineer a single "god flow" trying to handle every possible transformation combination — that becomes its own maintenance nightmare. Senior judgment call: **generic for the 80% common case, bespoke flows for true outliers.**
- **`byName()`-driven dynamic key columns** only work reliably when schema drift is properly enabled and the referenced column name genuinely exists at runtime — a metadata table row with a typo'd `KeyColumn` value fails silently or errors confusingly; validate your control table data quality (ironically, an `Assert`, Subtopic 9, applied to the control table itself in the Lookup step is a nice touch some teams add).
- **Interview framing**: this pattern (metadata-driven, parameterized, one generic pipeline+flow for many sources) is exactly what interviewers mean when they ask **"how would you design an ingestion framework for 200 source tables without building 200 pipelines?"** — be ready to describe this control-table + ForEach + parameterized Data Flow architecture confidently and specifically, since it's one of the most common ADF architecture interview questions at the intermediate/senior level.
- **Parallelism trade-off**: ForEach activities support a **"Batch count"** setting for concurrent iterations — running your generic pattern with high parallelism speeds up multi-table loads but multiplies **concurrent Data Flow debug/execution clusters spinning up simultaneously**, which multiplies cost proportionally; tune batch count deliberately, don't just max it out.

---

## Module I1 Progress Tracker — Part 3 of 3 (Final)

| Subtopic | Status |
|---|---|
| 1–10 (all Part 1 & Part 2 subtopics) | ✅ Done |
| 11. Schema drift handling & auto-mapping | ✅ Done |
| 12. Parameterized data flows | ✅ Done |
| 13. Data flow debug settings & row limits | ✅ Done |
| 14. Reusable/generic data flow patterns | ✅ Done |
| Module Mastery Check | ✅ Below |

---

# MODULE I1 MASTERY CHECK

## Recap — every subtopic covered (self-check nothing was skipped)
1. Window transformation (rank, dense rank, lag/lead) — row-relative computation without collapsing rows.
2. Pivot & Unpivot transformation — rows↔columns reshaping.
3. Rank transformation — dedicated whole-stream ranking shortcut.
4. Surrogate Key transformation — system-generated warehouse keys.
5. Flatten transformation — exploding nested arrays into rows.
6. Parse transformation — unwrapping embedded JSON/XML/delimited text from a string column.
7. Conditional Split transformation — mutually exclusive row routing.
8. Alter Row — Insert/Update/Delete/Upsert row-level DML marking.
9. Assert transformation — declarative per-row data-quality tagging.
10. Cast transformation — explicit typed conversion with trapped errors.
11. Schema drift handling & auto-mapping — tolerating source schema changes end-to-end.
12. Parameterized data flows — reusable flows driven by pipeline-supplied values.
13. Data flow debug settings & row limits — cheap, fast interactive iteration.
14. Reusable/generic data flow patterns — metadata-driven, one-flow-many-tables architecture.

If any of the above feels unfamiliar, re-read that subtopic's section before attempting the practice questions.

## 12 Unseen Scenario-Based Practice Questions (no answers shown — self-test)
1. You need the **3 most recent orders per customer**. Which transformation(s) do you chain together, and what specific frame/sort settings do you use?
2. A wide Excel export has columns `Q1_Revenue, Q2_Revenue, Q3_Revenue, Q4_Revenue`. Design the exact transformation and settings to turn this into a long `Quarter, Revenue` table.
3. Explain, with reference to Spark's execution model, why forgetting a Sort condition on a Window transformation produces non-deterministic `lag()` results.
4. You add a Surrogate Key transformation to a dimension load that runs nightly, appending to an existing table. What's wrong with just leaving "Start value" at its default of 1 every run, and what's the correct architectural fix?
5. A REST API source returns one JSON document per customer, each containing an array of `Addresses`. Some customers have zero addresses. Design the Flatten configuration that avoids silently losing those customers from your output.
6. What is the exact difference in behavior between the standalone Rank transformation and a Window transformation configured with `rank()`, specifically regarding grouping?
7. You're asked to build an Assert rule that fails the entire pipeline immediately if any `OrderID` is duplicated, but only flags (without failing) rows with a negative `Amount`. Describe the two separate Assert configurations needed.
8. A Cast transformation is failing silently and dropping rows to NULL instead of trapping errors. What setting did the engineer forget to enable, and how would you have caught this in Data preview?
9. Design an Alter Row + Sink configuration for a true upsert into an Azure SQL DB dimension table, including what must precede the Alter Row transformation to determine Insert vs Update, and what must be configured on the Sink's Settings tab.
10. Your source system just added a new column that your data flow wasn't designed for, and it's currently being silently dropped before it reaches the sink. Name the two separate settings (one on Source, one on Sink) you must both enable to fix this, and explain why both are needed.
11. You need the same data flow to load 15 different source tables nightly, each with a different key column name. Describe the parameterization technique (including the specific expression function) that lets a single Alter Row/Exists comparison work generically across all 15 key columns.
12. During debugging, you set a debug row limit of 500 rows on your Source, verify your transformation logic looks correct in Data Preview, then trigger the actual pipeline — but it runs against millions of rows and takes an hour. Was this expected behavior? Explain why or why not.

*(Optional stretch questions 13–15, cross-subtopic integration:)*
13. Design the full column/transformation order for a single flow that: parses an embedded JSON payload column, casts its extracted fields to correct types, asserts a non-null business key, flattens a nested line-items array, and finally upserts into a fact table. State the order and justify it.
14. Why is "Assert transformation" specifically called out as unsupported if your organization later migrates this flow's logic to Microsoft Fabric Dataflow Gen2 — what does that imply about vendor lock-in risk in visual ETL tools generally?
15. A batch-count-15 ForEach wrapping a generic parameterized Data Flow activity is launching 15 concurrent Data Flow debug-equivalent execution clusters in production. What's the cost/reliability trade-off here, and what setting would you tune first to manage it?

## Practice Target — build these two artifacts

### Artifact 1 — 30–35 advanced Data Flow exercises
Work through small, focused data flows exercising each subtopic in isolation using the sample datasets provided across Parts 1–3 (roughly 2–3 exercises per subtopic naturally covers the 30–35 target): e.g., "rank orders per customer," "unpivot then re-pivot the wide sales file," "flatten the nested order-lines JSON keeping empty-array parents," "assert uniqueness and positivity on the quality dataset," "cast the raw-text-types file with type-check assertions on," etc.

### Artifact 2 — 2 SCD-style transformation pipelines
Build these two end-to-end pipelines as your capstone-for-this-module deliverables:
- **Pipeline A — SCD Type 1 (overwrite-in-place) upsert**: Source (`dim_customer_incoming.csv`) → Exists check against current target → Alter Row (Insert new / Update changed) → Sink to a SQL DB or Delta-style target table with upsert enabled, keyed on `CustomerID`. Verify: re-running with `dim_customer_existing.csv` vs `dim_customer_incoming.csv` correctly inserts C3, updates C1's city, and leaves C2 unchanged.
- **Pipeline B — SCD Type 2 (historical versioning)**: extend Pipeline A so that instead of overwriting C1's city in place, a **new row** is inserted for C1 with a new Surrogate Key, an `EffectiveDate`, and an `IsCurrent` flag, while the prior C1 row is Updated to set `IsCurrent = false` and an `EndDate`. This requires combining Surrogate Key + Alter Row (both Insert and Update policies firing for related-but-different rows in the same run) + Derived Column for the flag/date bookkeeping — the hardest single exercise in this module, deliberately.

## "You are ready for the next module if..." checklist
- [ ] You can explain, without looking it up, the exact tie-handling difference between `rank()`, `denseRank()`, and `rowNumber()`.
- [ ] You can build a working Pivot and a working Unpivot from scratch on a blank canvas in under 10 minutes each.
- [ ] You understand why Surrogate Key values are increasing-but-not-necessarily-gapless on a distributed engine.
- [ ] You can flatten a nested JSON array and correctly decide/configure empty-array behavior without guessing.
- [ ] You can explain the Parse → Cast → Assert chain and why each step exists before the next.
- [ ] You've successfully built at least one real Alter Row–based upsert into a real sink (not just discussed the theory).
- [ ] You know, cold, which settings are Source-side (schema drift) vs Sink-side (auto-mapping), and why both are required together.
- [ ] You can describe the metadata-driven "one generic flow, many tables" architecture well enough to answer it as an interview question.
- [ ] You have successfully stopped Data Flow Debug mode after every single session in this module (check your Azure billing/cost analysis for `rg-adf-learning` to confirm no runaway charges).
- [ ] Both SCD-style practice-target pipelines run successfully end-to-end against your sample data.

If any box is unchecked, revisit that subtopic's HOW section and redo the relevant exercise before starting Module I2.

---

## End-of-Module Cleanup (do this now to stop billing)
1. **Stop Data Flow Debug**: top of ADF Studio → **Data flow debug** toggle → **Stop**. Confirm the debug cluster status shows "Stopped," not just "closed tab."
2. **Delete any test containers/paths** created purely for this module's throwaway experiments (keep the `raw/I1-mapping-dataflows-advanced/` folder itself if you want the sample files preserved for review, but remove any duplicate scratch containers):
   ```bash
   az storage fs directory delete \
     --file-system raw \
     --name "I1-mapping-dataflows-advanced/scratch-test" \
     --account-name stadflearningdev --yes
   ```
3. If you created a **test Azure SQL DB** for the Alter Row/upsert exercises, **pause or scale it to the lowest tier** (or delete it if it was purely throwaway):
   ```bash
   az sql db update --resource-group rg-adf-learning \
     --server <your-sql-server-name> --name <your-test-db-name> \
     --edition GeneralPurpose --family Gen5 --capacity 1
   ```
   (Serverless-tier SQL DBs auto-pause on idle by default — verify auto-pause is enabled if you used serverless, so you're not paying for idle compute between sessions.)
4. Double-check **Cost Management + Billing → Cost analysis**, scoped to `rg-adf-learning`, for the last 24–48 hours to confirm no unexpected Data Flow debug charges are still accruing.

## Git / GitHub — end of module export
1. In ADF Studio, **publish** your work (if Git-integrated, this is a commit to your collaboration branch; if not Git-integrated yet, export manually):
   - **Manage hub → ARM Template → Export ARM Template** for the data flows, pipelines, datasets, and linked services built this module.
2. Organize exported files locally into the module folder structure:
   ```
   modules/I1-mapping-dataflows-advanced/
     ├── arm-template/
     │   └── (exported ARM template files)
     ├── pipeline-json/
     │   └── (pipeline JSON definitions)
     ├── dataflow-json/
     │   └── (data flow JSON definitions)
     ├── sample-data/
     │   └── (all the inline CSV/JSON sample files from Parts 1–3)
     ├── README.md
     └── screenshots/
         └── (data preview screenshots for key exercises, especially the 2 SCD pipelines)
   ```
3. Write a short `README.md` for the module summarizing what was built (useful for your own portfolio/interview prep later — this becomes real evidence of hands-on work).
4. Commit and push:
   ```bash
   git add modules/I1-mapping-dataflows-advanced/
   git commit -m "I1: Mapping Data Flows advanced transformations - window/pivot/flatten/parse/alter row/assert/cast/schema drift/parameterization/generic patterns + 2 SCD pipelines"
   git push origin feature/I1-mapping-dataflows-advanced
   ```
5. Open a Pull Request from `feature/I1-mapping-dataflows-advanced` into `main`, review your own diff for completeness against the module folder structure above, then merge:
   ```bash
   git checkout main
   git pull origin main
   git merge --no-ff feature/I1-mapping-dataflows-advanced
   git push origin main
   ```

**Module I1 complete.** When ready, tell me to begin the next module on your roadmap (I2), and confirm whether the roadmap order should proceed as originally planned or if you want to revisit any skipped Basic-track modules (A4–A8) first — your memory shows Module A3 was still mid-progress before you jumped to I1, so worth deciding deliberately rather than by accident.
