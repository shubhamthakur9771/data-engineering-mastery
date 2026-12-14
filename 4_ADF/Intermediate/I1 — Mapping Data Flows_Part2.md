# Module I1 — Mapping Data Flows: Advanced Transformations
## Part 2 of 3

*(Continuing from Part 1 — Window, Pivot/Unpivot, Rank, Surrogate Key, Flatten are already covered.)*

> ⚠️ Reminder: Data Flow Debug billing is still active per the cost warning in Part 1 Section 0.1. If you stopped Debug at the end of your last session, restart it now (**Data flow debug** toggle at the top of ADF Studio) and remember to **Stop** it again at the end of this session.

---

# SUBTOPIC 6 — Parse Transformation (embedded JSON/XML text)

### 1. WHAT
The **Parse transformation** takes a **single string column** whose *value* happens to be embedded JSON, XML, or delimited text (e.g., a `Payload` column in a SQL table that stores raw JSON as text), and **parses it into proper structured columns** — as opposed to the Source transformation's own JSON parsing, which only works when the **entire file** is JSON/XML from the start.

### 2. WHY
This is extremely common with **event-driven and message-queue architectures**: a Kafka/Event Hub/Service Bus message often lands in a staging table as one column of raw text (because the ingestion layer didn't want to assume a schema). Or a relational table has a legacy `NVARCHAR(MAX)` column holding a JSON blob for extensibility. You need Parse to "unwrap" that text back into real, typed columns you can transform normally. It is functionally the opposite of **Stringify** (which turns structured columns back into a text blob — useful when writing to a sink that expects a single JSON string column, e.g., a `payload` column in an audit table).

### 3. WHERE ELSE
- Spark: `from_json()` function — direct equivalent.
- SQL Server: `OPENJSON()` — same conceptual operation in T-SQL.
- Log analytics / SIEM pipelines: parsing a raw log line's embedded JSON metadata field.
- IoT: a single "telemetry" column containing a JSON blob of sensor readings that varies per device type.

### 4. HOW
1. Add transformation → **Formatters** category → **Parse**.
2. **Parse settings**: choose the format — **JSON**, **Delimited text**, or **XML**.
3. **Column to parse**: pick the source string column (e.g., `PayloadJson`).
4. **Output column**: name a new column that will hold the parsed **complex type** (struct), OR check the option to parse it inline and project the fields — behavior differs slightly by ADF Studio version; the standard pattern is: Parse outputs a single **complex/struct column**, and you then use a **Select** or **Derived Column** transformation immediately after Parse to project individual fields out of that struct using dot notation (e.g., `ParsedPayload.CustomerID`), OR the Parse transformation's own mapping tab lets you define the target schema for the struct directly (click **"Define schema"** / import a sample JSON document to auto-infer the schema of the embedded string).
5. If the embedded structure itself contains **arrays**, chain a **Flatten** transformation right after Parse (this Parse → Flatten combo is one of the most common patterns in real pipelines: raw text column → structured nested object → flat rows).

**Sample inline dataset** (`raw_events.csv` — note `PayloadJson` is a plain string column):
```csv
EventID,PayloadJson
E1,"{""CustomerID"":""C1"",""Items"":[{""SKU"":""A1"",""Qty"":2}]}"
E2,"{""CustomerID"":""C2"",""Items"":[{""SKU"":""B2"",""Qty"":1},{""SKU"":""C3"",""Qty"":5}]}"
```

### 5. EDGE CASES & gotchas
- **Malformed embedded JSON/XML** (a truncated string, invalid escaping) causes that row's parse to fail — this is a prime candidate to pair with an **Assert transformation right after Parse** to catch and route bad rows rather than letting the whole data flow activity fail.
- **Schema inference limitation**: if you let ADF auto-infer the embedded schema from a sample document, and a **future row has additional/different fields**, those extra fields are silently dropped or the row errors, **depending on your schema drift settings** (see Subtopic 11) — always explicitly define the expected schema for embedded Parse in production rather than relying purely on auto-infer, since embedded-JSON schemas from upstream systems change without warning far more often than whole-file schemas.
- Parse vs. Source-level JSON parsing — a frequent interview trap: **"Why not just set the Source dataset format to JSON directly?"** Answer: because in this scenario, the **JSON is only one column's value inside a larger tabular row** (e.g., a SQL result set, or CSV with one JSON column) — the Source's own format setting parses the *entire file/record*, not an *individual cell's content*. Parse operates one level deeper.
- Character escaping in CSV-embedded JSON (as shown in the sample: doubled double-quotes `""`) is a classic source of "why is my JSON parsing failing" bugs — always verify your CSV quoting/escaping matches what the Parse transformation and upstream export tool expect.

---

# SUBTOPIC 7 — Conditional Split Transformation

### 1. WHAT
**Conditional Split** routes each incoming row down **exactly one of several output branches**, based on the **first matching condition** (evaluated top-to-bottom), similar to an `IF/ELSE IF/ELSE` chain or a SQL `CASE WHEN`, but for **entire row routing** rather than just a single computed column value.

### 2. WHY
Real pipelines constantly need to **branch data quality tiers, business rules, or destination routing** in a single pass rather than running the source multiple times:
- Route "valid" rows to a clean sink and "invalid" rows to a quarantine/error file.
- Route rows to **different target tables** based on a `RecordType` or `Region` column (multiplexing one stream into many sinks).
- Implement business logic like "VIP customers get one treatment, regular customers another," feeding two different downstream transformation chains.

### 3. WHERE ELSE
- SSIS "Conditional Split" transformation — nearly identical concept and even similar naming, if you've ever seen classic SSIS packages.
- Spark: multiple `.filter()` calls / `when/otherwise` chains achieve the same result programmatically.
- Retail: routing high-value vs. standard transactions to different fraud-check pipelines.

### 4. HOW
1. Add transformation → **Row modifier** / **Multiple Inputs/Outputs** category → **Conditional Split**.
2. Click **+ Add** to add a new branch/condition:
   - Name the branch (e.g., `HighValue`), write an **expression** (e.g., `Amount > 1000`).
   - Add as many branches as needed — **evaluated top to bottom**; the first branch whose condition is `true` receives the row.
   - The last, unconditioned branch is always the **default/catch-all** ("all other rows go here") — you don't write a condition for it.
3. Each branch becomes a **separate output stream** visible on the canvas — attach a different chain of transformations (or a different Sink) to each.
4. Optionally check **"Case matching"** setting for whether a row can match **multiple** branches or only the first (default is first-match-only, like `if/elseif`).

**Sample dataset**: reuse `orders_window.csv` (Amount column) from Part 1.

### 5. EDGE CASES & gotchas
- **Order of conditions matters** — this trips up almost everyone at first. If your first condition is broad (`Amount > 0`) and your intended narrow condition (`Amount > 1000`) comes second, the narrow condition **never fires** because rows already matched the first branch. Always order branches **most specific → most general**, ending with the catch-all.
- **The default/last branch silently catches everything that didn't match** — a common production bug is forgetting a case exists (e.g., `Amount` is `null`) and having those rows land unexpectedly in the "default" bucket instead of a dedicated `null`-handling branch. Always explicitly test null/boundary values in your sample data.
- Every branch is a **fully independent downstream stream** — transformations after a Conditional Split apply **only to that branch's rows**; a common beginner confusion is expecting a transformation placed after one branch to somehow affect the other branch too.
- **Interview question**: "How is Conditional Split different from writing multiple Filter transformations off the same source?" Answer: functionally similar for exclusive conditions, but Conditional Split is a **single transformation with guaranteed mutually-exclusive routing plus a default bucket**, which is clearer to read, and (depending on Spark plan optimization) can be more efficient than N independent Filters re-scanning the same stream N times conceptually (in practice Spark's Catalyst optimizer can sometimes handle both similarly, but Conditional Split is still the idiomatic, self-documenting choice).

---

# SUBTOPIC 8 — Alter Row (insert/update/delete/upsert policies)

### 1. WHAT
**Alter Row** marks each row with a **database write intent** — Insert, Update, Delete, Upsert, or None — that is only actually **honored when the row lands on a sink** that supports row-level operations (databases: Azure SQL DB, Synapse dedicated pool, Cosmos DB, Delta Lake tables — **not** flat files like CSV/Parquet in a data lake, which have no concept of "update a row").

### 2. WHY
This is **the** mechanism for implementing **incremental loads and Slowly Changing Dimensions (SCD)** without writing custom stored procedures or MERGE statements by hand:
- Nightly incremental load: new source rows → **Insert**; changed existing rows → **Update**; rows that vanished from source (hard delete scenario) → **Delete**.
- **Upsert** in one policy = "insert if the key doesn't exist, update if it does" — this is the backbone of most **dimension table loads** and is functionally equivalent to a SQL `MERGE` statement, but expressed visually and portably across sink types.

### 3. WHERE ELSE
- SQL `MERGE` statement — Alter Row + a sink with upsert enabled compiles down to essentially the same intent.
- Delta Lake `MERGE INTO` — you'll write this by hand in Databricks-heavy modules (I4+); Alter Row is the no-code equivalent.
- CDC (Change Data Capture) pipelines universally need Insert/Update/Delete row-level marking.

### 4. HOW
1. Add transformation → **Row modifier** category → **Alter Row**.
2. Add one or more **policy conditions**, evaluated top-to-bottom (first match wins, same as Conditional Split):
   - **Insert if:** expression (e.g., `isNull(ExistingKey)` — a row that didn't match anything in a prior Lookup/Exists comparison against the target table)
   - **Update if:** expression (e.g., a hash/checksum comparison shows the row changed)
   - **Delete if:** expression (rare — only if you're implementing hard deletes)
   - **Upsert if:** expression — often simply `true()` as a catch-all when you want "insert-or-update" behavior without distinguishing the two cases explicitly (the sink's key match handles which one actually happens).
3. **Critical prerequisite**: Alter Row policies are usually **preceded by an Exists transformation or a Lookup** against the **target table**, so you can compare incoming rows to what's already there and decide Insert vs. Update (e.g., `Exists` transformation checking "does this CustomerID already exist in DimCustomer?" — non-matching rows get flagged for Insert, matching rows for Update).
4. On the **Sink** transformation, go to the **Settings** tab → under **Update method**, check the boxes for **Allow insert**, **Allow update**, **Allow upsert**, **Allow delete** as applicable — **the Sink must explicitly allow the operations you flagged upstream, or Alter Row's marking is ignored.**
5. On the Sink's **Settings** tab, also set the **Key column(s)** — this tells the sink which column(s) determine row identity for matching Update/Upsert/Delete targets (e.g., `CustomerID` or your Surrogate Key).

**Sample inline datasets** for a mini upsert pipeline:

`dim_customer_existing.csv` (simulated "current state of the target table," loaded via a second Source in the flow for comparison):
```csv
CustomerID,Name,City
C1,Alice,Hyderabad
C2,Bob,Pune
```

`dim_customer_incoming.csv` (today's source extract):
```csv
CustomerID,Name,City
C1,Alice,Bengaluru
C2,Bob,Pune
C3,Charlie,Mumbai
```
(Notice: C1's city changed → should Update; C2 unchanged → could be a no-op or harmless Update; C3 is new → should Insert.)

### 5. EDGE CASES & gotchas
- **Sink type matters enormously**: Alter Row policies only take effect on sinks that support row-level DML (Azure SQL DB, Synapse dedicated SQL pool staging + MERGE pattern, Cosmos DB, Delta Lake). Writing Alter Row output to a **plain Parquet/CSV file sink silently does nothing** with the policy — every row is just appended as a plain insert-equivalent write. This is a very common early mistake and a strong interview question.
- **Delete policy is dangerous and rare** — most production pipelines implement "soft deletes" (an `IsActive`/`IsDeleted` flag set via Update) rather than physical Delete, specifically because physical deletes destroy audit history and are hard to recover from. Know the distinction and be ready to justify soft- vs hard-delete choice in an interview.
- **Multiple policies can technically match the same row** if you're not careful with conditions — Alter Row evaluates policies and a row can, in some configurations, be tagged with more than one action; always design mutually exclusive conditions (much like Conditional Split) to avoid ambiguous sink behavior.
- **Performance on Azure SQL DB / Synapse sinks**: upsert operations are typically implemented by ADF as a **staged load + MERGE statement** behind the scenes when you check "Allow upsert" — this requires the sink dataset's underlying SQL user to have permissions to create/use a staging table; missing permissions is a common "why did my upsert fail" support ticket in real teams.
- This is your **core deliverable subtopic** for this module ("build an upsert-based Alter Row load") — practice this end-to-end multiple times with different key-matching scenarios (new keys only, changed keys only, mixed) before moving on.

---

# SUBTOPIC 9 — Assert Transformation (data-quality checks)

### 1. WHAT
The **Assert transformation** lets you define **custom data-quality rules ("assertions")** evaluated per row; rows that fail an assertion are **tagged with an error flag** (not automatically dropped) which you then act on downstream — usually at the **Sink's Error row handling** tab, or via a Conditional Split using `hasError()`.

### 2. WHY
Production pipelines cannot just trust that source data is clean. Assert gives you a **declarative, visual way to build validation rules** (uniqueness checks, referential existence checks, domain/range checks) directly inside the transformation logic, producing an **auditable trail of what failed and why**, rather than having bad data silently corrupt your warehouse or crash a downstream BI report.

### 3. WHERE ELSE
- Great Expectations / dbt tests — dedicated data-quality frameworks that do the same conceptual job in the code-first world; you'll likely encounter these again if you move into more mature data engineering stacks.
- SQL `CHECK` constraints — a much more limited, database-level equivalent.
- Great Expectations-style "expectation suites" are directly named the same way ADF's Assert functions are (`expectTrue`, `expectExists`, `expectUnique`) — this naming is not a coincidence, it borrows the vocabulary of that ecosystem.

### 4. HOW
1. Add transformation → (grouped with Row modifiers, or its own category depending on ADF Studio version) → **Assert**.
2. Click **+ Add assertion**. Each assertion is built from one of these expression functions (verified current as of the latest Microsoft Learn documentation):
   - **`expectTrue(expression, failOnError, assertId, filterExpr, description)`** — asserts a boolean expression is true per row (e.g., `expectTrue(Amount > 0, false, 'positiveAmount', null, 'Amount must be positive')`).
   - **`expectExists(expression, failOnError, assertId, filterExpr, description)`** — asserts a matching row exists in another input stream (used for cross-stream referential checks, e.g., "does this OrderID's CustomerID exist in the Customer stream?").
   - **`expectUnique(column, failOnError, assertId, filterExpr, description)`** — asserts values in a column (or expression) are unique across the stream (e.g., no duplicate `OrderID`).
3. Parameters explained:
   - **Assert ID**: a unique string name for this assertion within the data flow — used later to reference which specific rule failed via `hasError('assertId')`.
   - **Description**: human-readable message describing the failure, shown in error output.
   - **Filter** (optional): restrict the assertion to only a subset of rows (e.g., only assert uniqueness for `StateProvince == 'Washington'`).
   - **"Fail data flow if assertion fails"** checkbox — if checked, the **entire data flow activity fails immediately** on the first violation (use for hard-stop critical checks); if unchecked, the row is just **flagged**, and the pipeline keeps running (use for soft, "route to quarantine" style checks — this is the far more common production pattern).
   - **Ignore NULLs** setting — by default NULLs are included in assertion evaluation (a NULL might legitimately fail an `expectTrue(Amount > 0, ...)` check); toggle this off if you want NULLs to pass through evaluation untested.
4. **Handling failures downstream**: on the **Sink** transformation → **Errors** tab, you can:
   - Direct assertion-failed rows to a **separate error output file** in ADLS (for audit/investigation), and/or
   - Choose **"Output rows with errors"** off, so only clean rows reach the main sink.
   - Alternatively, add a **Conditional Split** after Assert with a branch condition of `hasError()` to route failed rows to a completely different chain of transformations/sinks (e.g., a "quarantine" table plus an alert pipeline).

**Sample inline dataset** (`orders_quality.csv` — includes intentionally bad rows):
```csv
OrderID,CustomerID,Amount
O100,C1,120
O101,C2,-50
O100,C3,75
```
(Notice: `O101` has a negative amount → should fail `expectTrue(Amount > 0)`; `O100` appears twice → should fail `expectUnique(OrderID)`.)

### 5. EDGE CASES & gotchas
- **Assert doesn't drop rows by itself** — this surprises beginners who expect a "validation" step to filter data. It only **tags** rows; you must explicitly wire up what happens next (sink error routing or a Conditional Split on `hasError()`). Forgetting this step means "failed" rows quietly flow all the way to your main sink anyway.
- **`expectExists` performance**: cross-stream existence checks require **comparing against another entire stream**, which under the hood is a join-like operation — on large reference streams this can be expensive; make sure the reference stream is filtered/deduplicated to only what's necessary before wiring it into an Assert's `expectExists`.
- **Assert IDs must be unique within the data flow** — reusing an assert ID across multiple Assert transformations (or within the same one) causes a validation/design-time error.
- Per current Microsoft documentation, the **Assert transformation is not supported in Dataflow Gen2** (the Microsoft Fabric equivalent) — if your organization later migrates from ADF Data Flows to Fabric Dataflow Gen2, Assert-based quality logic needs to be **rebuilt using Fabric's equivalent capabilities**; this is a good "gotcha to mention in an interview" about tool migration risk.
- Combine **Assert immediately after Parse** (Subtopic 6) as a standard production pattern — validate that embedded-JSON-derived fields actually meet expectations (non-null required fields, valid enums) right where the parsing risk is highest.

---

# SUBTOPIC 10 — Cast Transformation

### 1. WHAT
The **Cast transformation** explicitly **changes a column's data type** (e.g., string → integer, string → date) with **built-in type-check error trapping**, as opposed to relying on implicit type coercion elsewhere in the flow.

### 2. WHY
Source systems — especially CSV files and loosely-typed JSON — frequently deliver **everything as strings**, or deliver numeric-looking values that are actually stored as text. Sinks (SQL tables, Parquet with defined schemas) require **correct, explicit types**. Cast gives you a single, auditable place in the flow where type conversion happens, with **built-in failure handling** rather than relying on a Derived Column's implicit conversion, which (per current documentation) always turns failed conversions into silent `NULL`s with no error trapping.

### 3. WHERE ELSE
- SQL `CAST()`/`CONVERT()` — direct equivalent, including similar type-check failure semantics (`TRY_CAST` in SQL returns NULL on failure, similar to Derived Column's implicit behavior; a "hard" CAST fails the query — Cast transformation's "Assert type check" option gives you the equivalent of a *trackable* failure, better than either raw SQL option because it doesn't fail the whole job silently or invisibly).
- Spark: `.cast()` DataFrame method / `CAST` in Spark SQL.
- Any pipeline ingesting Excel/CSV exports where numeric and date columns often arrive as plain text.

### 4. HOW
1. Add transformation → **Formatters**/**Schema modifier** category → **Cast**.
2. In the **Cast settings** grid, for each column you want to convert:
   - Pick the **new data type** from the dropdown (string, integer, short, long, decimal, double, float, boolean, date, timestamp, etc.).
   - For types like **decimal** and **date/timestamp**, an additional **Format** field appears — specify the exact input format string (e.g., `MM/dd/yyyy` for dates, or precision/scale for decimals) so ADF knows how to parse the existing string correctly.
   - Check **"Assert type check"** — if checked, any row where the cast fails is marked as an **assertion error** (same error-tagging mechanism as the Assert transformation, catchable downstream via `hasError()` or Sink error routing) rather than being silently converted to `NULL` or crashing the job.
3. **Important limitation** (per current documentation): Cast does **not support converting complex types** (structs/arrays from a Parse or Flatten step) — for those, continue to use a **Derived Column** transformation with explicit conversion functions instead.

**Sample inline dataset** (`raw_text_types.csv`):
```csv
OrderID,AmountText,OrderDateText
O100,120.50,01/05/2024
O101,not_a_number,01/09/2024
O102,200,13/45/2024
```
(Notice: `O101`'s amount isn't numeric; `O102`'s date is invalid — both should trip "Assert type check" failures.)

### 5. EDGE CASES & gotchas
- **Cast vs. Derived Column for type conversion** is a direct interview question: Derived Column conversion functions (`toInteger()`, `toDate()`, etc.) **silently return NULL on failure** with no error trail; Cast's "Assert type check" gives you **visibility and trackability** of conversion failures. In production, prefer Cast with assertion checking for any conversion where silent data loss is unacceptable (e.g., financial amounts), and reserve Derived Column conversions for cases where a NULL-on-failure is genuinely fine.
- **Complex types are not supported** — attempting to Cast a struct/array column (post-Parse or post-Flatten) will not behave as expected; use Derived Column or handle typing during the Parse step's schema definition instead.
- **Date/timestamp format strings must exactly match the incoming string pattern**, or every row silently/loudly fails (depending on Assert type check) — a very common mistake is assuming ADF will "figure out" an ambiguous date format like `01/05/2024` (which could be Jan-5 or May-1 depending on locale); always specify the format explicitly rather than relying on default parsing behavior.
- Cast is frequently placed **directly after Parse and before Assert** in a well-built flow: Parse brings in raw (often stringly-typed) fields from embedded JSON → Cast enforces correct types with trapped errors → Assert layers on business-rule validation on top of the now-correctly-typed columns. Know this three-step chain (**Parse → Cast → Assert**) as a named, reusable pattern — it will come up again in Subtopic 14 (Reusable/generic data flow patterns).

---

## Module I1 Progress Tracker — Part 2 of 3

| Subtopic | Status |
|---|---|
| 1–5 (Window, Pivot/Unpivot, Rank, Surrogate Key, Flatten) | ✅ Done (Part 1) |
| 6. Parse transformation | ✅ Done |
| 7. Conditional Split transformation | ✅ Done |
| 8. Alter Row (insert/update/delete/upsert policies) | ✅ Done |
| 9. Assert transformation | ✅ Done |
| 10. Cast transformation | ✅ Done |
| 11. Schema drift handling & auto-mapping | ⬜ Remaining — Part 3 |
| 12. Parameterized data flows | ⬜ Remaining — Part 3 |
| 13. Data flow debug settings & row limits | ⬜ Remaining — Part 3 |
| 14. Reusable/generic data flow patterns | ⬜ Remaining — Part 3 |
| Module Mastery Check | ⬜ Remaining — end of Part 3 |

**Continuation instruction to paste back to me:**
> Continue Module I1 (Mapping Data Flows: Advanced Transformations), Part 3 of 3 (final part). Cover remaining subtopics: Schema drift handling & auto-mapping, Parameterized data flows, Data flow debug settings & row limits, Reusable/generic data flow patterns — then give the full Module Mastery Check (recap, 10–15 practice questions, the SCD-style practice-target pipelines, and the readiness checklist), plus end-of-module cleanup and git export/PR steps.
