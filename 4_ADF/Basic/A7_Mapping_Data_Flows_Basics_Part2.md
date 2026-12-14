# Module A7 — Mapping Data Flows Basics (Part 2 of 3)

Continuing from Part 1. Same data flow (`DF_A7_OrdersJoinAggregate`), same debug session assumptions, same `orders.csv` / `customers.csv` sample data.

---

## 7. Sort transformation

### WHAT
**Sort** orders the rows in the stream by one or more columns, ascending or descending.

### WHY
Sorting matters for two very different reasons in production: (1) **business/output requirements** — a report or file consumer expects rows in a specific order (e.g., most recent order first); (2) **downstream performance/behavior** — some transformations and some sink types (e.g., certain database bulk-load patterns, or window-function-style logic) behave more efficiently or correctly when data arrives pre-sorted. It's also commonly used right before a Window transformation (Intermediate track) which requires an explicit sort order to compute running totals/rankings correctly.

### WHERE ELSE it applies
Equivalent to SQL `ORDER BY`, Spark `.orderBy()`/`.sort()`. Universally relevant any time humans or downstream systems consume ordered output — financial statements, leaderboards, time-series exports.

### HOW — step by step in ADF Studio
1. Select `FilterCompletedOrders` → click **+** → **Sort**.
2. Output stream name e.g. `SortedOrders`.
3. **Sort conditions**: click **+ Add sort condition** → Column: `OrderDate` → Order: **Descending** (most recent first).
4. Optionally add a secondary tie-breaker sort condition, e.g. `Amount` Descending, for rows sharing the same date.
5. **Options**: "Case-insensitive sort" checkbox (relevant for text columns), and a "Global sort" note — Sort in Mapping Data Flows performs a distributed sort across all Spark partitions (a "global" sort), which is important to understand vs. a partition-local sort.
6. Data Preview to confirm ordering: `1007 (Jan 11)`, `1006 (Jan 10)`, `1005 (Jan 9)`, `1004 (Jan 8)`, `1002 (Jan 6)`, `1001 (Jan 5)` — descending by date.

### EDGE CASES & gotchas
- **Sort is expensive at scale**: a true global sort requires shuffling data across the whole cluster (all rows must be compared against all other rows across partitions) — this is one of the costliest operations in Spark. An interview question: "why shouldn't you sort a 500 GB dataset unless you truly need global order?" Answer: it forces a full shuffle and can dramatically slow the job; only sort when the business requirement or downstream transformation genuinely needs it, and sort as late/as small a dataset as possible (i.e., after filtering, not before).
- **Sort order is not guaranteed to "stick" through every later transformation** — some downstream operations (e.g., a Join, or writing with multiple output partitions) can reshuffle rows, so if a *final output file* must be in a specific order, the Sort should generally be the very last transformation before the Sink, and the sink should write to a **single output file** (as we configured in Part 1) — multi-file/partitioned outputs do not preserve a single global order across files.
- Beginners sometimes assume Sort persists into the *Sink's file naming order* automatically for multi-partition sinks — it doesn't; each output partition file is independently ordered within itself, not globally, unless it's a single file.

---

## 8. Aggregate transformation

### WHAT
**Aggregate** performs group-by style summarization — grouping rows by one or more key columns and computing summary calculations (sum, count, average, min, max, etc.) per group. With no "Group by" columns specified, it aggregates the *entire* stream into a single output row.

### WHY
This is the core of almost all reporting/analytics logic: "total revenue per customer," "order count per region," "average order value per day." Aggregate exists as its own transformation (rather than folded into Derived Column) because grouping fundamentally changes the shape of the data — you go from N input rows to (typically) far fewer output rows, one per group, which is a distinct kind of operation from row-level column math.

### WHERE ELSE it applies
Equivalent to SQL `GROUP BY` + aggregate functions, Spark `.groupBy().agg()`, Excel PivotTables, Power BI measures. This is arguably the single most business-relevant transformation in the entire BI/analytics stack — nearly every dashboard metric is ultimately a group-by aggregate.

### HOW — step by step in ADF Studio
1. Select `SortedOrders` → click **+** → **Aggregate**.
2. Output stream name e.g. `AggregateByCustomer`.
3. **Group by** tab: click into the column list, add `CustomerID` — this defines that we want one output row per distinct customer.
4. **Aggregates** tab: click **+ Add column**:
   - Column: `TotalAmount` → Expression: `sum(Amount)`.
   - Column: `OrderCount` → Expression: `count(1)` (counts rows per group, regardless of column values — a very common count pattern; `count(OrderID)` would give the same result here since `OrderID` is never null).
   - Column: `AvgAmount` → Expression: `avg(Amount)`.
   - Column: `MaxAmount` → Expression: `max(Amount)`.
5. Data Preview: with our filtered 6 rows, `C001` should show `TotalAmount = 250.00 + 0 + 60.00 = 310.00` (note: order `1003`, the Cancelled one, was already removed by the Filter, so only `1001` and `1007` count toward `C001` here — `1002`'s null was for `C002` not `C001`; double-check row-by-row against your own Data Preview, this is exactly the kind of "verify by hand" exercise the roadmap wants), `OrderCount = 2`. `C002` should reflect `1002` (Amount=0.0 after Derived Column fix) and `1005` (15.00): `TotalAmount = 15.00`, `OrderCount = 2`. `C003` reflects only `1004` (410.00) since `1008` was Refunded and filtered out: `OrderCount = 1`. `C099` reflects only `1006` (99.99): `OrderCount = 1`.

### EDGE CASES & gotchas
- **Aggregate silently drops all non-grouped, non-aggregated columns**: any column not listed in "Group by" or "Aggregates" simply disappears from the output — a very common beginner surprise ("where did my `OrderDate` column go?"). If you need a representative value of a non-grouped column, you must explicitly aggregate it (e.g., `max(OrderDate)` or `first(OrderDate)`).
- **`count(1)` vs `count(ColumnName)` vs `count(*)`**: `count(ColumnName)` excludes rows where that column is null; `count(1)` counts all rows in the group unconditionally. Interviewers frequently probe whether you understand this distinction, since a "row count" metric that silently excludes nulled rows is a classic subtle bug.
- **No Group By columns = one row total**: if you forget to add anything under "Group by," Aggregate treats the *entire input* as a single group and emits exactly one output row — an easy mistake when you intended per-key aggregation but the "Group by" tab was left empty.
- **Aggregate forces a shuffle** just like Sort — it's a "wide" transformation in Spark terms (data from different partitions must be combined by key), so, like Sort, place Filter/Select *before* Aggregate to minimize how much data gets shuffled.
- **Nested/complex expressions**: aggregate expressions can combine functions, e.g., `sum(iif(Status=='Completed', Amount, 0))` (a "conditional sum," equivalent to SQL's `SUM(CASE WHEN ...)`), which is a common interview ask: "how do you do a conditional aggregate in ADF Data Flows?"

---

## 9. Join transformation (inner/left/right/outer/cross)

### WHAT
**Join** combines rows from two streams based on a matching condition between columns (a "join key"), the same relational join concept as SQL. ADF supports **Inner, Left Outer, Right Outer, Full Outer,** and **Cross** joins.

### WHY
Data almost never lives in one place — order facts live separately from customer dimension data, product data, region lookups, etc. Join is how you reunite related data across separate sources so a single row downstream carries all the context needed (e.g., an order row enriched with the customer's name and region). Understanding *which* join type to use is one of the most fundamental data engineering skills, because picking the wrong one silently drops or duplicates data.

### WHERE ELSE it applies
Identical concept to SQL `JOIN`, Spark `.join()`, pandas `.merge()`. Universal across all relational and semi-relational data work — dimensional modeling (star schemas), API response enrichment, master data management.

### HOW — step by step in ADF Studio
1. Select `AggregateByCustomer` → click **+** → **Join**.
2. **Left stream**: `AggregateByCustomer` (auto-filled since you dragged from it). **Right stream**: select `SourceCustomers` (your second source from Part 1) from the dropdown.
3. **Join type** dropdown: this is the key decision — walk through all five:
   - **Inner join**: only customers that exist in *both* streams with a matching key survive. Testing with our data: `C001, C002, C003` all have orders **and** appear in `customers.csv` → all 3 survive. `C099` has orders but no matching customer row → **dropped**. `C004` (Deep Shah) has a customer record but no orders → **dropped**.
   - **Left outer join**: every row from the **left** stream (`AggregateByCustomer`) is kept, with customer columns filled in where a match exists and `NULL` where it doesn't. Result: `C001, C002, C003` matched normally, `C099` kept with `CustomerName = NULL`, `Region = NULL`. `C004` still doesn't appear (it's not in the left stream at all).
   - **Right outer join**: every row from the **right** stream (`SourceCustomers`) is kept. Result: `C001, C002, C003` matched normally, `C004` (Deep Shah) kept with `TotalAmount = NULL`, `OrderCount = NULL` (no matching orders). `C099` doesn't appear (it's not in the right/customers stream).
   - **Full outer join**: union of left outer and right outer — every row from both sides is kept, matched where possible, null-filled where not. Result: all of `C001, C002, C003, C099, C004` appear.
   - **Cross join**: every row of the left stream paired with *every* row of the right stream (Cartesian product) — no join key/condition at all. With 4 customer-aggregate rows × 4 customers = 16 output rows. Almost never what you want for fact/dimension joins; it exists for niche cases like generating all date × store combinations for a calendar-fill pattern.
4. **Join conditions** tab (not shown for Cross join): click **+ Add condition** → Left column `CustomerID` == Right column `CustomerID`.
5. **Optimize** tab: **Broadcast** options — "Fixed", "Off", "Left: fixed", "Right: fixed", or "Auto". For a small dimension like `customers.csv` (4 rows), broadcasting the right (smaller) side is a major performance win in real production, because it avoids a full shuffle join. For this exercise leave **Auto** and let ADF decide — but *know* this setting exists and why it matters (see gotchas).
6. Choose **Left outer join** for the mini-pipeline going forward (keeps every customer with orders, even the mysterious `C099`, so you can spot data-quality issues rather than silently losing them) — output stream name `JoinedOrdersCustomers`.
7. Data Preview to confirm the exact row-by-row behavior described above for your chosen join type — **do this for all five join types once**, even though only one continues into your final sink, because comparing them side by side (by temporarily switching the Join type dropdown and re-previewing) is the single best way to internalize the difference.

### EDGE CASES & gotchas
- **Left/Right join naming direction confusion**: which stream is "left" vs "right" is determined by which stream you dragged the Join transformation *from* (left) vs which one you *added* via the dropdown (right) — not by their position on the canvas. Beginners frequently get left/right outer join results backwards because they misidentify which stream is which; always check the "Left stream"/"Right stream" fields explicitly in the Join settings, don't assume from the diagram layout.
- **Duplicate/fan-out rows**: if the join key is **not unique** on one side (e.g., if `customers.csv` had two rows for `C001` by mistake), an inner/left/right join will duplicate the matching left-side row once per match — a very common "why do I have more rows after my join than before" production bug, especially dangerous because it can silently inflate downstream `sum()`/`count()` aggregates if aggregation happens *after* a fan-out join.
- **Full outer join over-collection habit**: some beginners default to Full Outer "just to be safe," but this frequently introduces unwanted all-null rows into pipelines never designed to handle them (e.g., a `CustomerName IS NULL` row silently entering a report) — always choose the join type that matches actual business intent, not the "safest-sounding" one.
- **Cross join accidental trigger**: forgetting to add a Join Condition on a non-Cross join type causes an error (ADF requires an explicit condition for Inner/Left/Right/Full); accidentally selecting Cross join type when you meant Inner is a classic typo that produces a silently huge Cartesian-product result set.
- **Broadcast join performance**: an interview-favorite — "you're joining a 500 GB fact table with a 2 KB lookup table, what optimize setting should you use and why?" Answer: broadcast the small side (`Fixed` broadcast on the smaller/right side) so Spark ships the tiny table to every executor instead of shuffling the giant fact table across the network.
- **Null join keys never match, even to each other**: two `NULL` values in a join key column will **not** match each other under normal join semantics (same as SQL) — a subtle gotcha if your key columns can be null.

---

## 10. Union transformation

### WHAT
**Union** stacks rows from two or more streams vertically (row-wise concatenation) — matching by column *name* (or position, in "Warn on schema mismatch" scenarios), not by any key condition. Unlike Join, it doesn't combine columns side-by-side; it appends more rows of the same shape.

### WHY
You need Union whenever data of the same logical shape arrives from multiple sources that must be processed identically downstream — e.g., orders from a US region file and a EU region file that share the same schema, or combining this month's incremental file with a late-arriving correction file. It's also used to reassemble a stream that was earlier split into a "good rows" / "bad rows" branch, if you later want to recombine them for a single audit output.

### WHERE ELSE it applies
Equivalent to SQL `UNION ALL` (Union in ADF does **not** dedupe by default — it behaves like `UNION ALL`, not `UNION DISTINCT`), Spark `.union()`/`.unionByName()`. Common anywhere multi-region, multi-tenant, or multi-batch files need to be combined into one processing stream.

### HOW — step by step in ADF Studio
1. For practice, add a second small inline source or reuse `SourceCustomers` conceptually — but to keep this concrete and useful, let's demonstrate Union with a realistic pattern: **assume a second file arrives**, `orders_late.csv`, with one more late-arriving completed order for `C004`.
2. Create the file inline and upload it, same pattern as Part 1:
   ```csv
   OrderID,CustomerID,OrderDate,Amount,Status
   1009,C004,2026-01-13,120.00,Completed
   ```
   Upload to `raw/A7/orders_late/orders_late.csv`, create dataset `DS_A7_OrdersLateCSV`.
3. Add a new **Source** transformation, `SourceOrdersLate`, pointing at that dataset. Run it through the same **Derived Column** logic pattern from subtopic 4 (cast `OrderDate`, null-fill `Amount`) so its schema matches `DerivedOrders`/`SelectOrders` exactly — call this branch `DerivedOrdersLate`.
4. Select `SelectOrders` (from Part 1) → click **+** → **Union**.
5. **Union settings**: click **+ Add union** → select the second stream, `DerivedOrdersLate`.
6. **By Name** (default) matches columns by name regardless of order — this is almost always what you want. The alternative ("by position") matches columns strictly by their left-to-right order, which is fragile and rarely the right choice.
7. Output stream name `UnionedOrders`. Data Preview to confirm you now see `1009 / C004` appended to the original 8-row set (9 rows total, before any filtering).

### EDGE CASES & gotchas
- **Union is not a Join** — a beginner mistake is expecting Union to somehow match up columns from two *differently-shaped* streams intelligently; it doesn't. If column names or data types don't line up, you get nulls, type-coercion surprises, or outright validation errors.
- **No automatic deduplication**: Union behaves like SQL `UNION ALL`. If the same logical row exists in both input streams (e.g., a re-sent file), it will appear **twice** after Union — you must explicitly deduplicate afterward if needed (typically via Aggregate with a group-by on the natural key, or a Window transformation with `row_number()` in the Intermediate track).
- **Schema drift interacting with Union**: if one branch has "Allow schema drift" and picks up an extra column the other branch doesn't have, By Name unioning can silently null-fill the missing column on the other branch rather than erroring — worth explicitly checking Data Preview after any Union rather than assuming it's correct.
- **Column data type mismatches** (e.g., one branch's `Amount` is a string, the other's is a decimal after Derived Column) cause implicit type coercion or errors — always ensure both branches go through equivalent Derived Column casting *before* the Union, exactly as we did above.

---

## 11. Lookup transformation (data flow)

### WHAT
**Lookup** (inside a data flow, not to be confused with the pipeline-level **Lookup activity**) enriches the primary stream by looking up matching rows in a secondary stream and appending their columns — functionally very similar to a Left Outer Join, but semantically framed as "add reference/dimension data" rather than "combine two equally-important fact streams," and with an important behavioral option around multiple matches.

### WHY
Lookup exists as a distinct transformation (even though it overlaps heavily with Left Join) because the *intent* is different and ADF gives it dedicated controls for the common "reference data enrichment" pattern: specifically, an explicit choice of what to do when the lookup stream has multiple matching rows (return all matches vs. just the first), which a plain Join doesn't expose as a first-class toggle.

### WHERE ELSE it applies
This maps to Excel's `VLOOKUP`/`XLOOKUP` conceptually (hence the name), SQL correlated subqueries or `LEFT JOIN` against a dimension table, and Power Query's "Merge Queries" with a reference table. Extremely common in enrichment scenarios: appending a product's category from a product master, appending a store's region from a store master, appending an exchange rate for a given currency/date.

### HOW — step by step in ADF Studio
1. Select `UnionedOrders` → click **+** → **Lookup**.
2. **Primary stream**: auto-filled (`UnionedOrders`). **Lookup stream**: select `SourceCustomers`.
3. **Lookup conditions**: `CustomerID` == `CustomerID`, same as a join condition.
4. **Multiple matches** setting: **"Match on first value"** (checked) vs unchecked (return **all** matching rows, causing fan-out like a join would). For a clean customer dimension where `CustomerID` is unique, this doesn't change behavior — but explicitly check "Match on first value" here to demonstrate you understand the control exists, since in real dimension tables with historical/slowly-changing-dimension duplicates, this setting is what prevents unwanted row fan-out.
5. Output stream name `LookupWithCustomerInfo`.
6. Data Preview: confirm every order row (including `1009/C004` and `1006/C099`) now carries `CustomerName`/`Region` where available, and `NULL` for `C099` (no match) — same enrichment outcome as a Left Outer Join would have given for matched rows, but explicit intent as "enrichment," and protected against fan-out by the "match on first value" toggle.

### EDGE CASES & gotchas
- **Lookup (data flow) vs Lookup (pipeline activity)** is a very common naming confusion in interviews and real usage — the **pipeline-level Lookup activity** (covered in earlier Basic modules, e.g., A5/A6) retrieves a single value or small result set *before* a pipeline runs, to drive control flow (e.g., get a list of files to iterate over with a ForEach). The **data-flow Lookup transformation** (this section) is a row-level, in-flow enrichment step operating on potentially millions of rows *during* the Spark data flow execution. Never confuse the two when discussing architecture in an interview.
- **"Match on first value" unchecked = silent fan-out**: exactly like an unkeyed-duplicate Join, leaving this off against a lookup stream with duplicate keys will multiply your primary stream's row count — always verify key uniqueness on the lookup side, or deliberately leave it unchecked only when you explicitly want every match returned.
- **When to use Lookup vs Join**: there's no hard technical difference in what's achievable (a Left Join can do everything Lookup can), but production style convention favors **Lookup for clearly one-sided reference/dimension enrichment** and **Join for combining two logically equal fact/data streams or when you need multiple join types (inner/full/etc.) that Lookup doesn't expose** (Lookup effectively only behaves like a left-style match). An interviewer may ask you to justify which one you'd pick and why — the answer is about **readability/intent**, not raw capability.
- **Performance**: like Join, Lookup benefits from broadcast optimization when the lookup stream is small — check the **Optimize** tab's broadcast setting here too.

---

## Module A7 Progress Tracker (after Part 2)

| # | Subtopic | Status |
|---|---|---|
| 1–6 | (canvas/debug, source, sink, derived column, select, filter) | ✅ Done (Part 1) |
| 7 | Sort transformation | ✅ Done |
| 8 | Aggregate transformation | ✅ Done |
| 9 | Join transformation (inner/left/right/outer/cross) | ✅ Done |
| 10 | Union transformation | ✅ Done |
| 11 | Lookup transformation (data flow) | ✅ Done |
| 12 | Exists transformation | ⬜ Remaining — Part 3 |
| 13 | Data flow Integration Runtime (core count, compute type, TTL) | ⬜ Remaining — Part 3 |
| 14 | Data preview & debug cluster (deep dive) | ⬜ Remaining — Part 3 |
| 15 | Data flow activity inside a pipeline | ⬜ Remaining — Part 3 |

Plus still pending (Part 3): git export/commit steps, cleanup/pause steps, full mastery check (recap, 10–15 practice questions, mini-pipeline targets, readiness checklist).

**Continuation instruction to paste back to me:**
> Continue Module A7 (Mapping Data Flows Basics), Part 3 of 3 (final part). Remaining subtopics: Exists transformation; Data flow Integration Runtime (core count, compute type, TTL); Data preview & debug cluster (deep dive); Data flow activity inside a pipeline. Then close out the module: git export/commit/PR steps, cleanup/pause steps, and the full mastery check.
