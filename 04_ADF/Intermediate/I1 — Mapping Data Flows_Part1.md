# Module I1 — Mapping Data Flows: Advanced Transformations
## Part 1 of 3

**Purpose of this module:** Cover the transformations that turn Data Flows into a real ETL engine, not just filter/join.

**What I must be able to do after this module:** Build an upsert-based (Alter Row) load, flatten nested JSON, and assert data-quality rules inside a single data flow.

**Practice Target:** 30–35 advanced Data Flow exercises + 2 SCD-style transformation pipelines.

---

## 0. Module Setup (do this before touching any subtopic)

### 0.1 New Azure resources required for this module
**None.** Everything in I1 runs on resources you already have from the Basic track:

| Resource | Already exists from Basic track? | Used in I1 for |
|---|---|---|
| Resource Group `rg-adf-learning` | Yes | container |
| Data Factory `adf-learning-dev` | Yes | authoring Data Flows |
| Storage Account `stadflearningdev` (ADLS Gen2) | Yes | source/sink files |
| Azure Integration Runtime `AutoResolveIntegrationRuntime` | Yes (default, no setup) | executes Data Flow debug/activity runs |

The only "new" thing you turn on is **Data Flow Debug Mode** inside ADF Studio — this is not a resource you provision in the Azure Portal, it's a toggle inside ADF Studio that spins up a temporary Spark cluster.

> ⚠️ **COST WARNING — read before you do anything else in this module:** Turning on **Data Flow Debug** in ADF Studio spins up a live Databricks-managed Spark cluster billed **per vCore-hour**, with a **default Time To Live (TTL) of 60 minutes** of idle time before it auto-shuts-down. The smallest debug cluster size is **4 (+4 driver) vCores** on the default "General Purpose" compute — there is no free tier for this. Budget guidance:
> - Use the **smallest core count** offered in the debug cluster size dropdown.
> - **Turn Debug OFF** the moment you finish a work session (top of ADF Studio: **Data flow debug** toggle → **Stop**). Do not just close the browser tab — the cluster keeps running and billing until it hits TTL or you explicitly stop it.
> - Lower the TTL in **Debug Settings** to reduce accidental idle billing (see subtopic 12 in Part 3).
> - Set a spending alert in **Cost Management + Billing → Budgets** on `rg-adf-learning` if you haven't already, scoped to this module's work.

### 0.2 Git workflow — start of module
```bash
git checkout main
git pull origin main
git checkout -b feature/I1-mapping-dataflows-advanced
```
If any Basic-track resources were deleted after your last module, restore them from what's stored in Git first:
```bash
# Example: redeploy ARM template exported from a prior module
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/A1-environment-setup/arm-template/adf-learning-dev.json
```
Then re-import any pipeline/dataset/linked service JSON via ADF Studio → **Manage → Author → Import resource** (Git mode) or by publishing from your cloned Git branch if your factory is Git-integrated.

### 0.3 Dataset strategy for this module
I'm using **Option (a) — inline sample datasets** for every subtopic in this module, because the point of I1 is to demonstrate transformation *logic*, not handle real-world scale/volume (that comes later in Intermediate/Capstone modules that deal with performance tuning). Small, hand-crafted datasets let you predict the exact output row-by-row, which is the fastest way to build real intuition about window frames, rank ties, flatten explosion, etc.

Each subtopic below gives you the exact inline dataset. Save each as a `.csv` or `.json` file locally, then upload to:
```
raw/I1-mapping-dataflows-advanced/<subtopic-name>/<filename>
```
in your `stadflearningdev` ADLS Gen2 container, using **ADF Studio → Manage → Linked services → (your ADLS LS) → Storage Explorer**, or Azure Storage Explorer desktop app, or:
```bash
az storage fs directory create \
  --file-system raw \
  --name "I1-mapping-dataflows-advanced/window-rank" \
  --account-name stadflearningdev
```

---

# SUBTOPIC 1 — Window Transformation (rank, dense rank, lag/lead)

### 1. WHAT
The **Window transformation** applies an aggregate or ranking function **over a defined "window" (partition + sort order) of rows**, without collapsing the rows the way a GroupBy/Aggregate does. Every input row survives; you're just adding a computed column next to it (e.g., `RowRank`, `RunningTotal`, `PreviousValue`).

### 2. WHY
In production ETL you constantly need row-relative logic that plain filters/joins can't express:
- "What is this customer's order rank by date?" (dedup, latest-record selection)
- "What was the previous day's closing price for this stock?" (lag)
- "What is the running 7-day sales total per store?" (frame-based aggregate)
- "Which row is the first/last row for this customer in this batch?" (dedup keys before a Surrogate Key or Alter Row step)

Without a Window transformation you'd have to self-join the stream, which is slower and error-prone at scale on Spark (data shuffling, skew). Window pushes this down to Spark's native `Window` function — which is exactly what ADF Data Flow compiles it to under the hood.

### 3. WHERE ELSE
- SQL: `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`, `LAG()/LEAD()`, `RANK()/DENSE_RANK()` — Window transformation is the visual equivalent.
- Databricks/Spark SQL: same `Window` API you'll meet again in I4+ when you move logic into notebooks.
- Power BI/DAX: `RANKX`, time-intelligence functions solve the same conceptual problem in a BI layer.
- Financial services: running balances, previous-transaction comparisons for fraud detection.
- IoT/telemetry: lag/lead between sensor readings to compute deltas.

### 4. HOW — exact steps in ADF Studio
1. Open your Data Flow (or create new: **Author (pencil icon) → Data flows → New data flow**).
2. Add a **Source** transformation pointing at your dataset (see sample data below).
3. Click the **+** on the bottom-right of the Source (or any upstream transformation) → under **Multiple Inputs/Outputs**, select **Window**.
4. In the **Window** transformation configuration panel, four tabs matter:
   - **Over** tab: click **Add column** → pick the column(s) to `PARTITION BY` (e.g., `CustomerID`).
   - **Sort** tab: click **Add column** → pick the column(s) to `ORDER BY` inside each partition (e.g., `OrderDate` Ascending).
   - **Range** tab: define the **window frame**:
     - **Unbounded preceding to current row** (default, good for running totals)
     - **Unbounded preceding to unbounded following** (whole partition, good for rank/lag-lead over the full group)
     - Or a numeric offset frame (e.g., 2 preceding to current row for a 3-row moving average).
   - **Window columns** tab: this is where you actually add the output column(s):
     - Click **+ Add** → give it a **name** (e.g., `OrderRank`)
     - Click the expression box → pick from the **Window** function category in the expression builder:
       - `rank()` — standard rank, ties share rank, gaps after ties (1,1,3)
       - `denseRank()` — ties share rank, no gaps (1,1,2)
       - `rowNumber()` — always unique sequential number, ties broken arbitrarily by sort stability
       - `lag(column, offset, default)` — value from `offset` rows before, within partition/sort
       - `lead(column, offset, default)` — value from `offset` rows after
       - `cumeDist()`, `percentRank()`, `ntile(n)` — also available, useful for percentile bucketing
5. Add a **Sink** transformation, map columns, and you're ready to debug/run.

**Sample inline dataset** (`orders_window.csv`):
```csv
CustomerID,OrderID,OrderDate,Amount
C1,O100,2024-01-05,120
C1,O101,2024-01-09,80
C1,O102,2024-01-20,200
C2,O200,2024-01-02,50
C2,O201,2024-01-02,50
C2,O202,2024-01-15,300
```

### 5. EDGE CASES & gotchas
- **`rank()` vs `denseRank()` vs `rowNumber()`** is a top-3 ADF interview question — know the exact tie-behavior difference cold (see above).
- If you forget to set a **Sort** column, `lag`/`lead`/`rank` results become **non-deterministic** — Spark partitions data across workers and without an explicit order, row order within a partition isn't guaranteed. This is the #1 production bug with Window transformations.
- **Performance**: an `Unbounded preceding to unbounded following` frame across a huge partition (e.g., partitioning by a near-constant column) causes **massive data shuffling** and can blow out cluster memory — always partition on a reasonably high-cardinality key.
- `lag`/`lead` at partition boundaries return your specified **default value** (often `null`) — always set a sensible default, don't leave it blank if downstream logic isn't null-safe.
- Window transformation **cannot reduce row count** — if you need fewer rows (e.g., "only the latest order per customer"), you still need a **Filter** transformation *after* the Window step, filtering `WHERE OrderRank == 1`.
- Ties in **rank() based dedup logic**: if two rows have an identical partition+sort key (see `C2` rows above, same date), both get the same rank — decide up front whether that's acceptable or whether you need a secondary sort tiebreaker column (e.g., `OrderID`) to force determinism.

---

# SUBTOPIC 2 — Pivot & Unpivot Transformation

### 1. WHAT
**Pivot** turns distinct **row values into columns**, aggregating as it goes (rows→columns). **Unpivot** does the reverse: turns **columns into row values** (columns→rows), also called "melting" data in pandas/R terminology.

### 2. WHY
- **Pivot**: business users and downstream reporting tools (Power BI, Excel) usually want a wide table — e.g., "one column per month" for a sales summary — rather than a long/tall table. You pivot right before the sink to shape data for consumption.
- **Unpivot**: source systems (especially exports from Excel or legacy mainframes) often arrive **wide** — e.g., `Jan_Sales, Feb_Sales, Mar_Sales...` as 12 separate columns — but your data warehouse fact table needs a **normalized long format**: `Month, Sales`. Unpivot is almost always your **first transformation after Source** when ingesting wide legacy exports.

### 3. WHERE ELSE
- SQL Server `PIVOT`/`UNPIVOT` operators; pandas `.pivot_table()` / `.melt()`; Excel PivotTables — same concept, different engine.
- Finance: turning a wide "12-months-as-columns" budget export into a proper time-series fact table (Unpivot).
- Retail analytics: pivoting a long sales-by-category table into a wide "category as column" matrix for a dashboard.

### 4. HOW — Pivot
1. Add transformation → **Schema modifier** category → **Pivot**.
2. **Group by** tab: pick the column(s) that stay as rows (e.g., `Region`).
3. **Pivot key** tab: pick the column whose **distinct values become new column headers** (e.g., `Month`). You can restrict to specific values manually, or let ADF auto-detect distinct values at debug time (**"Use as new column name"** checkbox).
4. **Pivoted columns** tab: pick the value column to aggregate (e.g., `Sales`) and the **aggregate function** (`sum()`, `avg()`, `max()`, `min()`, `count()`, `first()`, `last()`, `collect()` for arrays). You must choose an aggregate — Pivot **always aggregates**, even if there's logically only one row per group/key combination.
5. Optionally set a **Column name pattern** (prefix/suffix, e.g., `Sales_{Month}`).

### 4. HOW — Unpivot
1. Add transformation → **Schema modifier** category → **Unpivot**.
2. **Ungroup by** tab: pick the columns to **keep as-is** (e.g., `Region`, `Year`).
3. **Unpivot key** tab: name the new column that will hold the **former column names** (e.g., `Month`), then in **Unpivoted columns**, either select specific input columns to melt (`Jan, Feb, Mar...`) or use a pattern match.
4. **Unpivoted columns** tab: name the new column that will hold the **former values** (e.g., `Sales`).

**Sample inline dataset** (`wide_sales.csv`) — for practicing Unpivot then re-Pivot:
```csv
Region,Jan,Feb,Mar
East,100,150,120
West,80,90,95
```

### 5. EDGE CASES & gotchas
- Pivot **requires an aggregate function** even for 1:1 data — a common beginner mistake is expecting a plain "reshape" with no aggregation; ADF's Pivot doesn't support that, you must pick `first()` if you just want the single existing value passed through.
- If your **Pivot key** column has **high cardinality** (e.g., pivoting by `CustomerID` instead of `Month`), you'll generate hundreds/thousands of new columns — this is almost always a modeling mistake; Pivot keys should be **low-cardinality, known-at-design-time-ish** dimensions.
- **Schema drift risk**: if new distinct values appear in the pivot key column in future runs (e.g., a 13th "adjustment month" appears), your **downstream schema changes** — this breaks strongly-typed sinks (SQL tables with fixed columns) unless you've planned for schema drift (subtopic 11) or fixed the value list manually in the Pivot key tab.
- Unpivot **column name pattern matching**: if you have 50 wide columns to melt, typing them individually is painful — ADF Unpivot's "Unpivoted columns" supports a **pattern-based rule** (e.g., regex-like matching on column name), use it instead of manual selection for wide tables.
- Interviewers commonly ask: "how would you turn 12 monthly columns into a long format at scale, and what happens to nulls?" — By default, **Unpivot drops rows where the value is null** (configurable) — know that this is opt-out, not automatic silent inclusion.

---

# SUBTOPIC 3 — Rank Transformation

### 1. WHAT
The **Rank transformation** is a **dedicated, simpler transformation** that assigns a rank number to rows based on a sort condition — it's essentially a **pre-built shortcut for the "rank" use case of Window**, without needing to configure the full Window UI (Over/Sort/Range/Window columns).

### 2. WHY
Production data flows favor **readability and maintainability** — if all you need is "give me a rank column," using the dedicated Rank transformation instead of a full Window transformation makes the data flow diagram self-documenting to the next engineer who opens it. It also reduces configuration surface area (fewer places to make a mistake) for the single most common use case: deduplication via ranking.

### 3. WHERE ELSE
- Deduplication patterns across every ETL tool (Informatica "Rank" transformation is a direct historical parallel — ADF's naming is not a coincidence).
- Leaderboard/gamification features in apps.
- "Top N per group" reporting (top 3 products per category).

### 4. HOW
1. Add transformation → **Formatters**/**Schema modifier** category (in current ADF Studio it's grouped near Window under the same "+" menu) → **Rank**.
2. **Sort** tab: add the column(s) to order by, choose Ascending/Descending per column (e.g., `Amount` Descending).
3. Rank settings: give the output column a **name** (e.g., `SalesRank`), and choose:
   - **Dense rank** checkbox — if checked, behaves like `denseRank()`; if unchecked, behaves like standard `rank()` (gaps after ties).
4. Optionally, this transformation also supports partition-like grouping in some ADF Studio versions via **Group by** — if your version doesn't show it directly on Rank, use Window instead for partitioned ranks (Rank on its own, without a Window "Over" tab, ranks across the **entire stream**, not per group — this is the single biggest gotcha, see below).

**Sample dataset**: reuse `orders_window.csv` from Subtopic 1.

### 5. EDGE CASES & gotchas
- **Critical distinction for interviews**: the standalone **Rank transformation ranks across the WHOLE incoming stream** unless your ADF Studio version exposes a group-by option — if you need **per-group ranking** (e.g., rank per `CustomerID`), the safer, more explicit, and universally-available choice is the **Window transformation** with an `Over` partition. Many teams standardize on "always use Window for ranking" specifically to avoid this ambiguity — know both, but default to Window in real projects unless the whole-stream rank is genuinely what you want (e.g., "top 10 orders company-wide").
- Rank output is **not stable** without a fully deterministic sort — same non-determinism gotcha as Window: always add a tiebreaker column (e.g., a surrogate ID) to the Sort list if ties are possible and you need reproducible results.
- Combining **Rank + Filter (rank == 1)** is the single most common **deduplication pattern** you will build in production ADF pipelines — practice it explicitly.

---

# SUBTOPIC 4 — Surrogate Key Transformation

### 1. WHAT
The **Surrogate Key transformation** adds an **incrementing integer key column** to every row in the stream — a system-generated, meaningless-by-design unique identifier, as opposed to a natural/business key (like `CustomerEmail` or `SKU`).

### 2. WHY
This is a **data warehousing fundamental**, especially for **dimension tables in a Star Schema**:
- Natural/business keys can **change** (a customer's email changes, a product SKU gets reissued) — surrogate keys never change, which is required for stable foreign-key relationships in fact tables.
- Surrogate keys are required to implement **Slowly Changing Dimensions (SCD Type 2)** — each version/row of a changed dimension record needs its own unique surrogate key even though the natural key (`CustomerID`) repeats across historical versions.
- Integer surrogate keys are **faster to join on** than composite natural keys or long string keys, at scale, in the warehouse.

### 3. WHERE ELSE
- Every dimensional modeling methodology (Kimball) mandates surrogate keys for dimension tables.
- Databricks Delta Lake: `IDENTITY` columns solve the same problem natively at the table level (you'll meet this in later modules).
- SQL Server: `IDENTITY(1,1)` columns are the classic RDBMS equivalent.

### 4. HOW
1. Add transformation → **Schema modifier** category → **Surrogate Key**.
2. **Key column** field: name the new output column (e.g., `CustomerSK`).
3. **Start value** field: the number to start counting from (default `1`).
4. Click **Add source** on the debug panel and run — the column populates sequentially.

**Sample dataset**: any small CSV, e.g. reuse `orders_window.csv`.

### 5. EDGE CASES & gotchas
- **This is NOT globally unique across parallel partitions the way you might assume from a single-node mental model.** Under the hood, Data Flows execute on a **distributed Spark cluster**. ADF's Surrogate Key transformation handles this correctly by using Spark's `monotonically_increasing_id()`-style approach internally — but the crucial gotcha for interviews and production is: **values are guaranteed unique and increasing, but NOT guaranteed sequential/gapless** (i.e., you might get 1, 2, 3, 100000000001, 100000000002 depending on partition boundaries at high scale). If your business requires a **truly gapless sequence**, Surrogate Key transformation is the wrong tool — you need a database `IDENTITY` column or a single-partition coalesce (which kills parallelism/performance).
- Always place Surrogate Key **after** any Filter/Conditional Split/Dedup steps in your flow — if you generate the key too early and then drop rows downstream, you'll have "gaps" in what you might have wrongly assumed was a gapless sequence anyway (reinforces the point above).
- For **incremental loads** (new batch runs appended to an existing dimension table), the **Start value must be parameterized** from "current max key + 1" in the target table — otherwise every run restarts at 1 and **collides with existing keys**. The standard production pattern: a **Lookup activity** in the pipeline (upstream of the data flow) queries `SELECT MAX(CustomerSK) FROM DimCustomer`, and that value is passed into the data flow as a **parameter**, added to the Surrogate Key's start value via a Derived Column afterward (Surrogate Key transformation itself only accepts a literal integer for Start value in older UI versions — check via the parameter/expression icon next to Start Value; many current ADF Studio versions do allow an expression here — verify at build time and use a Derived Column fallback if not).

---

# SUBTOPIC 5 — Flatten Transformation (arrays/nested JSON)

### 1. WHAT
The **Flatten transformation** takes **hierarchical/nested data** (an array field within a JSON document) and **"un-nests" it into multiple flat rows** — one output row per array element, similar to SQL's `UNNEST`/`CROSS APPLY OPENJSON`, or `explode()` in Spark (which is literally what it compiles to).

### 2. WHY
Source systems that emit JSON (REST APIs, event streams, NoSQL exports like Cosmos DB) very commonly nest **one-to-many relationships inside a single document** — e.g., one `Order` document containing an array of `OrderLines`. Relational sinks (SQL DB, Synapse, Delta tables meant for BI tools) need this as **separate rows** (one per order line) to be queryable and joinable normally. Flatten is the standard bridge between document-shaped source data and row-shaped analytical data.

### 3. WHERE ELSE
- Spark: `explode()` / `explode_outer()` functions — direct equivalent (outer = keep parent row even if array is empty, "outer" behavior is configurable in ADF's Flatten via **"Unroll by" / "keep rows with empty/null arrays"** settings).
- Cosmos DB / MongoDB ingestion pipelines universally need this step.
- E-commerce: order → order-line explosion; social media: post → array-of-comments explosion.

### 4. HOW
1. Add transformation → **Formatters** category → **Flatten**.
2. **Unroll by** dropdown: select the **array field** to explode (e.g., `OrderLines`). If your JSON has multiple nested arrays, you flatten **one array per Flatten transformation** — chain multiple Flatten steps for multiple arrays at different nesting levels.
3. **Unroll root** (advanced setting, may appear as **"Unroll root"** dropdown): controls at which hierarchy level the unroll happens if you have deeply nested structures (array-within-array).
4. **Input columns / Mapping** tab: map which fields from the parent object AND from inside the array element you want to keep/rename in the flat output — this is exactly like a Select/projection.
5. If the array can be **empty or null** for some rows, check the flatten behavior setting for whether to **drop the parent row entirely** or **keep it with nulls for the array-derived columns** (equivalent to Spark's `explode` vs `explode_outer`) — configure per your business need (usually you want `explode_outer`/keep-parent-row so you don't silently lose orders that legitimately have zero line items).

**Sample inline dataset** (`orders_nested.json`):
```json
[
  {
    "OrderID": "O100",
    "CustomerID": "C1",
    "OrderDate": "2024-01-05",
    "OrderLines": [
      { "SKU": "A1", "Qty": 2, "UnitPrice": 10 },
      { "SKU": "B2", "Qty": 1, "UnitPrice": 30 }
    ]
  },
  {
    "OrderID": "O101",
    "CustomerID": "C2",
    "OrderDate": "2024-01-09",
    "OrderLines": []
  }
]
```
Upload this as a **JSON dataset** (Source settings: **Document form → Array of documents**, since the file is a JSON array at the root).

### 5. EDGE CASES & gotchas
- **Row explosion / fan-out**: flattening a 1,000-row source where each row has an average 20-element array produces **20,000 output rows**. This is often forgotten when estimating data flow costs/runtime downstream — always account for fan-out in capacity planning.
- **Empty array handling** is the #1 interview/production gotcha: decide explicitly whether an order with zero line items should **disappear** from your flattened output or **survive as one row with null line-item fields**. Getting this wrong silently drops legitimate parent records — always test with an empty-array row in your sample data (as done above with `O101`).
- **Nested-within-nested JSON** (array inside an object inside another array) requires **multiple chained Flatten transformations**, one level at a time — plan your flow left-to-right in the order of nesting depth.
- **Source JSON document form setting matters enormously**: "Single document," "Document per line," and "Array of documents" produce completely different parsing results for the *same* file content — a very common early mistake is picking the wrong document form and getting a parsing error or a single giant row.
- Combine with **Derived Column afterward** to reconstruct computed fields that need both parent-level and child-level data together (e.g., `LineTotal = Qty * UnitPrice`) — Flatten only reshapes, it doesn't compute.

---

## Module I1 Progress Tracker — Part 1 of 3

| Subtopic | Status |
|---|---|
| 1. Window transformation (rank, dense rank, lag/lead) | ✅ Done |
| 2. Pivot & Unpivot transformation | ✅ Done |
| 3. Rank transformation | ✅ Done |
| 4. Surrogate Key transformation | ✅ Done |
| 5. Flatten transformation (arrays/nested JSON) | ✅ Done |
| 6. Parse transformation (embedded JSON/XML text) | ⬜ Remaining — Part 2 |
| 7. Conditional Split transformation | ⬜ Remaining — Part 2 |
| 8. Alter Row (insert/update/delete/upsert policies) | ⬜ Remaining — Part 2 |
| 9. Assert transformation (data-quality checks) | ⬜ Remaining — Part 2 |
| 10. Cast transformation | ⬜ Remaining — Part 2 |
| 11. Schema drift handling & auto-mapping | ⬜ Remaining — Part 3 |
| 12. Parameterized data flows | ⬜ Remaining — Part 3 |
| 13. Data flow debug settings & row limits | ⬜ Remaining — Part 3 |
| 14. Reusable/generic data flow patterns | ⬜ Remaining — Part 3 |
| Module Mastery Check (recap, 10–15 practice Qs, practice target, readiness checklist) | ⬜ Remaining — end of Part 3 |

**Continuation instruction to paste back to me:**
> Continue Module I1 (Mapping Data Flows: Advanced Transformations), Part 2 of 3. Cover remaining subtopics: Parse transformation, Conditional Split transformation, Alter Row (insert/update/delete/upsert policies), Assert transformation, Cast transformation.
