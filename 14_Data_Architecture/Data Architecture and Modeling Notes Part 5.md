# Data Architecture and Modeling Notes: Part 5 of 5

> **Where we are:** Part 4 built the OLTP side: requirements, ER diagram, keys, cardinality, normalization. Now we take that operational database as a **source** and build the **OLAP side**: the dimensional model the business actually queries. This is the final part.
>
> **This part covers:** how OLAP modeling starts (medallion + one big table), why we don't normalize here, DBA vs data engineer modeling, facts and dimensions, star vs snowflake, designing the star schema from the one big table, surrogate keys, the full hands-on build in Spark SQL (from the repo notebook), fact table types, dimension table types, slowly changing dimensions (0 to 3), and the SCD Type 1 `MERGE` hands-on.

---

## 1. How OLAP modeling starts

### 1.1 Requirements again, but more technical
You still start with requirement gathering. The difference: the OLTP database has *everything* (it just dumps every piece of operational data), while an OLAP model is built for a **specific purpose** (a finance warehouse, an operations warehouse, one team's model). So you decide which source tables you need. The people you talk to are more technical this time: data scientists, analytics engineers, analytics managers who use the data directly, plus the business stakeholders who build reports.

### 1.2 The modern way: medallion layering
We don't model directly on the OLTP database. We layer the data:

| Layer | What it does |
|---|---|
| **Bronze (raw)** | A **replica of the source**, no changes. Loaded **incrementally** (first run: everything; later runs: only new records, e.g. today's thousand new orders). How often depends on your ingestion architecture: daily/hourly for batch, seconds for real-time. |
| **Silver (transformed)** | Cleaned, enriched, transformed and aggregated data. The modern practice is **OBT: One Big Table**: join all the tables and columns you need into a single wide table. |
| **Gold (modeled)** | Break that one big table into small tables: the **dimensional model** (facts and dimensions). This is where the OLAP data modeling happens. |

**Why OBT in silver?** Earlier, people curated and transformed data and stored it table by table. Now compute is fast and cheap, so we simply join everything into one table; it's seen as performant and convenient. Then gold splits it back into small, purpose-built tables.

> Same layering you saw in Parts 2 and 3 (bronze/silver/gold, or staging/transformation/core). Different words, same idea.

### 1.3 Why we do NOT normalize in OLAP
This feels like a contradiction: "you spent a whole part telling me to normalize!" The reason is the goal:

- OLTP: store one transaction instantly; save storage; avoid inconsistency. So normalize.
- OLAP: query **millions or billions of rows**. We care about **speed and report refresh time**, not storage cost. When a manager clicks a filter, the report should refresh immediately. A normalized model means many joins, which we can't afford.

So the gold layer is **denormalized**. Redundancy is allowed. Storage in a data lake/lakehouse is cheap enough that we don't worry about it. Still, it's a *model*, not a random dump: it follows the dimensional rules below.

### 1.4 DBA vs data engineer modeling
- **DBAs / backend engineers** work on the operational database and use **ER diagrams and normal forms** (1NF, 2NF, 3NF).
- **Data engineers** building warehouses use the **dimensional model**: facts and dimensions. They are not normalizing.
- But as a data engineer you need to know **both**: understanding the OLTP source lets you build better pipelines, and the dimensional model is built on top of it.

(This lines up with the three layers from Part 4. Dimensional modeling is a kind of *logical-layer* technique: after the conceptual layer, it says "store your data as facts and dimensions". The physical layer is then the real tables with constraints.)

---

## 2. Facts and dimensions

In a dimensional model, **every table is either a fact table or a dimension table**.

### 2.1 Dimension tables = context
- A dimension answers **who, what, where, when**: customer, product, region, date.
- They hold **contextual (mostly textual) information**: product name, category name, customer email.
- **No aggregatable numbers.** The test: *would you sum, average, min or max this column?* If yes, it doesn't belong in a dimension.
  - **IDs** are numeric, but not aggregatable (nobody sums product IDs), so they're fine.
  - **Product price and stock quantity** in a products dimension: these are just attributes of the product ("a pen costs 10 bucks"), not "how much was spent on an order". The *amount actually paid* comes from the order items. So price and stock can live in the dimension. (Context can be string or numeric; what matters is whether you aggregate it.)
- **One dimension per theme/context.** Think of dimensions as theme-focused tables: a dedicated table for products, one for customers, and so on.
- Dimensions are **denormalized**: a products dimension can hold category and sub-category directly, even if normalization would split them. It's allowed.

### 2.2 Fact tables = numbers (measures)
- Store **numbers you can aggregate** (quantity, price, order amount, shipment amount, payment amount) **plus the keys** that link to the dimensions.
- The fact table is **the only table at the most granular level**: one row per record of the source data (one transaction = one row). No aggregation.
- **Relationship fact-to-dimension is always many-to-one:** many fact rows, one matching dimension row.
- Usually **one fact table with many dimensions around it**, but you can have **multiple fact tables**, each for a specific goal (for example one for orders, another for cancelled orders). Fact tables are goal-specific or domain-specific.
- **Always build dimensions first**, then the fact table, because the fact needs the dimensions' keys.

### 2.3 Why this works
> Revenue by customer? Join the fact to `dim_customers`. Revenue by region? `dim_region`. By month? `dim_date`. The fact table holds the numbers; each dimension adds one kind of context to those numbers.

---

## 3. Star schema vs snowflake schema

"Schema" here means the **design/logical structure of the model**, not a database schema.

| | Star schema | Snowflake schema |
|---|---|---|
| Structure | One fact table in the middle, dimensions directly attached to it. **No hierarchy** between dimensions. | Same, but a dimension can attach to **another dimension** (indirect link to the fact). |
| Looks like | A star | A snowflake (branches off branches) |
| Maintenance | Simple, easy | More complex |
| Performance | Fewer joins | More joins, usually slower |
| Usage | **~90 to 99%** of modern solutions | Rare; know it, but avoid it if you can |

Example of a snowflake: dimension 3 is attached to the fact table, and dimension 5 is attached **to dimension 3** (so only indirectly to the fact). The fix is simple: **join dim 5 into dim 3** and attach one wider dimension directly to the fact. That converts snowflake into star, which is the recommended approach, though there are cases where you shouldn't or can't.

**Why we rarely snowflake now:** we used to care about storage; now we care about performance, and snowflaking adds joins.

(The products dimension in the hands-on later has category repeated across rows. That's a snowflake *candidate* (category could be its own dimension), but we keep it in the product dimension to stay a star.)

---

## 4. Designing the star schema from the one big table

Take the OBT (the join of customers, orders, order items, products, payments, shipments, store branch; we also add a quantity and a line-amount column to order items so the fact table has more measures). Now we break it down.

Ask for each theme: **what is the context?**

| Dimension | Contains (context) | Notes |
|---|---|---|
| **dim_customers** | customer ID, first name, last name, email, phone, date joined | customer-specific context |
| **dim_products** | product ID, name, category, price, stock quantity | price/stock are descriptive here, not aggregated |
| **dim_branch** (store branch) | branch ID, name, location | |
| **dim_payments** | payment ID, payment method, payment status, transaction status | **payment amount is a measure, so it goes to the fact, not here** |
| **dim_shipments** | shipment ID, carrier, tracking number, status, delivery date | all context |
| **dim_date** | order date and all its derived pieces (day, month, year, ...) | we usually build a **dedicated date dimension** with all the date functions, rather than keeping dates only in the fact |

**Fact table (for example `fact_sales` / `fact_orders`):** order ID, **total amount, payment amount, quantity, line amount** (these are the measures), plus the **IDs/keys** of every dimension. Every dimension's key is stored in the fact table; that's how you join.

Colors in the diagram are only for readability (one color per dimension key).

---

## 5. Keys in the dimensional model: surrogate keys

### Business key vs surrogate key
- **Business key:** the real ID from the source, like `customer_id = 101`. It has a **business meaning**.
- **Surrogate key:** a **fake/pseudo key** we generate purely to join. It has **no meaning**; it's just a key (typically 1, 2, 3...).

### Why use them
- Real IDs can be long and inconvenient to join on.
- A neat auto-incrementing integer is smaller and simpler.
- It's a **design choice, not a hard rule**: you can join on IDs. But in the industry we mostly use surrogate keys.
- The fact table **stores the surrogate keys**, instead of the descriptive columns, so we remove the customer name/email/etc. from the fact and put just `DimCustomersKey` there.

### Dimensions have duplicates in the source: use DISTINCT
In the one big table, customer 101 appears twice. The dimension should have **one row per customer**, so we take distinct records. That's why joins from fact to dimension are many-to-one, and why only the fact table is at the most granular level.

### How to generate a surrogate key
- **SQL:** `ROW_NUMBER() OVER (ORDER BY <some column>)`.
- **PySpark:** `monotonically_increasing_id()`.
- Order doesn't matter much (it's just a surrogate).

### Degenerate dimension (preview)
If the only context you have for orders is the **order ID** (no order name or other attributes), a dimension would have just one column, so we skip it and **keep the order ID in the fact table**. That's a *degenerate dimension* (more in Section 8).

---

## 6. Hands-on: building the dimensional model in Spark SQL

This is the repo notebook flow. (Database names here are the notebook's: `sales_new`, `orderDWH`, `sales_scd`. In Part 3 I used simpler names for the same pattern.)

### 6.1 Source and layers
The source is a flat `orders` table with 10 rows: `OrderID, OrderDate, CustomerID, CustomerName, CustomerEmail, ProductID, ProductName, ProductCategory, RegionID, RegionName, Country, Quantity, UnitPrice, TotalAmount`. Customers 101 and 104 appear twice, which is why DISTINCT matters when we build dimensions. The incremental-loading work from Part 3 gave us staging and a transformation view:

```sql
CREATE DATABASE orderDWH;

-- Staging layer (raw copy of the source)
CREATE OR REPLACE TABLE orderDWH.stg_sales
AS SELECT * FROM sales_new.orders;

-- Transformation layer (view)
CREATE VIEW orderDWH.trans_sales
AS SELECT * FROM orderDWH.stg_sales WHERE Quantity IS NOT NULL;
```
`trans_sales` is our "one big table"/master data: the starting point for dimensions and fact.

### 6.2 The pattern for every dimension
1. **Create the empty dimension table** (with the surrogate key column).
2. **Create a view** that picks the distinct context columns and generates the surrogate key.
3. **`INSERT INTO` the dimension from the view.**

### 6.3 DimCustomers (the one that teaches the lesson)
Candidate columns: `CustomerID, CustomerName, CustomerEmail`. The joining/business key is `CustomerID` (a name can repeat across users; email could work but we pick the ID).

```sql
CREATE OR REPLACE TABLE orderDWH.DimCustomers (
  CustomerID INT,
  CustomerName STRING,
  CustomerEmail STRING,
  DimCustomersKey INT
);

CREATE OR REPLACE VIEW orderDWH.view_DimCustomers AS
SELECT T.*, row_number() OVER (ORDER BY T.CustomerID) AS DimCustomersKey
FROM (
  SELECT DISTINCT(CustomerID) AS CustomerID, CustomerName, CustomerEmail
  FROM orderDWH.trans_sales
) AS T;

INSERT INTO orderDWH.DimCustomers
SELECT * FROM orderDWH.view_DimCustomers;
```

**The bug worth remembering:** the first attempt put `SELECT DISTINCT` and `row_number()` in the *same* query. The insert reported **10 rows instead of the expected 7**. Why? `row_number()` gives every row a unique number, so `DISTINCT` no longer sees duplicates (the distinct is applied **after** the window column is added). **Fix:** do the distinct in a **subquery first**, then apply `row_number()` on top (as above), and use `CREATE OR REPLACE VIEW` plus re-create the table. Now it gives 7 rows. (A CTE would also work; the subquery approach was preferred.)

### 6.4 DimProducts, DimRegion, DimDate
Same pattern, different columns:

- **DimProducts:** `ProductID, ProductName, ProductCategory` + `DimProductsKey`. Gives **9 rows** (9 distinct products). The category repeats (Electronics, Accessories); that's the *snowflake candidate* mentioned earlier.
- **DimRegion:** `RegionID, RegionName, Country` + `DimRegionKey`. Gives **8 rows**.
- **DimDate:** only `OrderDate` + `DimDateKey`. Distinct is applied even though dates are unique now, **for the future** (multiple orders on one day will come).

> **Notebook typos to be aware of (don't copy blindly):**
> - In `view_DimProducts` the key column is aliased `DimCustomersKey` (copy-paste slip); it should be `DimProductsKey`.
> - In the `FactSales` DDL the column is spelled `DimCustomersKeyu`.
> - A `SELECT * FROM sales_new.orders` cell references a different database name than the `sales_scd` one used elsewhere.
> The video also hit and fixed a "schema mismatch" error when inserting into DimDate: the table had a `DimDateKey` column but the view hadn't been re-created with it yet. Fix: `CREATE OR REPLACE` the view so it includes the surrogate key.

### 6.5 Create the fact table
Fact = **order ID (degenerate dimension) + numeric measures + the four dimension keys**. We drop all the descriptive columns.

```sql
CREATE TABLE orderDWH.FactSales (
  OrderID INT,
  Quantity DECIMAL,
  UnitPrice DECIMAL,
  TotalAmount DECIMAL,
  DimProductsKey INT,
  DimCustomersKey INT,   -- (the notebook has a typo here: DimCustomersKeyu)
  DimRegionKey INT,
  DimDateKey INT
);
```

(We don't make a surrogate key for order, because there are no textual columns to build an order dimension from: degenerate dimension.)

### 6.6 Load the fact: the "key staging" step
Take the master data (`trans_sales`), keep the order ID and numeric columns, and **bring in each dimension's surrogate key with a LEFT JOIN on the business key**:

```sql
SELECT F.OrderID, F.Quantity, F.UnitPrice, F.TotalAmount,
       DC.DimCustomersKey, DP.DimProductsKey, DR.DimRegionKey, DD.DimDateKey
FROM orderDWH.trans_sales F
LEFT JOIN orderDWH.DimCustomers DC ON F.CustomerID = DC.CustomerID
LEFT JOIN orderDWH.dimproducts DP ON F.ProductID = DP.ProductID
LEFT JOIN orderDWH.DimRegion DR ON DR.Country = F.Country
LEFT JOIN orderDWH.DimDate DD ON F.OrderDate = DD.OrderDate
```
To persist the result, wrap it with `INSERT INTO orderDWH.FactSales ...` (the notebook runs the select; the point is the logic). Using a **LEFT JOIN** keeps every fact row even if a dimension match is missing.

**The result:** 10 rows, order ID + measures + four surrogate keys, no more text columns. The repeated customer 101 maps to the same key. To aggregate, join back to the dimensions on these keys and pick the columns you want.

### 6.7 The join-fan-out bug (a great interview story)
When the region join used `RegionID`, the query returned **26 rows instead of 10**, so something was multiplying rows. Investigation: dimensions customers and products joined fine (10 rows), the region join broke it. Why: `RegionID 301` ("North America") maps to **two countries** (USA and Canada), so the region dimension has *multiple rows per region ID*. `RegionID` was **not the most granular level**; **Country** is. Joining on `RegionID` matched several dimension rows per fact row, multiplying the result.

**Fix:** join on **Country** (the most granular column). Lesson: **the join key must be unique in the dimension.** Always check the grain of the dimension key.

### 6.8 What you built
A complete star schema: one fact table (`FactSales`) and four dimensions (`DimCustomers`, `DimProducts`, `DimRegion`, `DimDate`), each with a surrogate key, ready to serve analysts and BI. (When asked "what is a good example of data modeling mistakes?", the fan-out above is gold.)

---

## 7. Types of fact tables

| Type | One row equals | Notes |
|---|---|---|
| **Transaction (granular)** | **One transaction** | Most common. What we just built. No change of granularity. |
| **Periodic snapshot** | **One period** (day/week/month/year) of many transactions | A snapshot of the fact table at an interval; data is aggregated. Useful as data volumes explode. |
| **Accumulating snapshot** | **One whole process / journey** | A row holds many dates describing a lifecycle (e.g. order date, seller confirmation, dispatch, collection, delivery date; or manufacturing stages). Rare; depends on the business (logistics, manufacturing). |

---

## 8. Types of dimension tables

Don't confuse these with slowly changing dimensions (next section); they are different.

### Conformed dimension
**One dimension shared by more than one fact table.** Example: `dim_products` connects to both `fact_orders` and `fact_cancelled_orders`. The product list is the same for both, so the dimension is reused. (Many-to-one in each case.)

### Role-playing dimension
**One dimension playing more than one role for the same fact table.** Example: `dim_date` linked to the fact twice: once as **order date** (active relationship) and once as **cancel date** (inactive relationship you can switch to when needed). The same date dimension plays two roles.

### Junk dimension
A dimension with **only a handful of values**, typically combining low-cardinality flags or a couple of columns. Example: a fact table with `country` and `continent`, where the data covers only two countries in the same continent. The dimension would have just two rows ("A / X", "B / X"). Flag-like columns grouped into one small dimension are called a junk dimension.

### Degenerate dimension
A dimension that would have **only one column** (the ID) with **nothing else to map to**. Example: `order ID`: no order name or other attributes, so joining a one-column dimension adds nothing. So we **keep the order ID directly in the fact table**. (This is what we did in the build.)

> Why these matter: interviewers love "tell me about conformed dimensions". Everyone knows what a dimension is; the depth is in the types.

---

## 9. Slowly changing dimensions (SCD)

### The problem
Dimensions are not static. A customer's surname changes. A product's category changes. A new product launches. You can't rebuild the fact table or the dimension from scratch every time. **SCDs are the strategies for handling changes in dimension values.**

The magic question you ask the business: **"How do you want to record changes?"**

Like normal forms, SCDs have numbered types. We study **0 to 3**; types 4, 5, 6 exist but are very hard to maintain, rarely used, and more of a theory exercise on paper than real-world practice (just like you stop at 3NF/BCNF for normalization). In practice, **Type 1 and Type 2** dominate; Type 3 is rare but you should know it.

### Type 0: no change
The value **never changes**. Rare. Example: date of birth, an original credit score. (Typos are a different story.)

### Type 1: overwrite / upsert (update + insert)
**Update the existing record in place; insert new records.** History is **not** kept.

- Supplier 123, state California changes to Illinois: just overwrite California with Illinois.
- Formula: **existing key → update the values; new key → insert.**
- The simplest SCD and used a lot in the industry.
- Limitation: you can't answer "what was its previous value?"

### Type 2: retain full history (add a new row)
Keep the old row and **add a new row for the changed record**, with columns to tell versions apart:

| Column | Meaning |
|---|---|
| **Effective start date** | when this version became valid (e.g. the date the record was created) |
| **Effective end / expiry date** | when it stopped being valid. For a current row, use a **very far-future date** (such as 9999-01-01 or year 3000) rather than null (some teams prefer null; avoiding nulls keeps date-range filters simple). |
| **In-use / current flag** | yes/no: is this the active version? |

(Some teams use a **version number** column; many prefer start/end dates.)

**Example:** product 3 changes category from Clothing to something new:
1. Existing row: set expiry date to the change date; in-use = no.
2. Insert a new row: start date = change date; expiry = far future; in-use = yes.

Now you can answer "what was the state when this order was placed?" by checking which version's date range covers the order date. **This is the favorite when history matters** (finance teams, audits).

### Type 3: keep only the previous value (add a column)
Add a column such as **previous product category** next to the current one. You keep **limited history**: only the previous (or original) value, not everything.

- If nothing changed, current and previous are the same.
- When a product changes from Clothing to a new category, current = the new category, previous = Clothing.
- My take: it's rarely useful. Either keep all the history or none; one level of history is an awkward middle ground. But some organizations use it, so know it.
- Design choice: some keep the **original** value and overwrite the current; others shift current into previous each time.

### Types 4, 5, 6 (just awareness)
- **Type 4:** a separate **history table** (hard to justify; Type 2 does it better).
- **Type 5:** builds on 4 with a mini-dimension embedding the current profile.
- **Type 6:** a combined approach of 1, 2 and 3.
Not needed in practice.

### Summary table

| Type | Behavior | History? |
|---|---|---|
| 0 | No change | n/a |
| 1 | Overwrite / upsert | No |
| 2 | New row + start/end dates + flag | **Full** |
| 3 | Extra "previous value" column | One level |

### How to implement SCDs
- **Spark SQL / Databricks:** `MERGE` statements (very similar to upsert), as in the next section.
- **PySpark:** the equivalent DataFrame/Delta merge code.
- **Snowflake:** its own ways of doing it.
- **dbt** (and similar tools) automate much of this entirely. (As a dbt Core user you'll recognise snapshots as the Type 2 automation.)

---

## 10. Hands-on: SCD Type 1 with MERGE

Separate database `sales_scd` (note: recreating a Databricks Community Edition cluster wipes your databases, so recreate things each session).

### 10.1 Source and initial dimension
Create `sales_scd.Orders` (same columns as before) and insert the same 10 rows. Then build the products dimension from a **view** that reads incrementally and only the product columns:

```sql
CREATE OR REPLACE VIEW sales_scd.view_DimProducts AS
SELECT DISTINCT(ProductID) AS ProductID, ProductName, ProductCategory
FROM sales_scd.orders
WHERE OrderDate > '2024-02-10';   -- NOTE: the notebook's final view has this filter. For the INITIAL load the video
                                  -- uses all rows (no filter) -> 9 products; the filter is added afterwards for the incremental run.

CREATE OR REPLACE TABLE sales_scd.DimProducts (
  ProductID INT, ProductName STRING, ProductCategory STRING
);

INSERT INTO sales_scd.DimProducts
SELECT ProductID, ProductName, ProductCategory FROM sales_scd.view_DimProducts;
```
(The initial load shows **9 distinct products**. No surrogate key here: this demo is only to explain upsert; you can add one.) Hit a "duplicate column" error once by selecting `*` across the product columns incorrectly; the fix is to select exactly `ProductID, ProductName, ProductCategory`.

### 10.2 Simulate next-day changes
Insert two new source rows with dates **after the last date (2024-02-10)**: one **changes** an existing product, one is **brand new**:

- Product `201` renamed **Laptop to Gaming Laptop** (existing ID, changed value) with order date 2024-02-11.
- Product `230` **Airpods**, Electronics (new ID) with order date 2024-02-12.

The source now has 12 rows. Update the view's filter so it reads **only the incremental data** (`OrderDate > '2024-02-10'`). Querying the view now returns exactly **2 rows** (the changed one and the new one).

### 10.3 The MERGE (SCD Type 1)
```sql
MERGE INTO sales_scd.DimProducts AS trg
USING sales_scd.view_DimProducts AS src
ON trg.ProductID = src.ProductID
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```
How to read it:
- **Target** = the dimension table; **source** = the view with the new/changed rows.
- **Join condition** = the business key (`ProductID`).
- **When matched** (key exists) → update all columns (`SET *`).
- **When not matched** (new key) → insert all columns.

**Result:** the dimension has **10 rows (not 11)**: product 201 was **updated in place** to "Gaming Laptop", and product 230 **was inserted**. That's SCD Type 1 done.

> **Extending to Type 2 (my note, not from the source):** a Type 2 merge typically needs two actions on changed keys: expire the old row (set end date and in-use = no) and insert a new current row. In Delta this is commonly done with a single MERGE using a staged "changes" source or a two-step approach. Same building blocks as above, plus the date and flag columns from Section 9.

---

## 11. The whole picture, end to end

```
Sources (OLTP DB, APIs, files)
   │  incremental load
   ▼
Bronze / Staging: raw replica
   │  transform, join
   ▼
Silver / Transformation: One Big Table (OBT)
   │  split by context, add surrogate keys
   ▼
Gold / Core: star schema
   ├─ Dimensions (context): customers, products, region, date, ...  → handle changes with SCDs
   └─ Fact table (numbers + keys, most granular, many-to-one to each dim)
   │
   ▼
Data marts / BI / analysts / ML
```

**Key rules to keep in your head:**
1. Dimensions first, fact last.
2. Facts = aggregatable numbers + keys; dimensions = context.
3. Fact table is the most granular table; dims are de-duplicated.
4. Fact-to-dimension is many-to-one, so the dimension key must be unique (check the grain!).
5. Surrogate keys join; business keys identify.
6. Star over snowflake.
7. Ask the business how they want to record changes → SCD type.

---

## 12. Quick-recall Q&A

**Q1. Why don't we normalize in the gold layer?**
Because OLAP cares about read speed over storage; normalization means many joins. We denormalize into facts and dimensions.

**Q2. What is OBT and why in silver?**
One Big Table: everything joined into one wide table. Compute is fast and cheap, so it's performant and convenient; gold then splits it.

**Q3. DBA vs DE modeling?**
DBAs: ER diagrams and normal forms for OLTP. DEs: dimensional models (facts and dimensions) for OLAP; but DEs should know both.

**Q4. Fact table in one sentence?**
Aggregatable numbers plus keys, at the most granular level.

**Q5. Dimension table in one sentence?**
Contextual (who/what/where/when) descriptive data, one table per theme, no aggregatable numbers.

**Q6. Is every numeric column a fact?**
No. IDs, and descriptive numbers like a product's list price or stock, can sit in dimensions. The test is whether you'd aggregate it.

**Q7. Star vs snowflake?**
Star: dimensions directly attached to the fact, no hierarchy, simplest, ~90 to 99% usage. Snowflake: dimensions attached to dimensions, more joins.

**Q8. How do you convert snowflake to star?**
Join the sub-dimension into its parent dimension.

**Q9. What is a surrogate key and why use one?**
A meaningless generated key (row_number / monotonically_increasing_id) used to join; simpler than long business IDs.

**Q10. Why build dimensions before the fact?**
The fact needs the dimensions' keys.

**Q11. Why is fact-to-dimension many-to-one?**
Fact has every transaction; each dimension has one de-duplicated row per entity.

**Q12. Why did DISTINCT + row_number() give 10 rows instead of 7?**
row_number() makes every row unique before distinct runs. Do distinct in a subquery first.

**Q13. Why did the join return 26 rows instead of 10?**
The join key (RegionID) wasn't unique in the dimension (one region maps to several countries). Join on the most granular column (Country).

**Q14. Three types of fact tables?**
Transaction (one row = one transaction), periodic snapshot (one row = one period), accumulating snapshot (one row = one process/journey).

**Q15. Conformed vs role-playing vs junk vs degenerate?**
Conformed: shared across multiple facts. Role-playing: one dim, multiple roles for one fact (order date and cancel date). Junk: tiny dimension of flags/few values. Degenerate: only an ID, kept in the fact.

**Q16. SCD types 0 to 3?**
0: no change. 1: overwrite (upsert), no history. 2: new row with start/end dates + flag, full history. 3: extra previous-value column, one level.

**Q17. Which SCD do you use in practice?**
Mostly Type 1 and Type 2; Type 3 is rare; 4 to 6 almost never.

**Q18. How does MERGE implement Type 1?**
Match on business key; when matched, update; when not matched, insert.

**Q19. What do you put as the end date for the current row in Type 2?**
A far-future date (like 9999-01-01), or null if your team prefers.

**Q20. Why are LEFT JOINs used when building the fact?**
To keep every fact row even if a dimension match is missing.

---

## 13. Wrapping up the whole series

You've now been through all five parts:

1. **Part 1:** architecture foundations, maturity, ADS, evolution.
2. **Part 2:** wrappers (marts, fabric, mesh, medallion) and processing design (batch, Lambda, Kappa).
3. **Part 3:** warehouse design, ETL, staging/core, incremental loading, first hands-on.
4. **Part 4:** modeling fundamentals and OLTP design: layers, keys, cardinality, normalization.
5. **Part 5:** OLAP/dimensional modeling, fact and dimension types, SCDs, and the repo notebook code.

**Open items I flagged along the way:**
- **Data virtualization** (Part 2): named in the source but never actually explained, so I didn't invent an explanation.
- The **notebook typos** in Section 6 are in the original repo code; fix them if you re-run it.

**A suggested revision order:** re-do the Part 3 pipeline, then rebuild the star schema in Section 6 yourself without peeking, then add an SCD Type 2 version of `DimProducts`. If you can explain the "26 rows" and "10 instead of 7" bugs out loud, you've understood the material.
