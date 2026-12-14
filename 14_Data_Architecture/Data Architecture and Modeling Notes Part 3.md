# Data Architecture and Modeling Notes: Part 3 of 5

> **Where we are:** Part 1 gave you the foundations (architecture, maturity, ADS, evolution). Part 2 covered the wrappers (marts, fabric, mesh, medallion) and processing design (batch, Lambda, Kappa). Now we move from "how the whole system is shaped" to "how the data inside the warehouse is shaped and loaded".
>
> **This part covers:** why we model data, OLTP vs OLAP modeling, Inmon vs Kimball vs the modern hybrid, a first look at dimensional modeling and SCDs, database vs data warehouse, the warehousing process, ETL, staging and core layers, incremental loading with CDC, and a hands-on in Databricks with Spark SQL.
>
> **Coming next:** Part 4 (modeling fundamentals and OLTP design), Part 5 (dimensional modeling, SCDs, and the repo notebook code).

---

## 1. Why do we even model data?

Let me start with the question everyone skips. You already know *how* to create tables. The real question is *why* the shape of those tables matters.

There are two big reasons:

1. **Communication between data.** Data in a system is never a lonely table. Customers relate to orders, orders relate to products, products relate to suppliers. A model is the agreed map of how these things connect. Without it, every engineer, analyst and application invents their own idea of how data relates, and nothing lines up.
2. **Reducing storage cost (and redundancy).** If you store a customer's name and address on every single order row, you repeat the same text millions of times. Split it into a customer table and an order table linked by a key, and you store it once. Less storage, fewer inconsistencies (change an address in one place, not in a million rows).

Keep these two in mind. Normalization is the tool for the second reason, and relationships/keys are the tool for the first. Both come back in Part 4.

---

## 2. OLTP modeling vs OLAP modeling

The same business data gets modeled **differently** depending on what the system is for.

| | OLTP modeling | OLAP modeling |
|---|---|---|
| Purpose | Run the business (insert, update, delete one record at a time) | Analyze the business (read huge volumes, aggregate) |
| Typical owner | DBAs, software engineers, backend developers | Data engineers, data architects |
| Shape | Highly **normalized** (many small tables, 3NF) | **Denormalized / dimensional** (fewer, wider tables: facts and dimensions) |
| Optimized for | Fast writes, data integrity, no redundancy | Fast reads, simple joins, aggregations |
| Example | An app's orders database | A sales data warehouse |

### Why they differ
- In OLTP you update one customer's phone number. If the phone number lived in many places, you'd risk inconsistency. So you normalize: store it once.
- In OLAP you ask "total revenue by country by month for 3 years". Doing 8-table joins over billions of rows is painful. So you pre-shape the data so common questions need few joins.

### The hybrid idea: normalization in the warehouse too
In a modern warehouse, you often don't pick just one. The first layer of the warehouse can be **normalized** (to integrate many source systems cleanly without redundancy), and the layer after that is **dimensional** (for fast analytics). Hold that thought, because it is exactly the modern hybrid in the next section.

> **Tie-in:** Think of your PySpark habit. Raw → cleaned → business-ready. The "cleaned/integrated" layer can be normalized; the "business-ready" layer is dimensional.

---

## 3. Inmon vs Kimball vs the modern hybrid

These are the two classic philosophies for building a warehouse. You will be asked about them in interviews.

### 3.1 Inmon: top-down
Start with the **whole enterprise**, then go down to departments.

1. Pull data from all sources into a central **Enterprise Data Warehouse (EDW)**, modeled in **3NF (normalized)**.
2. From that EDW, build **data marts** per department (sales mart, finance mart, HR mart), usually in dimensional form.

- **Strength:** one consistent, integrated, enterprise-wide "single source of truth"; low redundancy.
- **Weakness:** big upfront design effort, takes long before business sees value, heavy.

### 3.2 Kimball: bottom-up
Start with **business processes** and go up.

1. Build **dimensional models** (facts + dimensions, star schemas) directly for a business process like sales.
2. The collection of these dimensional models *is* the data warehouse. Marts are optional, layered on top if you want them.

- **Strength:** fast time to value, easy for analysts to understand, query-friendly.
- **Weakness:** easier to end up with inconsistent definitions across processes if you are not careful (this is why "conformed dimensions" exist; more in Part 5).

### 3.3 The modern hybrid (what most teams actually do)
Take the best of both:

```
Sources
   │
   ▼
Centralized database layer (3NF, integrated)   ← Inmon's strength: integration, single truth
   │
   ▼
Dimensional data warehouse (facts + dimensions) ← Kimball's strength: speed and usability
   │
   ▼
Data marts (per department / use case, optional)
```

So: **normalize to integrate, dimensionalize to serve, mart to focus.**

### Quick comparison

| | Inmon | Kimball | Modern hybrid |
|---|---|---|---|
| Direction | Top-down | Bottom-up | Layered |
| Core model | 3NF EDW | Star schemas | 3NF layer then dimensional |
| Marts | Required (built from EDW) | Optional | Optional, on top |
| Time to value | Slow | Fast | Medium |
| Best for | Big enterprises needing strict consistency | Quick analytics wins | Most real projects |

---

## 4. A first look at dimensional modeling

I'll go deep in Part 5. For now, just the vocabulary so the hands-on later makes sense.

- **Fact table** = the **numbers** (measures). Quantity sold, unit price, total amount. Many rows, mostly numeric.
- **Dimension table** = the **context** (the who, what, where, when). Customer, product, region, date. Fewer rows, descriptive columns.
- **Star schema:** one fact table in the middle, dimension tables around it, each joined directly to the fact. Looks like a star.
- **Snowflake schema:** same idea, but dimensions are further normalized into sub-dimensions (e.g., product → category → department). Looks like a snowflake. Less redundancy, more joins.

### The SCD teaser (Slowly Changing Dimensions)
Dimensions change over time: a customer moves city, a product changes category. The question you must always ask the business is:

> **"How do you want to record changes?"**

- Do you only care about the **latest** value (overwrite)? That is **Type 1**.
- Do you need to keep **history** (add a new row, mark old as inactive)? That is **Type 2**.

Between Type 1 and Type 2 you cover roughly **99% of real-world cases**. There are other types (0, 3, and more); we'll see them in Part 5.

---

## 5. Database vs Data Warehouse

Same word "data" but different jobs. Memorize this table.

| | Database (OLTP) | Data Warehouse (OLAP) |
|---|---|---|
| Goal | Run daily operations | Analysis and decision-making |
| Data | Current, detailed | Historical, integrated, often summarized |
| Operations | Many small reads/writes | Few huge reads (aggregations) |
| Users | Applications, customers | Analysts, BI tools, data scientists |
| Design | Normalized | Dimensional / denormalized |
| Updates | Constantly changing | Loaded in batches (or streams), mostly append |

---

## 6. The data warehousing process

A data warehouse is not a product you buy; it's a **process**. In plain words:

> **Data warehousing = collecting data from many sources, cleaning and transforming it, storing it in a model built for analysis, and serving it to the business.**

Steps in the process:
1. Identify sources (databases, APIs, files, streams).
2. Extract data.
3. Clean, validate, transform and integrate it.
4. Load it into the warehouse (modeled for analytics).
5. Serve it to BI/analytics/ML.
6. Maintain it: schedule, monitor, fix, evolve.

### Why can't this be fully automated?
People hope "AI will just do it". It can't be fully automated, because:
- Every business has different rules ("what counts as an active customer?").
- Sources are messy in unique ways.
- Someone must decide the **grain**, the **keys**, the **SCD strategy** and the **business logic**.
- Those are *decisions*, not mechanical steps. Tools help; the thinking stays with you.

---

## 7. ETL, staging and core

### 7.1 ETL
**E**xtract, **T**ransform, **L**oad:
- **Extract:** pull data from the source.
- **Transform:** clean and reshape (remove nulls, fix types, apply business rules).
- **Load:** put it in the target warehouse.

(You know ELT from the lakehouse world: load first, transform inside the warehouse. Same ideas, different order. With Spark/Databricks you mostly do ELT.)

### 7.2 Two warehouse layers: staging and core

| Layer | Also called | What lives there |
|---|---|---|
| **Staging** | Raw layer | A copy of source data, as-is. No business logic. |
| **Core** | Curated layer | Cleaned, transformed, modeled data ready for the business. |

Think: **staging ≈ bronze**, **core ≈ silver/gold** from the medallion idea in Part 2. Same philosophy, older vocabulary.

Between staging and core sits the **transformation step**. In the hands-on below, it's a **view**: it reads from staging, applies cleaning, and feeds core.

```
Source DB ──extract──▶ Staging (raw) ──transform (view)──▶ Core (curated) ──▶ Data marts / BI
```

### 7.3 Data marts (quick recap)
A mart is a focused slice of the warehouse for one team (sales, finance, marketing). It reads from core. It keeps queries simpler and access controlled.

---

## 8. Incremental loading and CDC

### 8.1 Full load vs incremental load
- **Full load:** reload everything every run. Simple, but wasteful at scale.
- **Incremental load:** load **only what is new or changed** since the last run. Efficient, but you need a way to know "what is new".

### 8.2 CDC (Change Data Capture)
CDC = the technique of identifying which records changed since last time. Several ways exist; the simple one used here is a **max-date predicate**:

> Find the **latest date already in the core table**, and pull from the source only rows with a **date greater than that**.

For example, if the latest order date in core is `2024-02-10`, then today's extract is:
```sql
SELECT * FROM source.orders WHERE order_date > '2024-02-10'
```

(Real systems also use log-based CDC, change tracking columns, or watermark tables. Same idea; different mechanism.)

### 8.3 Truncate the staging table each run
Because staging should hold **only the current increment**, you **wipe and refill staging every run**:
- Staging = temporary landing zone for this batch.
- Core = permanent, **never wiped**; it only grows by appending (or merging).

### 8.4 Transient vs persistent staging
- **Transient staging:** truncated every run. Holds only the latest increment. Saves storage. Use this when the source can always be re-read.
- **Persistent staging:** keeps all history of raw loads. Costs more storage, but lets you replay/reprocess without going back to the source. Use this when the source is unreliable, can purge data, or audit/replay matters.

> **Tie-in:** This is the same trade-off as keeping a bronze table append-only (persistent) vs overwriting it each run (transient).

---

## 9. Hands-on: building it in Databricks (Spark SQL)

### 9.1 Setup (Databricks Community/Free Edition)
1. Create an account and sign in to the workspace.
2. Create a **compute cluster** (wait until it's running).
3. Understand the object hierarchy: **Catalog → Schema (database) → Table/View**. Here we work in the default catalog, and `CREATE DATABASE` creates a schema.
4. Open a **notebook**, set the language to SQL, attach it to the cluster.

### 9.2 Create the source
```sql
CREATE DATABASE sales;                 -- acts as our "source system"
-- create table sales.orders and insert 10 rows
-- (columns: order id, customer, product, quantity, unit price, order date ...)
```
This `orders` table is what the warehouse will pull from.

### 9.3 Create the warehouse database
```sql
CREATE DATABASE sales_data_warehouse;
```

### 9.4 Initial (first) load into staging
```sql
CREATE TABLE sales_data_warehouse.staging_sales AS
SELECT * FROM sales.orders;
```
First run, so we take everything.

### 9.5 Transformation as a view
```sql
CREATE VIEW sales_data_warehouse.trans_sales AS
SELECT *
FROM sales_data_warehouse.staging_sales
WHERE quantity IS NOT NULL;
```
Here the "transformation" is a simple cleaning rule: drop rows with null quantity. You can put any logic here, for example `quantity * 10 AS quantity` to show a calculated change. A **view** is perfect: no extra storage, always reflects whatever is in staging.

### 9.6 Load core
```sql
CREATE TABLE sales_data_warehouse.core_sales AS
SELECT * FROM sales_data_warehouse.trans_sales;
```
Now core holds the cleaned first batch (10 rows minus any dropped by the filter).

### 9.7 Simulate new data and run the incremental load
Insert 5 new rows into `sales.orders` with dates after the previous max (the max date in core is `2024-02-10`). Then:

```sql
-- 1. Refresh staging with ONLY the new rows (transient staging)
CREATE OR REPLACE TABLE sales_data_warehouse.staging_sales AS
SELECT * FROM sales.orders
WHERE order_date > '2024-02-10';

-- 2. Append the transformed increment to core
INSERT INTO sales_data_warehouse.core_sales
SELECT * FROM sales_data_warehouse.trans_sales;
```

Check: staging now has 5 rows; core has the earlier rows plus the 5 new ones.

### 9.8 The key rule to remember
- **`CREATE OR REPLACE` on staging:** correct, because staging is disposable.
- **`CREATE OR REPLACE` on core:** **wrong**, it would wipe your history. Core only gets `INSERT` (or `MERGE`, which you'll see in Part 5).

### 9.9 Making it production-ready
What we typed manually becomes automated:
- Parameterize the "max date" (query it from core instead of hard-coding).
- Schedule the notebook as a job.
- Add monitoring and error handling.

> **Tie-in:** In ADF terms, the staging load is your Copy Activity with a watermark; core load is the data flow or notebook activity; the job schedule is your trigger.

---

## 10. Homework / practice
1. Re-create the whole flow yourself without looking: source → staging → view → core.
2. Add a second transformation in the view (calculation + filter) and verify core.
3. Insert another batch of new rows and run the incremental load again; confirm staging shows only the new rows and core only grows.
4. Replace the hard-coded date with `(SELECT MAX(order_date) FROM sales_data_warehouse.core_sales)`.
5. Decide for your own project: transient or persistent staging, and why?

---

## 11. Quick-recall Q&A

**Q1. Two reasons we model data?**
Communication between data (relationships and a shared map), and reducing storage cost and redundancy.

**Q2. OLTP vs OLAP modeling in one line each?**
OLTP: normalized, write-optimized, run the business. OLAP: dimensional, read-optimized, analyze the business.

**Q3. Inmon in one sentence?**
Top-down: central 3NF enterprise warehouse first, then departmental marts.

**Q4. Kimball in one sentence?**
Bottom-up: build star-schema dimensional models per business process; the set of them is the warehouse.

**Q5. What is the modern hybrid?**
3NF integrated layer, then a dimensional warehouse, then optional marts.

**Q6. Fact vs dimension?**
Fact = numbers/measures. Dimension = descriptive context.

**Q7. Star vs snowflake?**
Star: dimensions directly joined to the fact (denormalized). Snowflake: dimensions normalized into sub-tables (more joins, less redundancy).

**Q8. What question decides the SCD type?**
"How do you want to record changes?" Overwrite = Type 1; keep history = Type 2. Together they cover about 99% of cases.

**Q9. Database vs data warehouse?**
Database: operations, current data, many small transactions. Warehouse: analytics, historical integrated data, big reads.

**Q10. Why can't data warehousing be fully automated?**
Business rules, messy sources and design decisions (grain, keys, SCD) need human judgment.

**Q11. Staging vs core?**
Staging: raw copy, temporary. Core: cleaned, modeled, permanent.

**Q12. What is CDC and the simplest way to do it?**
Identifying changed/new records. Simplest: filter the source for dates greater than the max date already in core.

**Q13. Why truncate/replace staging every run but never core?**
Staging only holds the current increment; core holds all history.

**Q14. Transient vs persistent staging?**
Transient: wiped each run, cheap. Persistent: keeps all raw history for replay/audit, costs more.

**Q15. Why is the transformation a view here?**
No extra storage, always reflects current staging, and it keeps logic separate from storage.

---

## 12. Where we go next

So far you've seen the *shape* of the warehouse and *how data flows into it*. But I've been waving at words like "normalization", "keys" and "relationships". In **Part 4**, we slow down and build modeling from the ground up: requirements gathering, conceptual / logical / physical layers, ER diagrams, data types, keys, cardinality, many-to-many bridge tables, and 1NF/2NF/3NF/BCNF.

Say **"next"** when you're ready for Part 4.
