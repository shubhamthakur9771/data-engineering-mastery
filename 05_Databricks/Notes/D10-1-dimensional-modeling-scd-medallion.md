# D10.1 — Dimensional Modeling, SCD, and Medallion Modeling Patterns

**Module:** D10 — Data Modeling, Sharing & Federation
**Exam mapping:** Professional → "Data Modeling" (6%)
**Prerequisite knowledge assumed:** PySpark (done), Azure Data Factory (done) — ADF's role here is purely as an upstream orchestrator; the modeling concepts below are platform-agnostic data warehousing theory applied to a Databricks/Delta Lake lakehouse.

---

## 1. Dimensional modeling basics — what and why

**Dimensional modeling** is a technique for structuring data specifically for **analytics and reporting** (as opposed to OLTP systems, which are structured for fast, safe transactional writes). It was formalized by Ralph Kimball in the 1990s and remains the mental model behind almost every BI tool, semantic layer, and — directly relevant here — the **gold layer of a medallion lakehouse**.

**Why it matters in a lakehouse:** raw source systems (an e-commerce app's Postgres database, a CRM's API) are normalized for transactional integrity — data spread across many narrow tables to avoid update anomalies. That shape is terrible for a BI analyst asking "total revenue by region by month" — it requires many joins and is slow and confusing to query. Dimensional modeling re-shapes the data into a small number of wide, purpose-built tables optimized for **exactly the questions the business asks**, at the cost of some redundancy (which is fine — storage is cheap, analyst time and query latency are not).

### 1.1 Fact tables
A **fact table** stores **measurements/events** about a business process — the "what happened, how much." Rows are typically:
- Numeric, additive **measures** (`order_amount`, `quantity_sold`, `bytes_transferred`)
- **Foreign keys** pointing to dimension tables (`customer_key`, `product_key`, `date_key`, `store_key`)
- Grain: the single most important design decision — "what does one row represent?" e.g. *one row per order line item* (a very fine grain), not *one row per order* (coarser) — the finer the grain, the more flexible the table is for future unanticipated questions, at the cost of row count.

Types of facts (know these for the exam):
- **Additive facts** — can be summed across any dimension (`order_amount`). Most common.
- **Semi-additive facts** — can be summed across some dimensions but not others; classic example is an **account balance** — summable across accounts, but summing across *time* (days) gives a meaningless number (you'd average or take the last value instead).
- **Non-additive facts** — can never be summed, e.g. a `unit_price` or a `ratio`/`percentage` — must be recalculated from underlying additive facts instead.
- **Factless fact tables** — no measures at all, just a set of foreign keys recording that an *event* happened (e.g., a table of `student_key, course_key, enrollment_date_key` recording enrollments — the "measure" is simply the existence of the row, counted via `COUNT(*)`).

### 1.2 Dimension tables
A **dimension table** stores the **descriptive context** around a fact — the "who, what, where, when" that facts are analyzed by. Dimensions are:
- Wide (many descriptive columns): `dim_customer` might have `customer_key, customer_id, full_name, email, city, state, country, segment, signup_date, ...`
- Relatively low row-count compared to facts (thousands/millions of customers vs. billions of order line items).
- The columns analysts **filter and group by** (`GROUP BY dim_date.month, dim_store.region`).

**Surrogate keys vs natural/business keys (critical exam concept):**
- The **natural/business key** is the identifier the source system uses (`customer_id = "CUST-00482"` from the CRM).
- The **surrogate key** is a Databricks/warehouse-generated key (often a simple monotonically increasing integer, or a hash), used as the dimension table's primary key and the fact table's foreign key.
- **Why bother with a surrogate key at all?** Two reasons, both exam-favorites: (1) it insulates the warehouse from source-system key changes/reuse/merges across multiple source systems with colliding natural keys, and (2) — the big one — it's what makes **SCD Type 2 possible at all** (see §2): the same natural key (`CUST-00482`) can have **multiple** surrogate-keyed rows in the dimension, one per historical version of that customer's attributes.

### 1.3 Star schema vs snowflake schema
- **Star schema**: one central fact table, directly joined to fully denormalized dimension tables (a dimension is not further split into sub-dimensions). Simple, fast to query (fewer joins), the default recommendation for a lakehouse gold layer and for BI tool semantic layers (Power BI, Tableau perform best against star schemas).
- **Snowflake schema**: dimensions are further normalized into sub-dimension tables (e.g., `dim_product` splits out into `dim_product → dim_category → dim_department`). Saves some storage, enforces referential integrity more granularly, but adds joins and complexity — generally **avoided** in a lakehouse gold layer where storage is cheap and query simplicity/speed matters more. Know it exists and why it's usually *not* chosen, for exam distractor questions.

### 1.4 Worked example — a simple star schema
**Business process:** retail order fulfillment.

```
                     dim_date
                        |
dim_customer ---- fact_order_line ---- dim_product
                        |
                    dim_store
```

`fact_order_line` (grain: one row per product per order):
| Column | Type | Notes |
|---|---|---|
| `order_line_key` | bigint | surrogate PK (optional but common) |
| `date_key` | int | FK → `dim_date` |
| `customer_key` | bigint | FK → `dim_customer` |
| `product_key` | bigint | FK → `dim_product` |
| `store_key` | int | FK → `dim_store` |
| `order_id` | string | degenerate dimension — see below |
| `quantity` | int | additive measure |
| `unit_price` | decimal | non-additive measure |
| `line_amount` | decimal | additive measure (`quantity * unit_price`) |

**Degenerate dimension** (another exam term): `order_id` lives directly in the fact table with no corresponding dimension table of its own, because it has no descriptive attributes beyond the ID itself — it's kept for traceability/grouping ("show all lines in order X") without the overhead of a near-empty dimension table.

`dim_customer` (grain: one row per customer *version* — see SCD2 below), `dim_product`, `dim_store`, `dim_date` are standard wide, denormalized dimension tables. `dim_date` deserves a special mention: it's almost always a **pre-built calendar table** (one row per day, columns like `day_of_week`, `is_weekend`, `fiscal_quarter`, `month_name`) generated once and reused across every fact table in the warehouse — never derived ad hoc from a `date` column at query time, since that makes fiscal-calendar logic (which rarely matches the plain calendar) reusable and consistent everywhere.

## 2. SCD Type 1 vs Type 2 — the single most-tested D10 concept

**SCD = Slowly Changing Dimension** — the pattern for handling the fact that dimension attributes (a customer's address, a product's category) *do* change over time, and you must decide **whether history matters**.

### 2.1 SCD Type 1 — overwrite (no history)
When a customer's `city` changes from "Pune" to "Hyderabad," you simply **`UPDATE`** the existing row in place. The old value is gone.

- **When to use:** the attribute change is a **correction** (fixing a typo, a data-entry error), or the business genuinely doesn't care about historical accuracy for that attribute (e.g., correcting a misspelled name).
- **Trade-off:** simple, small table, but **all historical facts now implicitly show the new value** — if you re-run last year's regional sales report today, a customer who moved regions will show up under their *current* region for *all* their historical orders, silently rewriting history. This is the #1 SCD1 gotcha to know for the exam.
- **Databricks implementation:** a plain `MERGE INTO` with `WHEN MATCHED THEN UPDATE SET *`.

```sql
MERGE INTO dim_customer AS target
USING staged_customer_updates AS source
ON target.customer_id = source.customer_id
WHEN MATCHED THEN UPDATE SET
  target.city = source.city,
  target.email = source.email
WHEN NOT MATCHED THEN INSERT (customer_id, city, email)
VALUES (source.customer_id, source.city, source.email);
```

### 2.2 SCD Type 2 — add a new versioned row (full history)
When a customer's `city` changes, you **`INSERT` a brand-new row** with a new surrogate key, and **close out** the old row by setting its end-date/expiry and flipping its "is current" flag to false.

Standard SCD2 dimension shape:
| `customer_key` (surrogate PK) | `customer_id` (natural key) | `city` | `effective_start_date` | `effective_end_date` | `is_current` |
|---|---|---|---|---|---|
| 1001 | CUST-00482 | Pune | 2022-01-01 | 2024-05-31 | false |
| 1042 | CUST-00482 | Hyderabad | 2024-06-01 | 9999-12-31 | true |

- **When to use:** the business needs **point-in-time accuracy** — "what region was this customer in *when they placed this order*" — sales territory changes, price history, employee org-chart changes, insurance policy attribute history, anything audited/regulated.
- **How facts join to it correctly:** at ETL time, the fact table's `customer_key` FK must be resolved to the **surrogate key that was current on the date of the fact event**, not simply "the latest row for that natural key." This is done by joining the incoming fact's business key + event date against the dimension's `effective_start_date`/`effective_end_date` range (`WHERE fact_date BETWEEN effective_start_date AND effective_end_date`), *not* a simple natural-key join. Forgetting this and joining facts to `is_current = true` only is one of the most common real-world (and exam) mistakes — it silently makes all historical facts point at the customer's *current* attributes, defeating the entire purpose of SCD2.
- **Trade-off:** perfectly preserves history, but the dimension table grows over time (one row per version, not per entity), and every downstream join must be date-range-aware.
- **Databricks implementation:** `MERGE INTO` with a `WHEN MATCHED AND <attribute changed> THEN UPDATE` (to close the old row) combined with a separate `INSERT` of the new version — Databricks Delta Lake's `MERGE` supports this in a single statement using a **staged/union'd source** that contains both the "close old row" and "insert new row" actions:

```sql
MERGE INTO dim_customer AS target
USING (
  SELECT customer_id, city, effective_start_date, effective_end_date, is_current, 'UPDATE' AS action
  FROM staged_scd2_changes
  UNION ALL
  SELECT customer_id, city, effective_start_date, effective_end_date, is_current, 'INSERT' AS action
  FROM staged_scd2_changes
) AS source
ON target.customer_id = source.customer_id AND target.is_current = true AND source.action = 'UPDATE'
WHEN MATCHED THEN UPDATE SET
  target.effective_end_date = source.effective_start_date,
  target.is_current = false
WHEN NOT MATCHED THEN INSERT (customer_id, city, effective_start_date, effective_end_date, is_current)
VALUES (source.customer_id, source.city, source.effective_start_date, source.effective_end_date, source.is_current);
```
(This is a simplified illustration of the common "two-pass MERGE" or "union of close+insert rows" SCD2 pattern — Databricks's official documentation and Delta Live Tables' **`APPLY CHANGES INTO`** command (see D10 pipelines context) automate this exact pattern declaratively, which is the production-grade way to implement SCD2 on Databricks rather than hand-rolling the MERGE.)

### 2.3 Other SCD types (know they exist, lightly tested)
- **SCD Type 3** — add a new column (`previous_city`) holding *only the immediately prior* value, not full history. Rare in practice; useful only when you need exactly "current vs. one-prior" comparison.
- **SCD Type 4** — split into a "current" table and a separate historical/audit table.
- **SCD Type 6 (1+2+3 hybrid)** — combines overwrite, versioning, and a "current value" column on every historical row for convenience. Advanced/niche — know the name exists as a distractor option, not commonly implementation-tested.

### 2.4 SCD1 vs SCD2 decision framework (for the "explain trade-offs" practice target)
| Question | Points to SCD1 | Points to SCD2 |
|---|---|---|
| Does the business need to reproduce a historical report exactly as it looked at the time? | No | Yes |
| Is the attribute a correction of bad data, not a real business change? | Yes | No |
| Is the dimension very high-cardinality / high-churn (would explode row count)? | Yes | No (but consider SCD2 only on the specific volatile columns) |
| Is this a regulated/audited domain (finance, healthcare, insurance)? | Rarely | Almost always |
| Storage/complexity budget very tight? | Yes | No |

A real dimension often mixes both: `dim_customer.email` might be SCD1 (just fix it), while `dim_customer.sales_region` is SCD2 (history matters for territory-based commission/reporting) — this **mixed SCD** approach is common and exam-relevant.

## 3. Normalization vs denormalization in a lakehouse

- **Normalization** (3NF and beyond): minimizes redundancy by splitting data across many narrow, related tables, enforced via foreign keys — the OLTP/source-system shape. Optimizes for **write integrity**, not read speed.
- **Denormalization**: intentionally duplicates/flattens data into fewer, wider tables — the star-schema/gold-layer shape. Optimizes for **read speed and query simplicity**, at the cost of update complexity and some storage redundancy.

**In a medallion lakehouse, the level of normalization typically *decreases* as data moves through layers** (see §4) — bronze is closest to the normalized source shape; gold is fully denormalized, dimensional. This is the opposite of a traditional normalized OLTP database and is a deliberate, exam-relevant design choice: **a lakehouse's gold layer is optimized for read/BI performance, not write efficiency**, because writes happen in controlled batch/streaming ETL jobs, not from thousands of concurrent transactional users.

**Trade-offs to articulate (exam essay-style / scenario questions):**
| | Normalized | Denormalized |
|---|---|---|
| Query joins needed | Many | Few |
| Storage | Lower (less duplication) | Higher (duplication, but cheap on object storage) |
| Update anomalies risk | Low | Higher (must update duplicated values consistently — mitigated in a lakehouse by the fact that gold tables are *rebuilt/upserted by ETL*, not hand-edited) |
| Best for | OLTP, source systems, bronze layer | BI/reporting, gold layer, dashboards |

## 4. Medallion modeling patterns — how dimensional modeling fits the bronze/silver/gold layers

You already know the medallion architecture at a high level from earlier modules; this section is specifically about **how modeling technique changes per layer**:

- **Bronze** — raw, as-ingested, append-only, schema mirrors the source system (often still resembling the source's normalized OLTP shape, or raw semi-structured JSON/CSV). No dimensional modeling applied yet. Grain = whatever the source sends.
- **Silver** — cleaned, conformed, deduplicated, type-cast, business rules applied; often still fairly normalized / one table per source entity, but now trustworthy and joinable. This is typically **where SCD logic first gets applied** if you're tracking history early, though some designs defer SCD2 entirely to gold.
- **Gold** — fully dimensional: star schemas, fact and dimension tables, aggregates, one-big-table (OBT) marts for specific BI use cases. This is the layer BI tools connect to directly. SCD1/SCD2 dimension tables live here (or are finalized here if versioning started in silver).

**Common medallion + dimensional modeling patterns (name recognition for the exam):**
- **One Big Table (OBT):** a single, fully pre-joined, heavily denormalized gold table combining fact + all relevant dimension attributes into one wide table — trades storage for the *simplest possible* BI query (no joins at all). Popular for self-service BI tools and for very specific, high-traffic dashboards; the trade-off is duplication and less flexibility for ad hoc new questions compared to a proper star schema.
- **Conformed dimensions:** the same `dim_customer`/`dim_date` reused across *multiple* fact tables (orders, support tickets, marketing touches) rather than each fact table having its own copy — ensures "customer" means the same thing warehouse-wide, and is a core Kimball principle directly portable to a lakehouse's gold schema design.
- **Aggregate/summary gold tables:** pre-aggregated on top of the atomic-grain fact table (e.g., `fact_order_line` → `agg_daily_sales_by_region`) purely for dashboard performance — the atomic fact table remains the source of truth; aggregates are derived, disposable, and rebuildable.

## 5. Edge cases and gotchas (exam-relevant)

1. **Late-arriving dimension records:** a fact arrives referencing a `customer_key`/natural key that doesn't exist yet in the dimension (e.g., order arrives before the customer record syncs). Standard fix: insert a placeholder/"inferred member" dimension row with just the natural key and NULL/unknown attributes, later updated (SCD1-style) when the real dimension data arrives — never drop or fail the fact row for this reason alone in most designs.
2. **Late-arriving facts against an SCD2 dimension:** if a fact event's date falls *before* the current "current" dimension version's `effective_start_date`, a naive "join to `is_current = true`" gets the **wrong** historical version — reinforcing why date-range joins (§2.2) are mandatory, not just a nice-to-have.
3. **Unknown/NULL member handling:** dimension tables conventionally include a dedicated row for "Unknown" (e.g., `customer_key = -1`) so fact rows with missing/unresolvable foreign keys can still be inserted and reported on (`GROUP BY` won't silently drop them), rather than using a NULL foreign key which breaks standard inner joins.
4. **Fact table grain mismatches ("fan-out"):** joining a fact table at one grain (e.g., order-line level) to a dimension or another fact at a coarser or different grain (e.g., a monthly promotion table) without care can **duplicate rows and inflate sums** — always explicitly state and verify grain before joining two fact-like tables together.
5. **Surrogate key generation at scale in Spark:** naive `ROW_NUMBER()`/`monotonically_increasing_id()` surrogate key generation must account for **incremental loads** — a new batch of dimension rows must continue the existing key sequence, not restart from 1, or you'll silently collide/overwrite unrelated surrogate keys. Production patterns use a persisted "max key so far" watermark or Delta Lake's `IDENTITY` columns (`GENERATED ALWAYS AS IDENTITY`) specifically to solve this safely under concurrent/incremental writes.
6. **Choosing too coarse a grain "because it's simpler":** a fact table built at, say, daily-aggregate grain instead of atomic transaction grain **cannot answer questions you didn't anticipate** ("show me the 3 largest individual orders that day") — Kimball's classic guidance, "always build fact tables at the most atomic grain available," remains directly applicable and frequently tested.
7. **Semi-additive fact misuse:** summing an `account_balance` fact across a date range in a `SUM()` instead of taking a period-end/period-average snapshot is a classic modeling bug that produces numbers that look plausible but are meaningless — a favorite exam scenario question.
8. **SCD2 without an explicit `is_current` flag:** technically you *can* determine "current" purely from `effective_end_date = '9999-12-31'` (or NULL), but production dimension tables almost always carry both an explicit boolean flag *and* the date range, because the boolean makes "give me only current rows" queries trivially indexable/filterable without a magic-date comparison — good practice to know, not just theory.

## 6. Practice checklist for this subtopic

- [ ] Pick a business process you understand well (e.g., "food delivery orders," "gym class bookings") and design a star schema: one fact table with an explicit grain statement, at least 3 dimension tables, at least one degenerate dimension.
- [ ] For one dimension attribute in your design, decide and justify SCD1 vs SCD2 using the decision framework in §2.4.
- [ ] Write (on paper or in SQL/PySpark) the SCD2 dimension table shape with `effective_start_date`, `effective_end_date`, `is_current` for that attribute.
- [ ] Identify which of your tables would live in bronze, silver, and gold, and explain in one sentence each why.

---
*Next: D10.2 — Delta Sharing (open protocol, shares, recipients).*
