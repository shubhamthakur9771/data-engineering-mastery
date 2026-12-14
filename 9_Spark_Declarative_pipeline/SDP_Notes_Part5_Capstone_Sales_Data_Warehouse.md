# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 5 of 6: Capstone Project: A Sales Data Warehouse (Bronze, Silver, Gold)

> **Where we are:** You now know every building block. This part assembles them into one real-world style project: **a medallion architecture sales data warehouse** with an append flow, expectations, Auto CDC (type 1 and type 2), views as transient layers, a fact table, dimensions and a business view, and then **incremental validation** to prove the whole thing works.
>
> **A note on code style:** the original walkthrough was written with the older `dlt` API. Here everything is written in the newer `dp` style (`from pyspark import pipelines as dp`); where the old name differs, I mention it. Column names below are the ones used in the walkthrough (the project's DDL file itself isn't part of the uploaded material, so I describe the table shapes rather than reproducing the SQL).

---

## 1. The business scenario

You work for an organisation that needs a **sales data warehouse**. The company has footprints in two regions, **east** and **west**, and each sends its own sales data. You also have two dimension sources: **products** and **customers**.

### The architecture you'll build

```
SOURCES                BRONZE (staging)           SILVER (enriched)                      GOLD
sales_east  ─flow─┐
                  ├─► sales_stg ───────► sales_enriched_view ─► sales_enriched (type 1) ─┐
sales_west  ─flow─┘                              │                                        │
                                                  └─────────► fact_sales (type 1) ────────┤
products  ────────────► products_stg ───► products_enriched_view ─► products_enriched ──► dim_products (SCD2) ─┤
customers ────────────► customers_stg ──► customers_enriched_view ─► customers_enriched ─► dim_customers (SCD2) ┤
                                                                                           └─► business_sales (materialized view)
```

### The three big challenges (the "hints" to keep in mind)
1. **Two sales sources, one table:** use an **append flow** into an empty streaming table (bronze).
2. **Silver must not have duplicates and must absorb changes:** you can't just append. You need **upserts** (Auto CDC, type 1).
3. **Gold needs slowly changing dimensions** and a fact table, but a **streaming table can only read append-only sources**, and an upserted table changes. The solution: gold reads from **views** over silver, not from the silver tables. (Details in section 6.)

### Layer cheat definitions
- **Bronze:** raw ingestion/staging. Data as it arrives, with only basic quality rules.
- **Silver:** cleaned, transformed ("enriched") data, deduplicated through upserts.
- **Gold:** the dimensional model for the business: dimensions, fact table and business views.

---

## 2. Source setup

Using the SQL editor or a notebook (see Part 2), in the `source` schema of your catalog create four tables:

| Table | Role |
|---|---|
| `sales_east` | Sales from the east region |
| `sales_west` | Sales from the west region. **The schema is exactly the same as east**, since both feed one table |
| `products` | Product dimension source (includes a `price` and a `last_updated` column) |
| `customers` | Customer dimension source (includes `customer_name`, `region` and `last_updated`) |

Columns used in the walkthrough:
- **Sales:** `sales_id`, `product_id`, `customer_id`, `quantity`, `amount`, `sale_timestamp`
- **Products:** `product_id`, `product_name`, `category`, `price`, `last_updated`
- **Customers:** `customer_id`, `customer_name`, `region`, `last_updated`

How the DDL file was used (follow the same discipline):
- Run it **statement by statement**, not all at once. The file contains both an **initial load** and an **incremental load** insert for each table.
- **Only run the initial loads now.** Incremental loads are kept aside (commented) for the **validation** step at the end, so you can prove incremental behaviour.
- Initial data: **five rows in east and five in west** (ten sales), plus the products and customers.
- Save your query in your project folder (the course saves it as a "data warehouse source" query).
- **Common mistake:** forgetting to select the catalog and schema in the SQL editor. If your tables don't show up in the catalog, check the selection at the top, then re-run.
- Any leftover `orders` table from earlier tutorials is ignored.

---

## 3. Pipeline folder layout and naming

Use the pipeline created earlier. Under the source code folder you'll now have:

```
transformations/
├── tutorial/          (old demo files: comment them out so they don't run)
├── bronze/
│   ├── ingestion_sales.py
│   ├── ingestion_products.py
│   └── ingestion_customers.py
├── silver/
│   ├── transform_sales.py
│   ├── transform_products.py
│   └── transform_customers.py
└── gold/
    ├── dim_products.py
    ├── dim_customers.py
    ├── fact_sales.py
    └── business_sales.py
```

Practices to copy:
- **One object (or one source) per file.** Earlier, an entire pipeline lived in one giant notebook. Now if sales ingestion needs a change you open `ingestion_sales.py`; for silver you go to the silver folder. That's a major usability win.
- **Folders per layer** (`bronze`, `silver`, `gold`).
- **Naming conventions:** `*_stg` for staging, `*_enriched` for silver, `dim_*` and `fact_*` for gold, `*_view` for views.
- **Comment out old demo code** (select all then `Ctrl + /`; do the same later to restore it). Everything in the source folder runs when you run the pipeline, so unrelated files must be commented out.
- Each file begins with `from pyspark import pipelines as dp` (and `from pyspark.sql.functions import *` where you use Spark functions).

---

## 4. Bronze: ingestion

### 4.1 Sales: append flow + expectations (`ingestion_sales.py`)

The recommended approach is *not* two streaming tables plus a union. It's an **empty streaming table** with **two append flows** (Part 4). The expectation on the target is passed inside the table definition.

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

sales_rules = {
    "rule1": "sales_id IS NOT NULL"
}

# Empty streaming table, with expectations defined inside it (drop bad rows)
dp.create_streaming_table(
    name = "sales_stg",
    expect_all_or_drop = sales_rules
)

# East sales flow
@dp.append_flow(target = "sales_stg")
def east_sales():
    df = spark.readStream.table("sdp_catalog.source.sales_east")
    return df

# West sales flow
@dp.append_flow(target = "sales_stg")
def west_sales():
    df = spark.readStream.table("sdp_catalog.source.sales_west")
    return df
```
(The first draft called the target `append_sales` and was renamed `sales_stg` to follow the staging convention.)

Dry run: one node `sales_stg` receiving two flows.

### 4.2 Products (`ingestion_products.py`)
A plain streaming table with expectations (the decorator goes above the function):
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

products_rules = {
    "rule1": "product_id IS NOT NULL",
    "rule2": "price >= 0"          # a negative price makes no sense
}

@dp.table(name = "products_stg")
@dp.expect_all_or_drop(products_rules)
def products_stg():
    df = spark.readStream.table("sdp_catalog.source.products")
    return df
```
**Heads-up on the read call:** in the walkthrough the products (and customers) staging functions were written with a plain batch `spark.read.table(...)`. In the old API that quietly makes a *materialized view* (read = batch), while `readStream` makes a *streaming table*. Because silver then reads these with `readStream`, and bronze is meant to be incremental, these notes use `readStream` so the staging objects are real streaming tables. If you copy the batch-read version, expect a different object type and different refresh behaviour (Part 3).

### 4.3 Customers (`ingestion_customers.py`)
Clone the products file and adjust:
```python
customers_rules = {
    "rule1": "customer_id IS NOT NULL",
    "rule2": "customer_name IS NOT NULL"
}

@dp.table(name = "customers_stg")
@dp.expect_all_or_drop(customers_rules)
def customers_stg():
    df = spark.readStream.table("sdp_catalog.source.customers")
    return df
```
(An earlier idea was to make `region` a rule too; the final version uses customer id and customer name.)

### 4.4 What the bronze graph shows
Three objects: `sales_stg`, `products_stg`, `customers_stg`. In each node's **expectations** tab: two expectations for customers, two for products, one for sales, all tracked automatically.

**Bronze is done:** raw data staged, with quality gates, all incremental.

---

## 5. Silver: enrich and upsert (type 1 via Auto CDC)

### 5.1 Why silver uses Auto CDC
Silver data is *transformed* data, so you can't just append: you'd get duplicates and no way to absorb changes. So silver tables are **upserted tables**, which is exactly **SCD type 1** behaviour. (Upsert tables and "type 1" are the same thing; type 1 isn't only for dimensions.)

### 5.2 Why add a view in front of each silver table?
Two reasons from the walkthrough:
1. **A place for transformations.** Auto CDC copies data; transformations belong in a streaming **view** in front of it.
2. **The gold layer needs a streaming-friendly source.** The silver *table* gets updated over time, and streaming tables can't use a changing source (they'd not capture the changes). The **view** only emits *new* data, so gold dimensions and facts read from the view instead.

Using one view for both jobs (feeding the silver table *and* feeding gold) keeps the lineage clean, and the transformations apply identically on both paths.

> You *can* point Auto CDC directly at the bronze table when no transformation is needed (the first draft did exactly this and it worked). Adding the view is a personal and design choice that pays off as soon as you need transformations.

### 5.3 Sales (`transform_sales.py`)
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# 1) Streaming view with the transformation (also the source for gold)
@dp.temporary_view(name = "sales_enriched_view")
def sales_enriched_view():
    df = spark.readStream.table("sales_stg")
    df = df.withColumn("total_amount", col("quantity") * col("amount"))   # new calculated column
    return df

# 2) Empty target streaming table
dp.create_streaming_table("sales_enriched")

# 3) Upsert (SCD type 1) from the view into the silver table
dp.create_auto_cdc_flow(
    target = "sales_enriched",
    source = "sales_enriched_view",
    keys = ["sales_id"],
    sequence_by = col("sale_timestamp"),
    stored_as_scd_type = 1
)
```
- Facts are "literally the facts", so you don't change them much; the transformation is a light derived column (`total_amount = quantity * amount`).
- Key = `sales_id`. Sequence = `sale_timestamp`.
- A real-life hiccup: the code editor's AI suggestion once wrote a non-existent column (`unit_price`) and broke the pipeline. The fix was the real column names (`quantity` and `amount`). Always verify what autocomplete inserts.

### 5.4 Products (`transform_products.py`)
Copy the sales file and change names; the transformation is a **type cast**, a very common silver task:
```python
@dp.temporary_view(name = "products_enriched_view")
def products_enriched_view():
    df = spark.readStream.table("products_stg")
    df = df.withColumn("price", col("price").cast("integer"))   # or IntegerType() if imported
    return df

dp.create_streaming_table("products_enriched")

dp.create_auto_cdc_flow(
    target = "products_enriched",
    source = "products_enriched_view",
    keys = ["product_id"],
    sequence_by = col("last_updated"),
    stored_as_scd_type = 1
)
```
A typo like `products_id` instead of `product_id` produces a "column not found" error; fix and dry run again. (Casting with `.cast("integer")` or with `IntegerType()` after importing it are two ways to do the same thing.)

### 5.5 Customers (`transform_customers.py`)
Transformation: **customer name to upper case**.
```python
@dp.temporary_view(name = "customers_enriched_view")
def customers_enriched_view():
    df = spark.readStream.table("customers_stg")
    df = df.withColumn("customer_name", upper(col("customer_name")))
    return df

dp.create_streaming_table("customers_enriched")

dp.create_auto_cdc_flow(
    target = "customers_enriched",
    source = "customers_enriched_view",
    keys = ["customer_id"],
    sequence_by = col("last_updated"),
    stored_as_scd_type = 1
)
```

### 5.6 Silver lineage
Bronze streaming table → streaming view → silver streaming table, ×3. Notice how the same view will also feed gold.

**The rule to remember:** *each silver table is fed by a view; gold reads the views.*

---

## 6. Gold: dimensional model and business view

### 6.1 Dimensions with SCD type 2

**Dimension tables use type 2** (history), as that's what is in demand in real warehouses. Create `dim_products` and `dim_customers`.

`gold/dim_products.py`:
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Empty target
dp.create_streaming_table("dim_products")

# Auto CDC flow, source is the VIEW, not the enriched table
dp.create_auto_cdc_flow(
    target = "dim_products",
    source = "products_enriched_view",
    keys = ["product_id"],
    sequence_by = col("last_updated"),
    stored_as_scd_type = 2
)
```
`gold/dim_customers.py` (clone and rename):
```python
dp.create_streaming_table("dim_customers")

dp.create_auto_cdc_flow(
    target = "dim_customers",
    source = "customers_enriched_view",
    keys = ["customer_id"],
    sequence_by = col("last_updated"),
    stored_as_scd_type = 2
)
```
Key points:
- **Source = the enriched view, not the enriched table.** The table can be updated; a streaming target needs an append-only source. The view only delivers new data.
- **Track every column's history** (the default). You could restrict which columns create new versions, but we want everything tracked.
- The two special columns for type 2 (start and end) are created automatically.
- Errors you may hit while building (all real ones from the walkthrough):
  - copy-pasting a dimension file and **forgetting to rename the target** → *"found duplicate table"* (two files defining the same `dim_products`),
  - **forgetting the `keys`** argument,
  - a typo in the sequencing column (`last_updates` instead of `last_updated`) → error saying merge needs sequencing information.
- **Clone-and-rename is fine.** After cloning, rename the *target name, source view, key and sequence column*. A forgotten rename is the commonest bug.

### 6.2 Fact table: upsert, not history
Facts don't change history, so the fact table is a **type 1 upserted table** (`fact_sales.py`):
```python
dp.create_streaming_table("fact_sales")

dp.create_auto_cdc_flow(
    target = "fact_sales",
    source = "sales_enriched_view",
    keys = ["sales_id"],
    sequence_by = col("sale_timestamp"),
    stored_as_scd_type = 1
)
```
- Source is again the **view**.
- In a fact table you'd normally join to dimensions to bring in surrogate keys; here the ids already exist, so that step isn't needed.
- (Practical slip in the walkthrough: when cloning the dimension file for the fact table, the *original* dimension file got overwritten and then had to be restored from the copy. Rename before you edit, or you end up with "duplicate table" errors.)

### 6.3 The business view (materialized view)
**Requirement (business question):** *In which region do we get the most sales, and for which product category?* So: **region → category → total sales**.

Region lives in the customer dimension, category lives in the product dimension, the amounts live in the fact. So join all three.

`gold/business_sales.py`:
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.materialized_view(name = "business_sales")
def business_sales():
    df_fact      = spark.read.table("fact_sales")
    df_customers = spark.read.table("dim_customers")
    df_products  = spark.read.table("dim_products")

    df_join = (
        df_fact
        .join(df_customers, "customer_id", "inner")
        .join(df_products,  "product_id",  "inner")
    )

    df_prune = df_join.select("region", "category", "total_amount")

    df_agg = (
        df_prune
        .groupBy("region", "category")
        .agg(sum("total_amount").alias("total_sales"))
    )
    return df_agg
```
How it was built, step by step (good habit): write the join, **dry run to check the schema/columns**, then add the aggregation.

Why a **materialized view** and not a streaming view/table?
- A business aggregate needs **all** the data sitting in the fact and dimension tables.
- A streaming object only handles new increments, so the totals would be wrong.
- MV = batch, incremental when possible, and the answer is always correct.

Lesson from a real error: **import `sum`** (via `from pyspark.sql.functions import *` or explicitly). Without it the aggregation fails with an odd "unsupported operand" message; the **Diagnose error** button pointed to the missing import.

> **Heads-up (extra, not covered in the course):** type 2 dimensions keep expired versions too. A join to a dimension without filtering to the *current* rows (end column is null) can count a fact against several versions of the same key. For production, think about filtering to current rows or joining on the version valid at sale time.

---

## 7. Running the pipeline

Check what will run: the three folders (`bronze`, `silver`, `gold`), with the old `tutorial` folder commented out. Everything in them runs when you press **Run pipeline**.

- You can flip the graph between **horizontal and vertical** (more options in the graph toolbar). Horizontal reads naturally for lineage.
- The **lineage is created automatically** from reads, as always. It's a complex DAG now, and nobody drew it.
- Watch the nodes turn green layer by layer: bronze → silver → gold → business view. "All green in one go" is the goal.

---

## 8. Incremental validation (the proof)

The whole point: prove that **only new data** is processed, silver upserts correctly, the dimension keeps history, and the business view updates.

### 8.1 Insert incremental data
From the saved source query, run only the **incremental load** statements:
- **2 new rows in east** and **2 new rows in west** (previously 5 + 5 = 10, so 14 total).
- **Changes for two records** that exist in the dimension sources (the walkthrough changed two keys, referred to as 203 and 208) to test the **SCD type 2** history.

### 8.2 Re-run and read the metrics

| Dataset | What to expect / what was seen |
|---|---|
| `sales_stg` | The first run wrote **10** records. This run wrote only **4** (2 east + 2 west) |
| `customers_stg` | Only the **2 new/changed** rows |
| Silver tables | Show **upserted** records (not "written"): for example **2** upserted in customers enriched |
| `dim_customers`, `dim_products` | Show **upserted** counts too (the walkthrough showed **4**, which makes sense for SCD2: each change expires an old row and inserts a new one) |
| `fact_sales` | An upserted fact table |
| `business_sales` | A materialized view, so it **reprocesses/outputs the full data** and ends up with all the current totals |

This is the whole Part 3 theory in action: **streaming tables process only new rows; materialized views output everything.**

### 8.3 Inspect the results
Query the dimension:
```sql
SELECT * FROM <catalog>.<pipeline_schema>.dim_products;
```
- A changed key now appears **twice**:
  - the **older** version has a start date and an **end date filled in** (when it was replaced),
  - the **newer** version has a later start date and **end = NULL** (it's current).
- You wrote none of that logic. No merge, no expiry flags, no history columns.

Query the business view:
```sql
SELECT * FROM <catalog>.<pipeline_schema>.business_sales;
```
You get **total sales per region and category** (the east, central and west regions with categories such as furniture, and so on).

**Result:** one solution that mixes **streaming and batch**, all **incremental**, with quality checks, history and lineage.

---

## 9. Design principles from the project (memorise these)

1. **One flow of data per layer, one file per object, one folder per layer.**
2. **Append flows for multi-source ingestion** (bronze). Don't create a table per source and union later.
3. **Expectations at the edge** (bronze): rules in the `create_streaming_table` definition for empty tables; decorator for function-based tables.
4. **Upsert (Auto CDC type 1) for silver.**
5. **A streaming view in front of every silver table** so that transformations are applied once and so gold has an append-only source.
6. **Gold dimensions = Auto CDC type 2 reading the silver *view*; facts = type 1 reading the silver *view*.**
7. **Business aggregates = materialized views** (they need all the data).
8. **Dry run before run; read the errors; use Diagnose error; verify AI suggestions.**
9. **Comment out files you don't want to run** (everything in the source folder executes).
10. **Test incrementally**: add a small batch of new and changed rows and read the "written / upserted" metrics.

## 10. Part 5 revision checklist

1. Why is the bronze sales table an empty streaming table with two append flows?
2. Where are the expectations in the sales ingestion, and where are they in the products ingestion? Why the difference?
3. Why does silver use Auto CDC type 1 rather than append?
4. Why does every silver table have a streaming view in front of it?
5. Why do gold dimensions read the **view** and not the silver table?
6. Why type 2 for dimensions but type 1 for the fact table?
7. Why is the business view a materialized view?
8. What do the metrics "written" vs "upserted" tell you?
9. How do you recognise a type 2 history in the dimension table?
10. Name three real build mistakes from this project and how each was fixed.

**Next up: Part 6** covers operating it in the real world: monitoring, development vs production mode, notifications, settings in JSON/YAML, configuration, scheduling, jobs, deployment with asset bundles, plus the final cheat sheet and interview questions.
