# Delta Lake & Delta Live Tables: Revision Notes
## Part 4 of 4: Delta Live Tables (DLT) End to End + Interview Cheat Sheet

> **Where we are:** Parts 1–3 covered Delta Lake fundamentals, internals, optimisation, schema handling, MERGE, CDF, UniForm and structured streaming. Part 4 puts it together with **Delta Live Tables**, which is built **on top of Delta Lake and Spark structured streaming**, so if streaming (Part 3 §17–18) isn't clear, revisit that first.

---

## 1. What is Delta Live Tables?

**DLT is a declarative ETL framework.** It isn't "tables" in the usual sense; it's a *framework* that, in the end, produces Delta tables.

- **Declarative** = you only **declare *what* you want** (the transformations, tables, views) and Databricks takes care of **how**: orchestration, cluster management, monitoring, data quality, error handling, retries, and the data flow between steps. If you can remember just one thing about the word "declarative", it's that: *you define the tasks; you don't implement or maintain them.*
- DLT is **built on top of Delta Lake**, so everything you learned (log, versions, etc.) applies underneath.
- DLT supports **Python and SQL**. These notes use **Python** (easier to follow; performance is the same with SQL).

### 1.1 Why not just use Workflows?

| | **Databricks Workflows** | **Delta Live Tables** |
|---|---|---|
| Style | You build the pipeline **manually** and orchestrate activities yourself | **Declarative**: you declare, Databricks builds the flow |
| Scope | Broader orchestration tool | A pipeline defined within a notebook/source code |
| Relationship | Not an alternative: you can **orchestrate DLT pipelines inside Workflows** | |

Neither replaces the other.

### 1.2 DLT vs plain Spark Structured Streaming

The streaming concepts are the same, but with DLT these are **automated**:
- **Data-flow orchestration** (you don't draw the DAG; DLT infers it)
- **Data quality checks** (expectations: like constraints)
- **Error handling and failure recovery**
- **CI/CD / version control** support
- And you **don't manage a checkpoint location or schema location** for streaming tables. Compared with Part 3, where you had to supply `checkpointLocation`, DLT handles it all.

### 1.3 Standout features (why DLT is so popular)
- Simple pipelines with automatic flow/graph creation
- **Slowly changing dimensions** via a single API (`apply_changes`): the biggest "wow"
- **Append flow** to combine data incrementally
- **Expectations** for data quality
- Automatic incremental reading with streaming tables

---

## 2. The three building blocks (objects) of DLT

| Object | What it is | Holds data? | Reads incrementally? | Icon in the pipeline graph |
|---|---|---|---|---|
| **Streaming table** | A table fed by a **streaming source** (Delta streaming table / streaming view / Auto Loader) | ✅ | ✅ Only new data each run | streaming symbol |
| **Materialized view** | A view that stores the **query and its pre-computed result**; refreshed on a schedule/each update | ✅ | ❌ Re-computes over **all** data each time | ⚡ lightning/thunderbolt |
| **View** | Just a **stored query/logic**; computed every time you select from it | ❌ (not stored; you can't see it as data in the schema) | ❌ (normal view re-queries everything); a **streaming view** reads incrementally | glasses/goggles |

Remember: *normal view* vs *streaming view*. A streaming view uses `read_stream`-style reading and so reads only new data.

> Everything in DLT is made from these three. There's nothing else.

---

## 3. Writing DLT code in Python

### 3.1 Basics
- Import the module: `import dlt` (not `from … import`).
- You create objects using **decorators** (`@dlt.table`, `@dlt.view`) placed **above a function that returns a DataFrame**. Decorators "wrap" your function; DLT does the rest behind the scenes.
- **Naming:** `@dlt.table(name="bronze_customers")`. If you don't pass `name`, DLT uses the **function name** as the table name. Either style works; pick one.
- Don't "run" the cell in a normal notebook cluster: **a DLT notebook is executed by a DLT pipeline** (see §5). Writing the cells and running them on an all-purpose cluster only shows "your code is fine / can't show output".

### 3.2 Reading the source: `readStream` vs `read`, and the `LIVE` keyword

- Reading from a table **outside** the pipeline: `spark.readStream.table("catalog.schema.table")` (streaming) or `spark.read.table(...)` (batch).
- Reading from another object **created inside the same pipeline**: use the keyword **`LIVE`**, e.g. `spark.read.table("LIVE.bronze_customers")` or `spark.readStream.table("LIVE.bronze_customers")`.
- The only difference between a **streaming table** and a **materialized view** in syntax: **`readStream` → streaming table; `read` → materialized view.** (Both use `@dlt.table`! Only the read call differs.)
- For a **view** use `@dlt.view`.

### 3.3 First pipeline (medallion-style example)

Source: a Delta table `raw_customers` (id, name, salary, email), created in a notebook (external Delta table with a few records).

```python
import dlt
from pyspark.sql.functions import *

# BRONZE: streaming table (no transformations in bronze)
@dlt.table(name="bronze_customers")
def bronze_customers():
    df = spark.readStream.table("dlt_catalog.raw.raw_customers")
    return df

# SILVER: normal view with a small transformation
@dlt.view
def silver_customers():
    df = spark.read.table("LIVE.bronze_customers")
    df = df.withColumn("flag", lit("new"))
    return df

# GOLD: materialized view with an aggregation
@dlt.table(name="gold_customers")
def gold_customers():
    df = spark.read.table("LIVE.silver_customers")
    return df.groupBy("id").agg(max("flag").alias("flag"))
```

Rules to remember:
- **Streaming table requires a streaming source** (a Delta table via `readStream`, a streaming table, a streaming view, or Auto Loader).
- You **cannot build a streaming table on top of a materialized view** (see §7).
- Bronze: no transformations. Silver: clean/enrich. Gold: aggregate.

---

## 4. Environment prerequisites for DLT labs

- Use **Unity Catalog** pipelines (the future; the legacy Hive metastore mode is old code). With Unity Catalog in preview at the time, DLT could only create **managed** tables (no external paths). (This may have changed; check the current docs.)
- You need a **source** table. Example: `dlt_catalog.raw.raw_customers` with columns `customer_id int, name string, salary int, email string`, stored as an external Delta table, with ~7 rows inserted. Create the catalog and schema first, use the full three-level name.
  - Common mistake: forgetting the catalog name creates the table in the *default* catalog (no external location → "failure to initialize" error).

---

## 5. Creating and running a DLT pipeline

Left menu → **Delta Live Tables** (or *Jobs & Pipelines*) → **Create pipeline**.

| Setting | What to choose |
|---|---|
| **Pipeline name** | e.g. `first_dlt` |
| **Product edition** | **Advanced** |
| **Pipeline mode** | **Triggered** (run on demand; *Continuous* keeps running) |
| **Source code** | Browse to the **notebook** with your DLT code |
| **Storage options** | **Unity Catalog** |
| **Catalog** | e.g. `dlt_catalog` |
| **Target schema** | Where the output objects land. Create a **new schema each time** (e.g. `schema_2`, `schema_3`) to keep experiments separate |
| **Compute** | **Fixed size**, **1 worker** (no enhanced autoscaling) |
| **Photon acceleration** | Optional. Photon is a C++-based engine in the runtime that makes jobs faster |
| **Worker type** | **Pick a small VM (e.g. DS3_v2) for worker and driver.** If you leave it empty/default it may choose a bigger VM that exhausts your quota |

### 5.1 The core quota gotcha (very common!)

Free/trial Azure accounts typically have **10 cores quota**. Each small node has 4 cores: DLT with 1 worker + 1 driver uses **8 cores**. Your all-purpose cluster uses 4 more → **12 > 10** → the pipeline fails with a **quota exceeded** error.

**Rule:** before running a DLT pipeline, **terminate (turn off) your all-purpose cluster**. After the pipeline, terminate the DLT compute before using the all-purpose cluster again. (With a pay-as-you-go account you can request a quota increase.)

### 5.2 Why a *job cluster*, not all-purpose?
DLT runs on its **own job compute**. You can't see DLT output by running its notebook on a normal all-purpose cluster. That's why the first run takes a while.

### 5.3 First run & timing
- Click **Start**. The first run goes through *Waiting for resources → Initializing → Setting up tables → Running* and **takes ~5–7 minutes** to create resources. Later runs are faster if the cluster stays on.
- Then DLT **automatically draws the flow (DAG)** for you: bronze (streaming table) → silver (view) → gold (materialized view), with the number of **records processed per object** shown. You never defined this flow; DLT created it from your code. 🙂

### 5.4 Development vs Production mode
- **Development:** the cluster **stays on** after the run so you can tweak code and re-run quickly (no 6–7 minute restart). Use this while building/debugging.
- **Production:** the cluster is **shut down** when the run completes.

### 5.5 Debugging in the notebook
While the dev pipeline compute is up, open your DLT notebook, click **Connect** and choose the **pipeline (job) compute** (it appears with a "Delta Live Tables" label). You can then:
- Click **Validate**: checks the whole pipeline for errors **without running it** (and shows the DAG). Errors show right on the graph.
- Then **Start** to run.

---

## 6. "Declarative" in action (and what happens behind the scenes)

### 6.1 Rename a table by just editing the name
Change `gold_customers` to `gold_agg_customers` in the code → **Validate → Start**. DLT renames it. No `ALTER TABLE`, no manual steps. The new name appears in the schema.

### 6.2 Remove a column by commenting it out
Comment out the transformation/column in code → run → the output table no longer has that column. No `DROP COLUMN`.

### 6.3 What's really happening (insider view)
It's not magic: look in the managed storage (the `metastore` container → catalog → schema ID → tables):
- When you "renamed" the table, DLT actually **created a NEW table** (new table ID folder) and **mapped the new object name to it**. The previous table is left as an unused/tombstoned one. Check Databricks' internal view of the schema and you'll see **three** table folders (bronze, old gold, new gold) even though the catalog shows just two names.
- Open the new table's `_delta_log`: the JSON transactions are exactly the ones you'd write by hand using Delta Lake code. DLT just does it for you. 

---

## 7. Streaming table rules & common failures (very important for interviews)

### 7.1 Experiment 1: view first, then a streaming table on top

Chain: **materialized view (bronze-ish) → streaming table (silver) → materialized view (gold)** (changing the order so a streaming table sits on a mat view).

- **First run: works fine** (everything is new: 7 records flow).
- **Second run (no changes): the streaming-table step FAILS.** Why did the first pass succeed and the second fail?

> **A streaming table must read from an *append-only* source.** A materialized view (and a normal view) is **not** append-only: each refresh re-queries and rewrites all records. So on the second run the streaming table sees the source "changed" and fails.

**Fixes:**
1. Make the first object a **streaming table**, *or*
2. Use a **streaming view** (`@dlt.view` + `spark.readStream`) as the first step. A streaming view only reads new data, so a streaming table can sit on top of it.

### 7.2 Experiment 2: streaming view → streaming table → …

After the fix: **first run** processes 7 records; **second run, with no new source data, the streaming steps process 0 records** (Delta's **exactly-once / idempotent** behaviour, same as Part 3 §18.1). But a **normal view or materialized view downstream still shows 7 records** because those always read **all** the data in the table, not just the new data.

### 7.3 Summary of read behaviour

| Object | Re-run with no new data |
|---|---|
| Streaming table / streaming view | reads **0** new records (incremental, exactly-once) |
| View / materialized view | re-reads **all** existing records |

This inefficiency in the "combine two sources" scenario is the reason for **append flow**.

---

## 8. Append flow (incrementally combine data)

### 8.1 The problem
Two source tables (`raw_customers` with 7 rows, `raw_customers_new` with 7 other rows), each with a **streaming table** (bronze). You want to **union** them in silver. If you do the union with a **materialized view**:
- First run: 7 + 7 = 14 records (fine).
- Run again with *no new data*: the bronze streaming tables read 0, but the **materialized view reads all 14 again** → wasteful (and, if appended, it would keep adding rows).

### 8.2 The fix: an **empty streaming table + append flows**
Instead of a materialized view that unions, create **one streaming table** and **append** each source into it incrementally:

```python
import dlt

# 1) Create an EMPTY streaming table (no decorator!)
dlt.create_streaming_table("silver_append_flow_table")

# 2) Append flows write into that target
@dlt.append_flow(target="silver_append_flow_table", name="flow_bronze_cust")
def append_bronze_cust():
    return spark.readStream.table("LIVE.bronze_customers")

@dlt.append_flow(target="silver_append_flow_table", name="flow_bronze_cust_new")
def append_bronze_cust_new():
    return spark.readStream.table("LIVE.bronze_customers_new")

# 3) Downstream gold as a STREAMING table too (so it stays incremental)
@dlt.table(name="gold_customers")
def gold_customers():
    return spark.readStream.table("LIVE.silver_append_flow_table")
```

Details/gotchas:
- `create_streaming_table` and `apply_changes` are called as **plain functions: no `@dlt.` decorator on them** (adding `@` causes an error).
- **Each append flow must have a unique name/function name.** If you duplicate a cell and forget to rename, you get *"cannot have multiple queries named …; additional queries on that table must be named"*. Rename the function/`name` for each.
- The function's variable names inside don't matter; what's appended is what the function returns, into the **target** you specified.
- Under the hood decorators take your function as input and wrap it (no need to know the internals).
- Make **gold a streaming table** as well. If gold were a view/mat view, it would re-read everything again.

### 8.3 Verify idempotency
- First run: silver loads 14 (new table, initial load); bronze streaming tables read 0 if the source was already processed, or the rows if new.
- **Second run with no new data: 0 records in every table**: exactly-once. ✅ ("Idempotent" = the same data is processed only once, not twice or thrice.)

---

## 9. Parameters and dynamic tables

**Goal:** create *N* streaming tables dynamically, e.g. one gold table per customer name, driven by a parameter.

1. In the pipeline: **Settings → Add configuration**: key `p_names`, value `John,Jane,Alice` (comma-separated; it's a **string**).
2. In the notebook:

```python
my_var  = spark.conf.get("p_names")      # "John,Jane,Alice"
my_list = my_var.split(",")              # ['John','Jane','Alice']

for j, i in enumerate(my_list):
    @dlt.table(name=f"gold_customers_{j}")        # dynamic table name
    def gold_dynamic(i=i):
        df = spark.readStream.table("LIVE.silver_customers")
        return df.filter(f"name == '{i}'")
```

Tips:
- Use an **f-string** to generate unique table names.
- Using the raw value as a name can fail with *"name is invalid"* (special characters such as quotes). Using **`enumerate`** and a numeric suffix (`gold_customers_0, _1, _2`) avoids sanitising the string.
- Result: three dynamic streaming tables created from one block of code. (Remember: this is pure Python, not DLT-specific.)

---

## 10. Slowly Changing Dimensions with `apply_changes`

This is arguably the best DLT feature. Building SCD manually (type 1, and especially type 2) typically needs **50–60+ lines of code** plus managing updates, inserts, create date, update date, start/end dates, surrogate keys, initial vs incremental loads… DLT does it with one API.

### 10.1 Prepare the source
A table `raw_customers_dim` with columns: `customer_id, name, salary, email, date, action`:
- `date`: the date the record came from the source (used to decide the latest record)
- `action`: e.g. `'I'` for insert, `'D'` for delete (values are up to you; they're not fixed)

### 10.2 Silver as a streaming view

```python
@dlt.view
def silver_customers():
    return spark.readStream.table("dlt_catalog.raw.raw_customers_dim")
```

### 10.3 SCD Type 1 (upsert: always the latest value)

```python
dlt.create_streaming_table("dim_customers_type1")     # empty target first

dlt.apply_changes(
    target  = "dim_customers_type1",
    source  = "silver_customers",
    keys    = ["id"],                                  # business/primary key (list for composite keys)
    sequence_by = col("date"),                         # which record is the latest
    except_column_list = ["date", "action"],           # columns NOT to keep in the dimension
    apply_as_deletes = expr("action = 'D'"),           # rows with D are deleted from the dimension
    stored_as_scd_type = 1
)
```

Parameter meanings:
- **target / source**: the dimension and where changes come from.
- **keys**: the business key; used to decide *update existing* vs *insert new* (upsert).
- **sequence_by**: ordering column; for SCD1 the **latest** value wins.
- **except_column_list**: leave out source-only columns (the source `date`, `action`) from the dimension. (Not the dimension's own create/update dates.)
- **apply_as_deletes**: expression identifying delete records. Only needed if the source sends deletes.
- **stored_as_scd_type**: `1` or `2`.
- Remember to `from pyspark.sql.functions import *` (otherwise "`col` is not defined").

### 10.4 SCD Type 2 (keep history), just change the type

```python
dlt.create_streaming_table("dim_customers_type2")

dlt.apply_changes(
    target  = "dim_customers_type2",
    source  = "silver_customers",
    keys    = ["id"],
    sequence_by = col("date"),
    except_column_list = ["date", "action"],
    apply_as_deletes = expr("action = 'D'"),
    stored_as_scd_type = 2
)
```

DLT automatically adds **start date and end date** columns (the history columns). You don't manage surrogate keys, initial/incremental loads, effective dates or expiry dates.

### 10.5 Test it (what actually happens)

Initial load (3 records): both dimensions have 3 rows; in Type 2 all have `end date = NULL` (currently active). Re-run with no new data → **0 records processed**.

Then change the source ("day 2" with a later `date`):
- Customer 2 → `action = 'D'` (delete)
- Customer 3's name Bob → **Tom** (update)
- New customer 4 (Jerry) → insert

Result:

| | **SCD Type 1** | **SCD Type 2** |
|---|---|---|
| ID 2 (deleted) | **Row removed** | **Not deleted**: its **end date is set**, so nothing refers to it any more |
| ID 3 (Bob → Tom) | **Updated in place**: only Tom | **Two rows**: Bob (with end date) and Tom (new start date, end date NULL) |
| ID 4 (new) | Inserted | Inserted (start date set, end date NULL) |
| Unchanged IDs | Untouched | Untouched |

Pipeline stats show 2 records processed for the streaming step (1 update + 1 new) and the delete is handled separately. (Type 1 *upserted* 4 records; Type 2 deletes nothing.)

> Interview line: *"In DLT, SCD Type 1 and 2 are a single `apply_changes` call with `stored_as_scd_type`; DLT handles keys, sequencing, deletes, and start/end columns."*

---

## 11. Expectations (data quality checks)

Expectations are DLT's **constraints/quality rules** on a table. If a record doesn't meet the rule you pick one of three actions:

| Action | Decorator | Behaviour |
|---|---|---|
| **Warn** *(default)* | `@dlt.expect…` | Keeps all records (including bad ones) and **just logs the violation** with the percentage of failures |
| **Drop** | `@dlt.expect…_or_drop` | **Drops** the invalid rows, loads the rest |
| **Fail** | `@dlt.expect…_or_fail` | **Fails the whole pipeline** if even one record violates the rule (the strict one) |

### 11.1 Defining the rules
Place the decorator **after `@dlt.table` and before the function**. Best practice: put the rules in a **dictionary** (name → SQL condition) and pass the dictionary:

```python
bronze_rules = {
    "rule_1": "id IS NOT NULL",
    "rule_2": "salary > 50000"
}
silver_rules = { "rule_1": "salary > 50000" }
gold_rules   = { "rule_1": "id IS NOT NULL" }

@dlt.table(name="bronze_customers")
@dlt.expect_all(bronze_rules)                  # warn (default)
def bronze_customers():
    return spark.readStream.table("dlt_catalog.raw.raw_customers")

@dlt.table(name="silver_customers")
@dlt.expect_all_or_drop(silver_rules)          # drop invalid rows
def silver_customers():
    return spark.readStream.table("LIVE.bronze_customers")

@dlt.table(name="gold_customers")
@dlt.expect_all_or_fail(gold_rules)            # fail the pipeline
def gold_customers():
    return spark.readStream.table("LIVE.silver_customers")
```

- **`expect`** variants take **one** rule (string); **`expect_all`** variants take a **dictionary of multiple rules**. In current versions, a dictionary requires the `expect_all…` form (a good thing: it standardises syntax; use `expect_all` everywhere).
- You can **stack multiple** expectation decorators on one table.
- Rule names must be **unique per table** (reusing "rule 1" in a second decorator on the same table gives *"cannot redefine expectation rule_1"*).

### 11.2 Lab results (source has 7 rows, one with salary = 50,000)

- Bronze (warn): all **7** records loaded; the rule violation is **logged** as a warning, not dropped.
- Silver (drop, `salary > 50000`): the **50,000** record is dropped → **6** records.
- Gold (fail): passes when the rule is satisfied.
- Where to see it: pipeline graph → click the object → **Data quality / stats** tab: shows each rule, **failed records count and percentage** (e.g. 1 failed record = 14.3%), and the **action** taken (*allow* for warn, *drop*, *fail*). (Databricks keeps moving where this panel sits in the UI; look for "stats / data quality".)
- Make the gold rule strict (`salary > 50000` with `expect_all_or_fail`): the pipeline **fails** with an error like *"expectation violated for gold_customers"*. That's the intended behaviour. (A duplicated rule name will also error.)

> In the gold layer, being strict (fail) is common; in bronze you typically warn; in silver you often drop.

---

## 12. Auto Loader as a DLT source (non-Delta files)

**When?** Almost always (≈99%) your DLT source is a Delta table. But if the source is **CSV / JSON / Parquet / ORC…** (anything other than Delta), you can't use Delta streaming; use **Auto Loader (`cloudFiles`)** in a streaming table.

### 12.1 Set up the files
- Create a **volume** to hold the files (governed by Unity Catalog): `CREATE EXTERNAL VOLUME dlt_catalog.raw.my_volume LOCATION 'abfss://raw@account.dfs.core.windows.net/my_volume'` (or a managed volume).
- Create two folders inside: **`data`** (drop your CSV here, e.g. a sales CSV from any source) and **`schema`** (for schema tracking).
- A volume path looks like `/Volumes/<catalog>/<schema>/<volume>/<folder>`. Copy it with the icon in Catalog.

### 12.2 Code

```python
@dlt.table(name="bronze_customers")
def bronze_customers():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("cloudFiles.schemaLocation", "/Volumes/dlt_catalog/raw/my_volume/schema")
          .option("header", "true")
          .load("/Volumes/dlt_catalog/raw/my_volume/data"))
    return df

@dlt.view
def silver_customers():
    return spark.read.table("LIVE.bronze_customers")
```

Key points:
- `cloudFiles.format` = the **file format** (csv/json/parquet…).
- **`schemaLocation`** is required for Auto Loader. (For Delta sources it isn't, because the Delta log holds the schema.) CSV carries no schema, so Auto Loader infers it (use *schema hints* to enforce types).
- `.load(path)` points at the folder to monitor.
- You don't write `writeStream/start`: DLT handles writing.
- Gotchas from the lab: the assistant's suggested code had a stray `=` in the format option, a missing `return`, `spark.read.format(...)` where `.table(...)` was needed, and `.option()` where `.load()` was needed. Always validate; read errors line by line.
- Everything else (views, tables, gold, expectations) stays the same; **only the source-reading statement changes**.

---

## 13. DLT pitfalls checklist

1. Turn off the all-purpose cluster before running a pipeline (quota).
2. Choose a small worker/driver VM; otherwise default VMs can exhaust cores.
3. First run takes 5–7 min; use **Development** mode to iterate.
4. `LIVE.<name>` for objects inside the same pipeline; full three-level name for outside tables.
5. Streaming table needs a **streaming/append-only** source (not a view/mat view).
6. Normal views and mat views **re-read everything**; combine incrementally with **append flow**.
7. Unique names for each append flow; no `@` on `create_streaming_table` / `apply_changes`.
8. Import `from pyspark.sql.functions import *` (for `col`, `lit`, `expr`).
9. Always create output in a **new target schema** while experimenting.
10. Unity Catalog DLT supported only managed tables at the time of the lesson (verify the current docs).
11. DLT is evolving quickly (UI locations and even product naming/APIs are changing). Treat the `dlt` module syntax above as correct for the lesson's version and check the docs for newer names.

---

## 14. Part 4 in one page

- **DLT = declarative ETL framework on Delta Lake.** You declare transformations; Databricks handles orchestration, clusters, monitoring, quality and recovery. Not a replacement for Workflows (you can orchestrate DLT within Workflows).
- **Three objects:** streaming table (incremental, holds data), materialized view (holds data, recomputes all), view (query only; streaming view reads incrementally).
- Syntax: `@dlt.table` (+`readStream` = streaming table; `read` = mat view), `@dlt.view`, `LIVE.` prefix, `dlt.create_streaming_table`, `@dlt.append_flow`, `dlt.apply_changes`, `@dlt.expect_all*`.
- **Pipeline settings:** Advanced edition, Triggered, Unity Catalog, fixed 1 worker, small VM, new target schema; **Development** vs **Production** mode; **Validate** to check.
- **Streaming table needs an append-only source.**
- **Append flow** = empty streaming table + several append flows to union incrementally.
- **Parameters** via pipeline configuration + `spark.conf.get` → dynamic tables.
- **apply_changes** = SCD1/SCD2 in one call (`keys`, `sequence_by`, `except_column_list`, `apply_as_deletes`, `stored_as_scd_type`).
- **Expectations:** warn (default), drop, fail; single rule vs dictionary (`expect_all`).
- **Auto Loader** (`cloudFiles`) for CSV/JSON/Parquet sources; needs `schemaLocation`.

---

# 15. MASTER INTERVIEW CHEAT SHEET (all four parts)

**Fundamentals**
1. Delta Lake = open table format (Parquet + `_delta_log`); a logical layer, not storage.
2. Lakehouse = data lake + data warehouse; Delta is the backbone.
3. Delta log: JSON commits (add/remove/metadata), `.crc` check files, checkpoint every 10 commits; readers replay from the last checkpoint.
4. Tombstoning: removed in the log, still physically present until VACUUM.
5. ACID: atomicity = uncommitted files aren't in the log, so they're never read.
6. Managed vs external tables; drop behaviour.

**DML, versions, cleanup**
7. UPDATE/DELETE rewrite files (old tombstoned). **Deletion vectors** mark rows instead of rewriting whole files (storage-cost optimisation; auto-enabled).
8. Time travel: `DESCRIBE HISTORY`, `RESTORE`, `VERSION/TIMESTAMP AS OF`; log history ~30 days.
9. VACUUM: default 7 days; `DRY RUN`; `RETAIN 0 HOURS` + disabling the check; GDPR; use with care.
10. Deep vs shallow clone.

**Performance**
11. Small file problem → OPTIMIZE; Z-order → data skipping (min/max stats); liquid clustering replaces partitioning and Z-order (`CLUSTER BY`, `AUTO`).

**Schema**
12. Schema on write; enforcement; `mergeSchema` (evolution); `overwriteSchema`; metadata-only ALTERs; column mapping (reader 2/writer 5); REORG.

**Advanced Delta**
13. MERGE for upsert (no upsert write mode); CDF (`table_changes`, pre/post images, only after enabling); UniForm (Iceberg GA, Hudi preview; one Parquet copy, multiple metadata logs); streaming (checkpoint, trigger, exactly-once).

**DLT**
14. Declarative framework; vs Workflows; vs structured streaming.
15. Streaming table vs materialized view vs view (and streaming view).
16. Why does a streaming table fail on top of a materialized view? *(Source isn't append-only.)*
17. Why does a downstream view still show records on a re-run while streaming tables show 0? *(Views re-read all data.)*
18. Append flow: why and how.
19. `apply_changes` for SCD1/SCD2 and its parameters.
20. Expectations: warn / drop / fail and `expect_all`.
21. Auto Loader vs Delta streaming as a DLT source; `schemaLocation`.
22. Development vs production mode; why terminate the all-purpose cluster (core quota).

---

**That's the final part: Parts 1–4 are complete.** If you'd like, I can also turn the Interview Cheat Sheet into a standalone one-page revision sheet, or re-check any section against the transcripts.
