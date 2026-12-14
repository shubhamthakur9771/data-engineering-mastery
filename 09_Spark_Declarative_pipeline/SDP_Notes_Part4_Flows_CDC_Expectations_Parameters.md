# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 4 of 6: Special Flows and Rules: Append Flow, Auto CDC (SCD 1 and 2), Expectations, Parameters

> **Where we are:** Part 3 covered the three basic datasets. Real pipelines need more: many sources feeding one table, history tracking for dimensions, data-quality rules, and dynamic configuration. These four features are what make SDP feel like a different way of working, and the course treats **Auto CDC** and **expectations** as its favourite parts. All repo code for these features is included below.

---

## 1. Append flow: many sources, one target table

### 1.1 The problem
You have several sources with the **same (or compatible) schema** and you want all of them in **one table**.

Example from the examples used here: sales data arrives per region (north and south in the small demo, east and west in the capstone). Everything should land in one `total_sales` table.

The picture to hold in your head:

```
source A ──flow──┐
source B ──flow──┼──►  ONE streaming table (starts empty)
source C ──flow──┘
```

Each arrow is a **flow**. You are *appending flows* into the same table. That's literally what "append flow" means.

### 1.2 Why not just `union`?
You can union DataFrames, and it will work. But imagine:
- North sales arrive **daily**, south sales arrive **hourly**.
- With union you'd need to coordinate them.
- With append flows each source is its own stream. A run **processes only the new data of whichever source has some**. No union logic, no coordination.

Also: if instead of an append flow you wrote `@dp.table` on each function, each function would create its **own dedicated table**, which is exactly what you *don't* want here.

> **Compare:** this is what you'd otherwise do with a multi-source Auto Loader/Structured Streaming job writing into one Delta table with separate checkpoints. Here the framework manages the per-source state for you.

### 1.3 Recipe (three steps)
1. **Create an empty streaming table** with `dp.create_streaming_table("name")`. No function, no decorator (not an `@` decorator).
2. **Write one function per source** that reads with `readStream` and returns the DataFrame. Optional transformations are fine; the demo returns data as-is.
3. **Decorate each function with `@dp.append_flow(target="that_table")`.** The returned data is routed to the target instead of creating a new table.

The repo file `append_flow.py`:
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Creating empty Streaming Table
dp.create_streaming_table("total_sales")

# Appending North Sales to the 'total_sales'
@dp.append_flow(target="total_sales")
def north_sales():
    df = spark.readStream.table("sdp_catalog.source.sales_north")
    return df

# Appending South Sales to the 'total_sales'
@dp.append_flow(target="total_sales")
def south_sales():
    df = spark.readStream.table("sdp_catalog.source.sales_south")
    return df
```
(In the repo this file is commented out so it doesn't run with the others; uncomment to use it, `Ctrl + /`.)

Things to notice:
- **Older syntax:** `dlt.create_streaming_table(name="...")` and `@dlt.append_flow(target="...")`.
- You **must `readStream`**. (In the live demo the first attempt used `spark.read` by mistake; flows into a streaming table are streaming.)
- The table name used in `target=` must match the empty table you created.
- The **graph** shows *one* node, `total_sales`, fed by two flows (not three tables).
- Run: `total_sales` ends up with **all 8 records** (north 1 to 4, south 5 to 8). Add rows to either source later and the next run appends only those.
- The optional "transient step" (a streaming table on each source first, then flows from those) isn't required. You can go straight from the sources.
- Same concept exists in SQL (documentation shows "multiple flows writing to one target" in SQL), but the course uses Python.
- Append flow also **pairs well with sinks** (the fourth dataset type from Part 1), since it's a flow-only construct.
- In the monitoring panel later (Part 6) the flow's type shows as **append**.

---

## 2. Auto CDC (formerly `apply_changes`): SCD type 1 and 2 in a few lines

> **Availability:** Auto CDC is **only on Databricks**, not in open-source Spark Declarative Pipelines (as of recording). In practice you'll run SDP on Databricks anyway.

### 2.1 Why it's the star feature
- The API used to be called **`apply_changes`**; it is now **`create_auto_cdc_flow`**.
- It **simplifies change data capture**: handling upserts, ordering, duplicates and history **for streaming** data, with no `foreachBatch`/`MERGE` code, no marking records as expired by hand.
- A hand-written SCD2 takes **300 to 500+ lines** and then needs optimisation. Here it's about **10 lines**. One type (1 or 2) by hand is 300+ lines; both is 800 to 900; with SDP about **20 to 30 lines including comments**.
- **Type 1 vs type 2 differ by a single value**: `stored_as_scd_type`.

### 2.2 Slowly changing dimensions: a quick recap
A **dimension** table stores the contextual details about business entities (products, customers...). **Slowly changing** means those details change now and then (a product gets renamed, a customer moves).

**Worked example (the one used in the course):**

| id | name | category | subcategory |
|---|---|---|---|
| 1 | bike | vehicle | two-wheeler |
| 2 | iPad | gadget | electronics |
| 3 | notebook | stationery | paper |

Later, "bike" is renamed **"superbike"**. Two options:

1. **Change in place (type 1).** Overwrite the name. Simple, but **no history**: you can't tell it was ever called "bike". This is also called an **upsert** (update if the key exists, insert if it doesn't).
2. **Keep history (type 2).** Don't overwrite. **Expire the old row and add a new row.** Extra columns track validity:

| id | name | start_at | end_at | in_use |
|---|---|---|---|---|
| 1 | bike | 2020-01-01 | 2025-11-29 | no |
| 1 | superbike | 2025-11-29 | NULL (or 9999-01-01) | yes |

   An open-ended row has a **NULL (or a far-future) end date**; both mean "still current". Companies pick one convention.

Another way to see it (documentation style): a user changes city from one value to another; the first row gets an end marker, the second row starts, and the latest row has a null end.

**Types overview:**
- **Type 1** and **type 2** are the ones everyone uses.
- **Type 3** is rare. Types 4, 5, 6 are essentially never used in practice.
- Type 1 tables are also used outside of dimensions: any **enriched / upserted table** (for example in a silver layer) is a "type 1" table. So type 1 isn't only for dimensions.
- Doing type 2 by hand needs at least two merge statements, flagging expired rows repeatedly and then optimising. It is much harder if the source has **duplicates or messy/out-of-order data**.

### 2.3 How an upsert works (why keys and sequencing matter)
> **Compare:** if you know SQL `MERGE INTO`, this is the same thing. The **key** is your `ON` condition.

Illustration: the source has keys 1, 2, 3 and the target already has key 1.
- Key 1 exists in the target, so it's **updated**.
- Keys 2 and 3 don't exist, so they're **inserted**.

That's an **upsert**. To decide which of two competing source rows wins, you need a **sequence-by column**: if the source has two rows for key 1, the one with the **later** value in that column is "current". In ~99.9% of cases this is a date/timestamp. If there's no existing target row, the latest one is still the one inserted.

### 2.4 The `create_auto_cdc_flow` parameters

| Parameter | Meaning | Required? |
|---|---|---|
| `target` | The **empty streaming table** that will hold the result | Yes |
| `source` | Where changes come from. Best practice: a **streaming view** (a transient layer) | Yes |
| `keys` | The key column(s): the business/primary key used to match rows | Yes |
| `sequence_by` | Column that orders changes (the "newer wins" decision, and the order in which rows get expired) | Yes |
| `stored_as_scd_type` | `1` (overwrite) or `2` (history) | Yes |
| `except_column_list` | Source columns you **don't** want in the target (for example `updated_at`, since it's source-side bookkeeping). You can also choose columns to keep instead | Optional |
| `apply_as_deletes` | Treat certain source rows as deletes so they are removed from the target | Optional |
| `apply_as_truncates` | Handle a truncate operation signalled in the source | Optional |
| `ignore_null_updates` | Whether null values in changes should overwrite existing values | Optional |
| History-tracking column choices (for type 2) | Choose which columns trigger a new history row (the demo keeps the default: track everything) | Optional |

The course said: don't try to learn every optional parameter at once; the required ones cover the main use.

### 2.5 Syntax rules worth noting
- **Auto CDC is a function call, not a decorator.** (Append flow *uses* `@dp.append_flow`; Auto CDC doesn't need an `@`; it is an API that internally creates the flow.)
- Both the target creation and the flow are **top-level statements** in the file.
- **Names must be unique per target.** In the live demo, reusing a name for the second target caused a "cannot have multiple queries with the same name" error; the fix was to name them differently (one per SCD type).

### 2.6 The repo example (`auto_cdc.py`)
Source table `sdp_catalog.source.products` (product_id, product_name, category, subcategory, updated_at), created in Part 2.

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Empty Streaming Table SCD2
dp.create_streaming_table("products_scd2")

# Empty Streaming Table SCD1
dp.create_streaming_table("products_scd1")

# Streaming View Source
@dp.temporary_view
def products_source():
    df = spark.readStream.table("sdp_catalog.source.products")
    return df

# SCD Type-2
dp.create_auto_cdc_flow(
  target = "products_scd2",
  source = "products_source",
  keys = ["product_id"],
  sequence_by = col("updated_at"),
  except_column_list = ["updated_at"],
  stored_as_scd_type = "2"
)

# SCD Type-1
dp.create_auto_cdc_flow(
  target = "products_scd1",
  source = "products_source",
  keys = ["product_id"],
  sequence_by = col("updated_at"),
  except_column_list = ["updated_at"],
  stored_as_scd_type = "1"
)
```
(Repo version is commented out; uncomment to run. Older syntax: `dlt.create_auto_cdc_flow(...)` / `apply_changes`. The value can be written as `"2"` or `2`; the repo uses strings.)

**The pattern, in order:**
1. **Create the empty target** streaming tables.
2. **Create a transient streaming view** over the source. You *can* point Auto CDC straight at the table, but a transient layer is recommended. In the capstone it's also where you put transformations.
3. **Call `create_auto_cdc_flow`** once per target.

The graph: one streaming view feeding two targets, `products_scd1` and `products_scd2`.

### 2.7 What the run proved
**First run** (four products): both targets get four rows.

Look at the **type 2** table. You didn't create any extra columns, yet it has:
- the original business columns (without `updated_at`, because we excluded it),
- an automatic **start** column and **end** column (named `__START_AT` and `__END_AT` on Databricks; check your table to see the exact names).
- All end values are null at first (everything is current).

**Change test:** simulate changes to **product 103** by inserting *new rows into the source* (that's how transactional sources behave: you receive change records; you don't edit rows in place). Rows were inserted for the same product with a new category, and a new subcategory, all in **one batch**, and with `updated_at` values showing which is newest. The pipeline reported **3 upserted records**.

**Result in the type 2 table** for product 103: three versions:
1. category 3 / subcategory 3 (oldest): expired,
2. category 4 / subcategory 3: expired,
3. category 4 / subcategory 4 (newest): **end is null, so it's the current row**.

SDP ordered them and expired the older ones **using `sequence_by`**, even though they arrived together. That's the "power of sequence_by".

**Result in the type 1 table:** product 103 has **only the latest** values. No history.

### 2.8 Rules and gotchas
- **Use a streaming source.** Auto CDC reads a stream; give it a streaming view/table.
- **Don't point downstream streaming tables at an upserted table.** An upserted table changes (updates), and a streaming table can only work from **append-only** sources. If you later need a streaming consumer (for example the gold layer in Part 5), read the **view** that feeds the upserted table instead of the table itself. The view only emits *new* data.
- **Duplicates and messy data:** a hand-made SCD is easy when data is clean; real data isn't. `sequence_by` removes duplicates and resolves ordering per key.
- **Type 2 columns:** the auto-created start/end columns replace the "start date / end date / in use flag" you'd build yourself.
- **Reminder:** history columns are created for you. You don't define them.

> **Compare:** dbt snapshots give you history tracking for SCD2 declaratively; Auto CDC gives you the same idea for streaming data in Spark, and type 1 as well. Hand-written equivalents (`MERGE` inside `foreachBatch`, flags, expiry updates) are what this replaces.

---

## 3. Expectations: data quality built into the pipeline

> **Availability:** Expectations are available on Databricks. At the time of recording it wasn't clear if they existed in open-source SDP yet; the expectation was that they'd arrive.

### 3.1 The problem
So far we process everything. Real data has nulls, negative quantities, corrupted rows. Without checks they flow downstream and can break dashboards and warehouses. You *could* hand-write filters, but SDP has a built-in mechanism.

### 3.2 The concept (the diagram you should be able to redraw)

```
raw data ──► apply EXPECTATIONS (rules)
                │
        ┌───────┴────────┐
      pass              fail ──► choose an ACTION:
        │                        • WARN  (keep the row, log a warning)
        ▼                        • DROP  (remove only the failing rows)
   keep processing               • FAIL  (stop the whole flow)
```

Definitions:
- **Expectations are optional clauses** you can add to a materialized view, streaming table or view.
- They apply **data quality checks on each record** passing through the query.
- A rule is a **standard SQL boolean expression** (for example `product_id IS NOT NULL`, `price >= 0`).
- You can **combine multiple expectations** on one dataset.

### 3.3 The three actions

| Action | What happens to a failing row | What happens to the pipeline | Use when |
|---|---|---|---|
| **Warn** (default) | **Kept** and processed | Warning logged and metrics recorded | You want visibility but can't lose data |
| **Drop** | **Removed**; other rows continue | Continues | Bad rows are expected and should be discarded (100 rows, 10 bad: 90 go downstream) |
| **Fail** | n/a | **Entire flow fails**; nothing goes downstream | Critical data; even one bad record is unacceptable |

### 3.4 Multiple rules: the dictionary pattern
Real datasets have many rules. The cleanest way is a **dictionary of rule name → SQL condition**, passed to a decorator that handles the whole group:

| Decorator | Action when any rule fails |
|---|---|
| `@dp.expect_all(rules)` | Warn (keep the row) |
| `@dp.expect_all_or_drop(rules)` | Drop the row |
| `@dp.expect_all_or_fail(rules)` | Fail the flow |

(Old style: `@dlt.expect_all...`.) If **any** rule fails, the chosen action applies. Even if 99 of 100 rules pass, one failure triggers it. The documentation also shows inline single-rule decorators with the rule written directly in the decorator, but the dictionary is more readable, which is why it is preferred.

**Where it goes:** the expectation decorator sits **directly above the function, below the dataset decorator**.

### 3.5 The repo example (`expectations.py`)
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

rules = {
    "rule1": "product_id IS NOT NULL",
    "rule2": "updated_at is NOT NULL"
}

@dp.table(name="products_table")
@dp.expect_all_or_fail(rules)
def products_table():
    df = spark.read.table("sdp_catalog.source.products")
    return df
```
(Commented out in the repo; this is the fail version. Change the decorator name to switch action. The demo reads the source with a batch read inside `@dp.table`, exactly as in the repo.)

### 3.6 The live demo, step by step
1. Source `products` gets a row with a **NULL `product_id`** (the demo inserted it by writing `null` explicitly; leaving the column out gives a "not enough data columns" error).
2. Run with **`expect_all`** (warn). The pipeline succeeds. The dataset's **data quality** tab shows **one warning**: rule 1, action *allow*, with **1 failing record shown as 12.5%** in the metrics. Nothing was dropped.
3. Insert another null row and switch to **`expect_all_or_fail`**. The run **fails** with a message saying the expectation was violated. That's the intended behaviour.
4. With **`expect_all_or_drop`** the failing record would simply be **left out** and the rest processed.

> **Tip while experimenting:** only the files you want should be active. In the demo the Auto CDC file was still active during the first run and it also processed the null row. Comment out other files to focus.

### 3.7 Expectations on an *empty* streaming table (Auto CDC / append flow targets)
For tables created with `create_streaming_table`, there's no function to decorate. So the rules go **inside the table definition as a parameter**:

```python
dp.create_streaming_table(
    name="sales_stg",
    expect_all_or_drop=sales_rules      # rules is a dict, same idea
)
```
(Likewise `expect_all` and `expect_all_or_fail` are available as parameters.)

### 3.8 Expectations in the capstone (preview of Part 5)
- **Products rules:** `product_id IS NOT NULL` and `price >= 0` (a negative price makes no sense).
- **Customers rules:** `customer_id IS NOT NULL` and `customer_name IS NOT NULL`.
- **Sales rules:** `sales_id IS NOT NULL`.
- All use **drop**. In the UI the dataset shows its expectations (two for customers, two for products, one for sales). In the monitor view they show **100% met** when data is clean.

**Why this matters:** you can manage data quality yourself, without a dedicated quality team or developer. Senior engineers who own data quality will like this one.

> **Compare:** like dbt tests or constraints, but evaluated *per record as the data flows* with a chosen consequence (warn/drop/fail) rather than tested after the fact.

---

## 4. Parameters: dynamic pipelines through configuration

Real pipelines aren't static. In notebooks you'd use **widgets**, but **widgets don't work in declarative pipelines**. The answer is **pipeline configuration + Spark conf**.

### 4.1 The three steps
1. **Define the parameter** in pipeline **Settings → Configuration** as a key/value pair. The demo key is `tables_list` with a list as value (for example `A`, `B`, `C`).
2. **Read it in code** with `spark.conf.get("key")`.
3. **Convert it.** Everything in configuration comes back as a **string**, even if it looks like a list or dictionary.
   - String that looks like a **Python list** → `ast.literal_eval(...)` (literal = constant value, eval = evaluate). It is imported from the `ast` module.
   - Comma-separated values → `.split(",")`.
   - A string dictionary / JSON → convert to a real dict or JSON.

### 4.2 The demo: create several tables from one list
Requirement: from the same source, create one streaming table per item in a list. Repo file `parameters.py`:

```python
from pyspark import pipelines as dp
import ast

list_var = spark.conf.get("tables_list")          # a STRING from configuration
list_var_list = ast.literal_eval(list_var)        # convert string -> real Python list

for i in list_var_list:

    @dp.table(name=f"table_{i}")                  # f-string builds a unique name
    def table():
        df = spark.readStream.table("sdp_catalog.source.sales")
        return df
```
(For `literal_eval` to work the configured value must look like a Python list literal, for example `['A','B','C']`.)

What happens:
- The loop runs at pipeline-definition time and registers **one dataset per item**.
- **Names must be unique**: that's why the name comes from the f-string (`table_A`, `table_B`, `table_C`). The function's own name doesn't need to be unique here because the decorator supplies the name.
- The graph shows **three independent tables**: `table_A`, `table_B`, `table_C`.
- A pipeline must define **at least one table**; if your parameter file defines none, you get the error "pipelines are expected to have at least one table defined".

### 4.3 More notes
- There's **no limit** on the number of parameters.
- Everything in configuration is a string, so always convert (JSON string to dict, comma string to list with `split`).
- In practice, you'll **rarely need many parameters** in declarative pipelines because the code is already declarative. But for dynamic names, per-environment values and loops, this is the tool. Apache Spark's documentation also has a "creating tables in a for loop" pattern, the same idea.
- Configuration also appears in the settings **JSON and YAML** view (Part 6), which is where you'd change values per environment.

> **Compare:** same role as pipeline parameters in ADF or widgets in a notebook, but passed as pipeline-level configuration read via Spark conf.

---

## 5. Cheat sheet for this part

| I need... | Use |
|---|---|
| Many sources, one table, each stream independent | `dp.create_streaming_table` + `@dp.append_flow(target=...)` per source |
| Keep only the latest row per key (upsert) | `create_auto_cdc_flow(..., stored_as_scd_type="1")` |
| Keep full history of changes | `create_auto_cdc_flow(..., stored_as_scd_type="2")` |
| Order changes correctly / remove duplicates | `sequence_by` (usually a timestamp) |
| Hide a source-only column from the target | `except_column_list` |
| Warn / drop / fail on bad records | `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` with a rules dictionary |
| Quality rules on an empty streaming table | Pass `expect_all...=rules` into `create_streaming_table` |
| Dynamic names or values | Configuration key/value + `spark.conf.get` + `ast.literal_eval` / `split` |

## 6. Part 4 revision checklist

1. What are the three steps of an append flow, and why not `@dp.table` per source?
2. Why is an append flow better than a union when sources arrive on different schedules?
3. What was Auto CDC called before? Is it in open-source SDP?
4. Explain SCD type 1 vs type 2 with the bike → superbike example.
5. Which parameters are required in `create_auto_cdc_flow`? What is `sequence_by` for?
6. What is the only difference between the type 1 and type 2 call?
7. Why does the history table have columns you never created?
8. Why should downstream streaming tables read the *view* instead of an upserted table?
9. Name the three expectation actions and when to use each.
10. How do you add expectations to a table that has no function?
11. Why does a parameter need conversion? How do you turn a string list into a real list?
12. Why can't widgets be used here?

**Next up: Part 5** brings everything together in the capstone: a sales data warehouse with bronze, silver and gold layers (dimensions, fact table and a business view) and incremental validation.
