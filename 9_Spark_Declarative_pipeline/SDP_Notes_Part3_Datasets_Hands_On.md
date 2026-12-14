# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 3 of 6: Datasets Hands-On: Materialized Views, Views and Streaming Tables

> **Where we are:** Part 2 gave you a working workspace, source tables and an empty pipeline. Now we write our first real code and, more importantly, run **experiments** that prove how each dataset type behaves when new data arrives. This is the heart of the framework, so take your time here.

---

## 1. The recipe for every dataset

Every dataset in a pipeline follows the same three-step recipe, which is exactly the "flow" idea from Part 1:

1. **Read** from a source (`spark.read...` or `spark.readStream...`).
2. **Transform** it (normal PySpark: `withColumn`, `filter`, `groupBy`...).
3. **Return the DataFrame** from a plain Python function.

Then a **decorator** on top of the function decides *what kind of dataset* gets created.

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.materialized_view(name="src_sales")   # <- the decorator decides the dataset type
def src_sales():                          # <- a normal function
    df = spark.read.table("sdp_catalog.source.sales")   # read
    df = df.withColumn("date", to_date(col("date"), "MM-dd-yyyy"))  # transform
    return df                             # return the DataFrame
```

### Things to know about the recipe
- **Names:** `name=` is optional. If you don't give it, **the function name becomes the dataset name**. You may give a different name, but the recommended practice is to **keep the function name and dataset name the same**; otherwise debugging a long codebase gets confusing.
- **You never call the function yourself.** The framework calls it when the pipeline runs.
- **You never write a "write" step** (no `.write.saveAsTable`). The decorator + returned DataFrame is the "write".
- **Imports:** `from pyspark import pipelines as dp` (older material: `import dlt`). Alias `dp` is just a name, like `pd` for pandas. Plain PySpark imports (`pyspark.sql.functions`) work as usual.
- **Decorator refresher:** a decorator takes your function and "decorates" it, i.e. wraps it in extra behaviour. Here the extra behaviour is "create this kind of dataset from the returned DataFrame".

---

## 2. Materialized views (MV)

### 2.1 Concept
- A normal **view** recomputes its query every time you read it.
- A **materialized view** *stores* the result, so reads are fast. It behaves like a table you can query.
- Materialized views are the **batch** dataset in SDP: you read the source with `spark.read` (batch), not `readStream`.

### 2.2 What makes an SDP materialized view special (read this twice)
Inside the declarative framework a materialized view is a pipeline object that includes **a query, plus a flow that updates it, plus cached results for fast access**. It **tracks changes in upstream data** and, when triggered, it tries to **incrementally process only the changed data** and apply the transformations.

So think of MVs as **incremental batch processing objects**, and it happens automatically.

But note the precise wording: the view is kept up to date **"often incrementally"**, not "always":
- The system **attempts** to process only what must be processed.
- The result is **always correct**. If it decides a **full recomputation** is the right thing, it will do that.
- It **compares costs**: sometimes the incremental approach is more expensive or not possible (not all computations *can* be incrementalized), so it recomputes everything. You don't decide between full and incremental refresh; **it decides on its own**.
- MVs are **not designed for low-latency (true streaming) use cases**; they are incremental *batch*.
- There is a dedicated incremental-refresh doc page. Some Delta features help the optimizer (**deletion vectors, row tracking, change data feed**), but you can ignore those for now if you're focusing on SDP.
- There is also explicit support for a **full refresh** whenever you want to rebuild an MV or table completely.

> **Compare:** same idea as a SQL materialized view you know, except the engine refreshes it incrementally when it can, and falls back to a full recompute when that's cheaper or necessary.

### 2.3 Python or SQL
Python version (decorator on a function):
```python
@dp.materialized_view
def source_sales():
    df = spark.read.table("sdp_catalog.source.sales")
    return df
```
SQL version is just a statement, nothing more:
```sql
CREATE OR REPLACE MATERIALIZED VIEW source_sales AS
SELECT * FROM sdp_catalog.source.sales;
```
Both are equivalent; use whichever you're comfortable with. Python feels like PySpark, SQL is easy to pick up in a day.

### 2.4 First MV: build and dry run
Create `first_dag.py` in the source code folder (this is the repo file `first_dag.py`):
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Materialized View
@dp.materialized_view(name = "src_sales")
def src_sales():
    df = spark.read.table("sdp_catalog.source.sales")
    df = df.withColumn("date", to_date(col("date"), "MM-dd-yyyy"))
    return df
```
Steps: save, then **Dry run**, open the **Pipeline graph**. If you mistype the table name, the graph is "unavailable" and the panel says the table or view can't be found. Fix the name, dry run again, and you get one node: a materialized view.

### 2.5 What happens when you run more than one file
After the first dry run you may see **more objects than you wrote**. Reason: the default sample files in `transformations` are also evaluated (Part 2: *everything* in the source code folder builds the pipeline). That is actually a nice demonstration:
- Dependent datasets from *different files* are linked in one DAG automatically.
- An independent dataset (one reading directly from a source table) simply appears as a separate node in the *same pipeline*.

To focus, comment out the other files.

---

## 3. Referencing other datasets (this is how dependencies appear)

To build the next layer, you **read the previous dataset by its name**:

```python
# Materialized View (referring to another materialized view)
@dp.materialized_view(name = "enr_sales")
def enr_sales():
    df = spark.read.table("src_sales")                       # <- just the name
    df = df.withColumn("revenue", col("revenue") * 1.05)
    return df

# Materialized View (referring to another materialized view)
@dp.materialized_view(name = "cur_sales")
def cur_sales():
    df = spark.read.table("enr_sales")
    df = df.groupBy("date").agg(sum("revenue").alias("total_revenue"))
    return df
```

Key points:
- **No `live.` keyword anymore.** In older syntax you wrote `live.<name>` to say "this is a dataset from the same pipeline". It's outdated; the plain name is enough. (`spark.read.table(...)` and `spark.table(...)` both work.)
- **How does `"src_sales"` resolve?** Behind the scenes the framework prefixes the pipeline's **default catalog and schema** (the ones in the pipeline settings). So it really means `sdp_catalog.target.src_sales`. If the table you read lives in a *different* schema (like your `source` schema), you **must fully qualify it**: `sdp_catalog.source.sales`.
- **This is the whole secret of automatic dependency management.** Because `enr_sales` *reads* `src_sales`, the framework knows `enr_sales` depends on `src_sales`. The DAG is built from what each dataset reads. You never say "run A, then B".
- Conventional naming here: **src** (raw/source layer), **enr** (enriched/silver), **cur** (curated/gold, with the aggregation). So the graph is: `src_sales → enr_sales → cur_sales`.

Dry run and you'll see three materialized views chained. Nobody drew that DAG; it came from your code.

### Actually running it
Switch from dry run to **Run pipeline**. Now real tables are created. With four source rows, each MV shows **4 records** (read four, cleaned four, grouped four... in the aggregation case the number of output rows equals distinct dates). In **Catalog → your catalog → target schema** you'll see the three tables. You never created them manually. You only defined functions; SDP created everything.

---

## 4. Views (temporary views)

A **temporary view** is a normal view: it **holds only the query, no data**. Nothing is stored in the lake for it, and it won't show up as a table in the catalog.

```python
@dp.temporary_view(name = "src_sales_view")
def src_sales_stream():
    df = spark.readStream.table("sdp_catalog.source.sales")
    df = df.withColumn("date", to_date(col("date"), "MM-dd-yyyy"))
    return df
```

Older API: `@dlt.view` does the same.

### Why use a view in the middle of a pipeline?
- You want a **transformation step without paying to store** its output (for example you don't want to keep data for a raw/bronze layer).
- You want a **cleaner lineage** or a clean place to apply transformations before a table.
- A materialized view on top of a view recomputes everything it needs from the view's underlying source. The chain "MV → view → MV" is perfectly valid; the graph just labels the middle node as a view.

(Remember: if you switch a middle MV to a temporary view, remove the extra word. Writing `@dp.materialized_view` plus "view" in the name is a typo trap.)

### Two kinds of views: batch and streaming
The same decorator makes either kind. **How you read decides which one you get:**
- `spark.read.table(...)` → **batch view**
- `spark.readStream.table(...)` → **streaming view**

A streaming view **only ingests new (append-only) data**. That makes it the right bridge when a stream needs to be fed (see section 7).

---

## 5. Streaming tables (ST)

### 5.1 Concept
A **streaming table** is a Delta table with extra support for **streaming / incremental processing**. It's built on **Spark Structured Streaming**, so you get **true idempotency**: *each input row is handled exactly once*. Rows already seen are never processed again.

Doc-style illustration: input rows at times t0, t1, t2; if row 1 shows up again later, it is **not** processed again because it has been seen. Materialized views **don't** give you this strict guarantee (they're batch-incremental); streaming tables do, using **checkpoints** behind the scenes.

Why streaming tables are a good choice for **ingestion**:
- Each row is processed exactly once. This models most ingestion workloads (appending or upserting).
- They handle large volumes of **append-only** data.
- They're also good for **low-latency streaming transformations** (built on Structured Streaming).

A streaming table can be the target of **one or more flows** (Part 4: append flow).

Compared with plain Structured Streaming, streaming tables in this framework are more powerful: built on it, with extra features (the course goes further and says even better than Auto Loader).

### 5.2 Code
Decorator: **`@dp.table`** (older: `@dlt.table`). Because it's a streaming table, **read with `readStream`** (you cannot read a streaming table with plain `spark.read`).

```python
@dp.table(name = "first_streaming_table")
def first_streaming_table():
    df = spark.readStream.table("sdp_catalog.source.orders")   # note: readStream
    return df
```

Dry run: the graph shows one node. Remember: **dry run doesn't create anything**, it just shows what you'd get.

The same source can feed a streaming table *and* a materialized view. "Same source, different operations; what you change in code is just `read` vs `readStream`." In the graph they appear in parallel because they don't depend on each other.

---

## 6. All four objects side by side (a quick drill)

Using the older `dlt` style from the course demo (and the `dp` equivalent next to it), on the same source table:

| Object | Older `dlt` code | `dp` code | Read call |
|---|---|---|---|
| Streaming table | `@dlt.table(name="first_stream_table")` | `@dp.table(...)` | `spark.readStream.table(...)` |
| Materialized view | `@dlt.table(name="first_mat_view")` | `@dp.materialized_view(...)` | `spark.read.table(...)` |
| Batch view | `@dlt.view(name="first_batch_view")` | `@dp.temporary_view(...)` | `spark.read.table(...)` |
| Streaming view | `@dlt.view(name="first_stream_view")` | `@dp.temporary_view(...)` | `spark.readStream.table(...)` |

**Takeaway:** in the older API, the *same* `@dlt.table` decorator produced either a streaming table or a materialized view depending on `readStream` vs `read`. The newer API names each explicitly.

If you dry run all four, you see four independent nodes. Clicking a node shows details: duration, rows written, expectations, dropped, warnings, failed. In a dry run these are all **null** because nothing actually ran.

---

## 7. Experiments: how each dataset treats new data

This is the part to rewatch. We run, add new rows to the source, run again, and compare.

### Experiment A: MV vs streaming table on the same source
**Setup:** an MV and a streaming table both read the same source.

**Thought model:**
- Day 1: source has 10 records. Both objects read 10.
- Day 2: 15 new records arrive (25 total).
  - **Materialized view (batch):** conceptually looks at all **25**.
  - **Streaming table:** reads only the **15 new** ones.

**What the run showed (a smaller version of the same):**
- Initial load: 5 source rows. The ST and MV each output **5**. (Views output nothing: they store no data.) In the catalog you see only the MV and the ST (stored data); views are not tables.
- Insert 2 more source rows (7 total), run the pipeline again:
  - ST processes **2** records.
  - MV output shows 7. The event log marks it as an incremental/append-only plan.

### Experiment B: MV chain on the sales table
Source: 4 rows (`sales`). A chain of three MVs ran: each shows **4** records.

Insert 2 more rows (order IDs 5 and 6) and run again.
- Output record count shows **6** for each MV.
- BUT the event details say the refresh was **incremental**: only the **2 new** rows were processed.

> **"Output records" ≠ "records processed."**
> An MV's output is the full result set (that's what the table contains and what any query on it returns), but the engine only *processed* the new rows. The stored result is updated with those new rows. That's why you can see output 6 while the refresh was incremental. You can confirm in the dataset's pipeline event log details and JSON (the planned refresh type is shown).

Reminder from section 2: it's *often* incremental, not guaranteed.

### Experiment C: a streaming chain with an aggregation (stateful)
This experiment uses the repo's `second_dag.py` (the streaming twin of `first_dag.py`):
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Streaming view as the entry point (reads a stream)
@dp.temporary_view(name = "src_sales_view")
def src_sales_stream():
    df = spark.readStream.table("sdp_catalog.source.sales")
    df = df.withColumn("date", to_date(col("date"), "MM-dd-yyyy"))
    return df

# Streaming table, reading from the streaming view
@dp.table(name = "enr_sales_stream")
def enr_sales():
    df = spark.readStream.table("src_sales_stream")
    df = df.withColumn("revenue", col("revenue") * 1.05)
    return df

# Streaming table doing the aggregation
@dp.table(name = "cur_sales_stream")
def cur_sales():
    df = spark.readStream.table("enr_sales_stream")
    df = df.groupBy("date").agg(sum("revenue").alias("total_revenue"))
    return df
```
*(In the repo the comments call the first two "Materialized View", but they are a temporary view and streaming tables.)*

**Setup:** the first MV-based version is switched off (commented out) and this one is run. Source has 6 rows over 4 distinct dates. First run: the aggregate has **4** rows (one per date). The totals before the update looked like **210** for day 1, **420** for day 2, and so on (revenue is multiplied by 1.05, so two sales of 100 on the same day give 210).

**Now insert 2 more rows for the *same* dates** (order IDs 7 and 8, same days as 1 and 2) and run again:
- The source-side objects report **2 output records**: only the new rows.
- The aggregate step *also* shows 4 rows in the table (not duplicates!) with updated totals.

**Why?** Because streaming aggregations in Structured Streaming are **stateful transformations**. The pipeline only reads the 2 new rows (guaranteed exactly once through a checkpoint folder), but the aggregation keeps state and updates the totals per group. So: *new rows only* flow through, and the aggregate remains correct.

**Contrast with the MV approach:** an MV shows the complete result as "output", while processing incrementally (and perhaps recomputing if cheaper). A streaming table *never* recomputes everything; it processes **only new data**.

> **Practical advice:** the stateful-aggregation demo is there to show you the behaviour. For a business aggregate over a full history (for example "total revenue by region and category" in the gold layer), a **materialized view** is the better choice, because the answer depends on *all* the data sitting in the tables (Part 5 shows this).

---

## 8. Rules for connecting datasets (what can read what)

- **A streaming table needs a streaming (append-only) source.**
  Its default behaviour is **append-only**. It can't work with a source that gets *changed* (updated/deleted), because it wouldn't capture those changes. (You can configure it, but it still won't capture them the way you'd like.)
- **A materialized view is not a streaming source.** It's a cached result set that *can change*, so it is not append-only.
- Therefore:
  - ✅ **MV on top of a streaming table:** allowed.
  - ❌ **Streaming table on top of an MV:** not allowed.
- **Aggregations change data.** For the same date, new sales change an existing total. That's update-like behaviour, not append-only, which is why aggregates are normally materialized views (or you accept the stateful streaming behaviour above).
- **Feeding a stream from a view?** Use a **streaming view** (`readStream`). **Feeding an MV from a view?** Use a **batch view** (`read`). Match how you read to the consumer.

| I want to... | Use | Read with |
|---|---|---|
| Ingest only new rows, exactly once | Streaming table | `readStream` |
| Maintain a cached result that refreshes (incrementally if possible) | Materialized view | `read` |
| A transformation step with no storage, feeding a batch consumer | Temporary (batch) view | `read` |
| A transformation step with no storage, feeding a stream | Temporary (streaming) view | `readStream` |
| Aggregate over the whole history | Materialized view | `read` |

---

## 9. A basic end-to-end pipeline (staging → transformed → aggregated)

Time to chain the ideas into a simple, realistic flow on the `orders` source: **source → stage it → transform it → aggregate it → store**. The aim is *lineage*, not complicated logic.

(Older `dlt` decorators are shown in the course; here is the `dp` version.)

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import *

# 1) Staging area: ingest only new rows
@dp.table(name = "staging_orders")
def staging_orders():
    df = spark.readStream.table("sdp_catalog.source.orders")   # source is in another schema -> fully qualified
    return df

# 2) Transformed area: a streaming view on top of staging
@dp.temporary_view(name = "transformed_orders")
def transformed_orders():
    df = spark.readStream.table("staging_orders")               # just the name: dependency created
    df = df.withColumn("order_status", lower(col("order_status")))  # tiny transformation: upper -> lower
    return df

# 3) Aggregated / business area on top of the transformed view
@dp.table(name = "aggregated_orders")
def aggregated_orders():
    df = spark.readStream.table("transformed_orders")
    return df
```

Observations:
- Dry run draws **staging → transformed (view) → aggregated** automatically.
- `staging_orders` reads from the **source schema** (so fully qualified); the others read by name from **this pipeline** (no schema needed).
- **Lineage is a free by-product.** You don't say "first staging, then transformed". The reads imply it.

### Using explorations to preview data
To decide what transformation to write you need to *see* the data. A transformation file can't display data, so you use the **explorations** notebook:

```python
df = spark.read.table("sdp_catalog.source.orders")
display(df)
```

- That notebook is **not part of the run** (not source code), so dry runs don't execute it and don't waste resources.
- It needs compute. If the notebook and the pipeline fight for the same free compute you may get a *maximum number of retries* error; stop one, or look at sample data from the Catalog page instead.
- Don't put it into the source code folder; otherwise it *would* be executed.

### Error-reading practice
The best way to learn the editor is to read the errors. Typical ones in this part:
- table or view not found → check catalog/schema/name spelling (and whether you need a fully qualified name),
- column not found → you referenced a column that isn't in the schema (for example a "unit price" column that doesn't exist),
- a missing import (for example `sum` or a PySpark function),
- wrong decorator name after switching dataset type.
Use **Diagnose error** or the error panel, fix, dry run again.

---

## 10. Part 3 revision checklist and interview-style questions

1. What is the 3-step recipe of a dataset function, and what does the decorator do?
2. If you omit `name=`, what's the dataset name? What is the recommended practice?
3. How does SDP know that `enr_sales` depends on `src_sales`? (it reads it by name)
4. Why is `live.` no longer needed? What does `read.table("src_sales")` expand to?
5. Which datasets store data and which don't? (ST and MV store; views don't)
6. Explain MV vs streaming table with the 10 + 15 record example. (MV: batch, 25 conceptually, incremental when possible. ST: only the 15 new, exactly once.)
7. "Output records 6, but incremental": what does that mean?
8. Why is the MV described as "often incremental"? When might it recompute everything?
9. Why can an MV read a streaming table but a streaming table cannot read an MV?
10. In the stateful aggregation demo, why were there 4 rows and not duplicates after adding rows for the same dates?
11. What decides batch view vs streaming view?
12. Why dry run first?

**Next up: Part 4**: the special flows and rules: **append flow** (many sources, one table), **Auto CDC** (SCD type 1 and 2 in a few lines), **expectations** (data quality actions: warn, drop, fail) and **parameters** (dynamic tables from configuration).
