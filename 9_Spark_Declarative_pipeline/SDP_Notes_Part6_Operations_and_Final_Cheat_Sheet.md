# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 6 of 6: Operating It, Shipping It, and the Final Cheat Sheet

> **Where we are:** You can build pipelines. This last part covers what happens *after* the build: monitoring, development vs production, notifications, settings in JSON/YAML, configuration, scheduling, jobs and deployment. It ends with a single-page cheat sheet, a troubleshooting table and interview-style questions for the **whole** course.

---

## 1. Monitoring a pipeline

You don't need extra tools; monitoring is built in.

### 1.1 Where to look
1. Go to **Jobs & Pipelines** from the left sidebar.
2. Click your pipeline. You'll see a **canvas** showing the DAG with the **latest run**.

### 1.2 What the canvas tells you
- Each node shows what happened in the **latest run**: records **processed**, **written** or **upserted**.
  - Example from the capstone's incremental run: staging nodes showed **2** records processed; the upserted tables showed **2** or **4 upserted**; the fact table was an upsert; the materialized view processed **all** its records (as it's a batch object).
- **Click any node** and a side panel opens with tabs:
  - **Data**: preview of the output.
  - **Columns / Schema**: the schema.
  - **Table metrics**: records written/upserted, dropped, warnings, failed.
  - **Expectations**: each rule and the **percentage met** (for clean data, 100%), which is why all data flowed downstream.
  - **Performance**: how long it took and so on.
  - **Flows**: the flow and its **type** (for example **append**).
- **Edit pipeline** takes you back to the editor (the file-based UI from Part 2) to change code.
- Event-log style details (like the "planned refresh" JSON that told us if an MV refresh was incremental in Part 3) are also available from the run details.

### 1.3 Job runs
- **Data Engineering → Job runs** is a monitoring tab for **jobs** (and for pipelines embedded in jobs). If you've no jobs, it's empty.
- To monitor **one specific pipeline** independently, open the pipeline itself: all its **event logs and history** are listed there.

> **Compare:** this is the equivalent of the ADF monitor tab for pipeline runs, except that it is **row-level aware** (rules met, records upserted, dropped) as a side effect of the declarative model.

---

## 2. Development vs production mode

On the pipeline page there is a **Development / Production** switch.

| Mode | Behaviour | Use for |
|---|---|---|
| **Development** (default while building) | Keeps the compute **up and running** between runs, so each test run starts fast | While you're writing and debugging |
| **Production** | Does **not** keep resources up and running; tears them down after the run | When the code is finished and you push it live |

**Rule:** don't switch to production while developing. You'd spend your time waiting for resources to start on every debug cycle. Switch only when the code is final.

---

## 3. Pipeline settings (the same page as in the editor)

Open **Settings** on the pipeline page (it's the same settings you saw in the editor).

### 3.1 Notifications
- Scroll to **Notifications → Add notification**.
- Add **email recipients** (for example your personal address) and choose to be notified when the pipeline **fails**.
- **Built-in, no extra services.** Save and you're done.

> **Compare:** like configuring failure alerts on an ADF pipeline or an Airflow `email_on_failure`, but part of the pipeline's own settings.

### 3.2 Settings as UI, JSON and YAML
- Everything you set in the UI is also stored as **JSON** and as **YAML**. You can switch views in settings. YAML is the one mostly used.
- **YAML basics** (it's worth a 10 to 15 minute crash course):
  - **key: value** pairs,
  - **lists** use a hyphen prefix on each item,
  - it looks like JSON but isn't JSON.
- YAML is becoming popular everywhere declarative frameworks appear (dbt, DLT, CI/CD...), so be comfortable reading it.
- The pipeline's catalog and schema live in this configuration. That is what lets you **point the same code at another environment** (see section 6).

### 3.3 Configuration (parameters)
- **Settings → Configuration** takes key/value pairs (Part 4).
- **Everything is converted to a string.** A dictionary-looking value is a string dictionary; a list is a string list. Convert in code (`ast.literal_eval`, JSON parsing, `split`).
- No limit on how many parameters you add, though you'll rarely need many.

---

## 4. Scheduling a pipeline

Once development is complete, you don't want to click **Run pipeline** by hand.

1. Click **Schedule** on the pipeline page.
2. Choose the frequency (every day, every hour... depending on your requirement and performance needs).
3. Click **Create**. The pipeline now runs on its own.

You can also use a schedule temporarily, for example for testing.

---

## 5. Jobs: orchestrating pipelines with other work

### 5.1 Putting a pipeline inside a job
1. **Jobs & Pipelines → Create → Job** (not "ETL pipeline" this time).
2. Name the job and **add a task**. Choose the task type **Pipeline** (ETL pipeline) and pick your pipeline.
3. Optionally set **retries** (for example 2) and confirm.
4. **Create task.** Now the pipeline is part of the job.

You can then add more tasks: SQL scripts, notebooks, wheel tasks, **other pipelines**. The job orchestrates and schedules them all.

### 5.2 Job vs pipeline (a favourite confusion)
- **ETL (declarative) pipeline:** only your data engineering objects: **streaming tables, materialized views, views**. A focused subset.
- **Job:** the **orchestration** layer: it can contain pipelines, SQL scripts, notebooks, wheel tasks... anything.

Use a pipeline if you only need to build the datasets. Use a job when you need to combine several kinds of tasks (a real orchestration of the whole workload).

> **Compare:** think of the declarative pipeline as one *activity* and the job as the ADF-style *pipeline/orchestrator* that sequences activities, handles retries and schedules.

**Pointers:** Databricks Lakeflow Jobs is a topic of its own (the UI was redesigned around the time of recording; you may see an old/new UI toggle). The course only hints at this.

---

## 6. Deploying across environments (asset bundles)

The code uses one catalog and one schema (the ones in settings). To promote it to **QA or production**:
- Use **Databricks Asset Bundles**, the recommended way to deploy to multiple environments.
- You change the configuration (for example catalog, schema) in the **YAML file** per environment, and deploy the same code to each.
- The course points to a dedicated asset bundles course for this and says that the YAML pipeline file is the thing used to deploy to multiple environments.

> **Compare:** this is the CI/CD side: the same code promoted through environments by changing only config, like environment-specific variables in an ADF CI/CD flow.

---

## 7. Practical tips for the Free Edition

- **Keep only one pipeline at a time.** If you want a new one, delete the existing one (creating several can fail and resources run out).
- **Turn off the SQL warehouse** when you aren't using it.
- **Don't open too many tabs/notebooks.** Intermittent "maximum number of retries" errors usually mean the compute is shared by too many things; rerun or wait 15 to 30 minutes.
- If resources are exhausted, wait 30 to 60 minutes.
- **Dry run first**, always.

---

## 8. One-page cheat sheet for the whole course

### 8.1 Concepts in a line
| Term | One-liner |
|---|---|
| **SDP / DLT / Lakeflow declarative pipelines** | Declare *what*; the framework handles *how* (order, incrementality, optimisation) |
| **Flow** | Read → transform → write to a target dataset (batch or streaming) |
| **Dataset** | A queryable output of a flow: streaming table, materialized view, temporary view (and sink) |
| **Pipeline** | A DAG of flows and datasets, built automatically from what each dataset reads |
| **Streaming table** | Streaming target, exactly-once (idempotent), append-only sources, only new rows |
| **Materialized view** | Batch result stored; refreshed *often incrementally*, always correct |
| **Temporary view** | Query only; batch or streaming depending on `read`/`readStream`; no storage |
| **Sink** | Write straight to external storage |
| **Append flow** | Many sources, one streaming table |
| **Auto CDC** | Upserts / SCD 1 and 2 in a few lines (Databricks only) |
| **Expectations** | Row-level SQL rules with warn / drop / fail |

### 8.2 API cheat sheet (new `dp` style vs old `dlt`)
| Task | `dp` (newer) | `dlt` (older) |
|---|---|---|
| Import | `from pyspark import pipelines as dp` | `import dlt` |
| Streaming table | `@dp.table` + `readStream` | `@dlt.table` + `readStream` |
| Materialized view | `@dp.materialized_view` + `read` | `@dlt.table` + `read` |
| Temporary view | `@dp.temporary_view` | `@dlt.view` |
| Empty streaming table | `dp.create_streaming_table(...)` | `dlt.create_streaming_table(...)` |
| Append flow | `@dp.append_flow(target=...)` | `@dlt.append_flow(target=...)` |
| Auto CDC | `dp.create_auto_cdc_flow(...)` | `dlt.create_auto_cdc_flow(...)` / earlier `apply_changes` |
| Expectations | `@dp.expect_all`, `..._or_drop`, `..._or_fail` | same names on `dlt` |
| Reference another dataset | `spark.read.table("name")` or `readStream.table("name")` | needed `live.name`, no longer needed |

### 8.3 Decision guide
```
Need only NEW rows, exactly once?          → Streaming table (readStream)
Need a stored, always-correct result,
  aggregates, history-wide answers?         → Materialized view (read)
Need a step with no storage?                → Temporary view (batch or streaming by read type)
Many sources into one table?                → Empty streaming table + append flows
Upsert / dedupe by key?                     → Auto CDC, type 1
Keep history of changes?                    → Auto CDC, type 2
Bad rows?                                   → Expectations: warn / drop / fail
Dynamic names / values?                     → Configuration + spark.conf.get (+ convert the string)
Run on a schedule?                          → Schedule button, or put the pipeline in a job
Several kinds of tasks together?            → Job with a pipeline task
Deploy to QA/prod?                          → Asset bundles + YAML config
```

### 8.4 Compatibility rules
- **MV can read a streaming table; a streaming table cannot read an MV** (MV isn't append-only).
- **A streaming table can't build on a source that gets updated** (for example an upserted table). Read the **view** that feeds it instead.
- **Aggregations change results** → use a **materialized view** (or accept stateful streaming behaviour).
- Everything in the **source code folder** runs. Comment out what you don't want.

### 8.5 The "seven golden rules"
1. Dry run first.
2. Match the read type to the dataset: `readStream` for streaming table/view, `read` for MV/batch view.
3. Fully qualify tables outside the pipeline's default schema; use plain names inside it.
4. One object per file, one folder per layer, consistent names.
5. Rename/move files only from the assets browser.
6. Gold reads silver **views**.
7. Test with incremental data and read written/upserted metrics.

---

## 9. Troubleshooting table (every real error from the walkthroughs)

| Symptom | Likely cause | Fix |
|---|---|---|
| Graph "unavailable", "table or view cannot be found" | Typo in a table name, or wrong schema | Correct the name; fully qualify tables outside the pipeline schema; dry run again |
| Extra objects appear in the graph | Other files in the source folder are also evaluated | Comment them out (`Ctrl + /`) |
| "Pipeline expected to have at least one table" | Active files define nothing | Uncomment/activate a file that defines a dataset |
| "Cannot have multiple queries/datasets with the same name" / "found duplicate table" | Cloned file with a name not changed | Rename target/name uniquely |
| Column not found | Typo (for example `products_id`) or an AI-suggested column that doesn't exist | Fix the column name; check the schema first |
| "Unsupported operand" in an aggregation | Missing import such as `sum` | Import the function; use Diagnose error |
| Merge needs sequencing information | Wrong `sequence_by` column name (`last_updates`) | Use the real column |
| Missing key argument in Auto CDC | `keys` forgotten | Add `keys=[...]` |
| Flow fails: "violated expectation" | `expect_all_or_fail` met bad data | Intended; switch to drop/warn or fix the data |
| Source insert fails with "not enough data columns" | Left a column out of the insert | Provide `null` explicitly |
| "Maximum number of retries exceeded" | Shared free compute overloaded | Rerun, detach notebooks, wait 15 to 30 minutes |
| Resources exhausted | Heavy usage on Free Edition | Wait 30 to 60 minutes; turn off SQL warehouse |
| Tables missing in catalog after creating them | Catalog/schema not selected in the SQL editor | Select them and run again (refresh the catalog) |
| Settings/UI look different from the notes | New editor not enabled | Enable the Lakeflow pipeline editor in Settings → Developer |

---

## 10. Interview-style Q&A (whole course)

**1. What is declarative programming here, and how does it differ from imperative Spark?**
You describe the transformations; the framework chooses the execution plan and handles partitions, caching, scheduling and order. Imperative means you control (and worry about) the how.

**2. DLT vs Lakeflow declarative pipelines vs SDP?**
Same family. DLT is the original (and popular) name; Lakeflow/Databricks Declarative Pipelines is the product built on it; SDP is the open-source Apache Spark version. New APIs and syntax exist, so it's more than a rename.

**3. Name the benefits.**
Built-in quality checks, automatic dependency management, incremental processing, unified batch and streaming, simple Python/SQL, built-in monitoring/notifications.

**4. Flow, dataset, pipeline?**
Flow = read + transform + write; dataset = queryable output (streaming table, materialized view, temporary view, sink); pipeline = DAG of them.

**5. Streaming table vs materialized view?**
Streaming table: streaming target, exactly-once, only new rows, append-only sources. MV: batch result store, refreshes often incrementally but decides on its own whether to recompute; always correct.

**6. How does SDP know the execution order?**
From what each dataset reads. A dataset that reads another by name creates a dependency edge; the DAG is built from these.

**7. What is a temporary view's use? Batch vs streaming view?**
Transformation step without storage and cleaner lineage. `read` makes a batch view, `readStream` makes a streaming view.

**8. Why can't a streaming table read from a materialized view?**
MV isn't append-only; it can change.

**9. What is "output records 6 but incremental"?**
The MV outputs its whole result, but only the new rows were actually processed.

**10. Append flow vs union?**
Append flow routes independent streams into one table, each processing only its own new data; union needs coordination and loses independent cadence.

**11. What does Auto CDC do, and which parameters are required?**
Upserts and SCD handling for streaming data: `target`, `source`, `keys`, `sequence_by`, `stored_as_scd_type`.

**12. SCD1 vs SCD2?**
1 overwrites (no history); 2 keeps history with start/end validity, expiring old rows and adding new ones.

**13. Why a transient view between source and Auto CDC?**
A clean place for transformations and an append-only source for downstream streaming consumers.

**14. Expectations: actions and where you put them?**
Warn (keep + log), drop (remove failing rows), fail (stop). Use `expect_all...` decorators with a rules dict; for empty streaming tables pass them to `create_streaming_table`.

**15. How do parameters work and what's the catch?**
Pipeline configuration + `spark.conf.get`; values are strings so you must convert them.

**16. Pipeline vs job?**
Pipeline: only datasets. Job: orchestration of many task types, including pipelines.

**17. Development vs production mode?**
Development keeps compute running for fast iteration; production releases it.

**18. How would you deploy to several environments?**
Asset bundles with YAML configuration per environment.

**19. Which parts are Databricks-only (as recorded)?**
Auto CDC for sure; expectations were unclear in open source at that time.

**20. How do you test a pipeline end to end?**
Load initial data, run, add new and changed rows, run again, check written/upserted metrics, the SCD2 history and the business view.

---

## 11. What to do next

- **Re-run the whole project yourself** and change things: add a third region, add a rule, add a column to a dimension and look at the history.
- **Re-read the parts you found hardest** (the Auto CDC and incremental behaviour parts for most people). The material is dense; second and third passes are where it sticks.
- **Build more projects** with the same pattern; two or three solid ones make the skill real.
- **Learn the surrounding pieces:** YAML, asset bundles for deployment, and Lakeflow Jobs for orchestration.
- Keep an eye on the docs: the open-source pipelines package and its feature set were still growing at the time of recording.

---

## Full course map (all six parts)

| Part | File | Topics |
|---|---|---|
| 1 | Foundations | Names, Spark recap, declarative idea, benefits, flows/datasets/pipelines |
| 2 | Workspace and project structure | Free Edition, settings, editor, folders, run/dry run |
| 3 | Datasets hands-on | Streaming tables, MVs, views, incremental experiments, rules |
| 4 | Flows, CDC, expectations, parameters | Append flow, Auto CDC (SCD 1/2), data quality, config |
| 5 | Capstone | Sales data warehouse: bronze, silver, gold, business view, validation |
| 6 | Operations and cheat sheet | Monitoring, modes, notifications, schedule, jobs, deployment, Q&A |

**That's the end of the notes.** If you'd like, I can also turn the cheat sheet and the interview questions into a separate single-page revision file, or build a quiz from all six parts.
