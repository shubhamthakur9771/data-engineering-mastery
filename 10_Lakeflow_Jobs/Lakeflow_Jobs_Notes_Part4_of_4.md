# Databricks Lakeflow Jobs – Revision Notes
## Part 4 of 4: SQL Values, Real-Time Ingestion Scenario, Mapping Table, Alerts, Scheduling & Triggers, Task Types, Job Parameters, Compute, Notifications

> **Series map**
> - Part 1 – Concepts (done)
> - Part 2 – Free Edition setup, first job, run-if, if/else (done)
> - Part 3 – Loops, dynamic values, task values, repair run (done)
> - **Part 4** – SQL values, real-time scenario, mapping table, alerts, scheduling, task types, parameters, compute, notifications *(this file – final)*

---

## 1. Passing values with SQL (parameters in, output out)

Notebooks used `dbutils` for task values. But what about **SQL**? You can't use `dbutils` inside SQL. Two directions to handle:
1. **Pass a value *into* a SQL task** (dynamic parameter).
2. **Use the *output* of a SQL task** in another task (e.g. a notebook).

### Setup
1. **Catalog:** Catalog → Create catalog → name it `db_jobs` (use the default schema `default` – don't create extra things and waste resources).
2. **SQL file (not a query!):** Workspace → Create → **File** → e.g. `first file.sql`.
   - There is a difference between a **query** and a **file** in Databricks. Queries don't work well with Lakeflow Jobs for dynamic values: **a SQL *query* task only accepts hard-coded (static) values**, while a **SQL *file* task lets you use dynamic content**. That's why SQL files are preferred here. (Maybe the query option will get this feature in future.)
3. Create a demo table and insert data (always use the full name `catalog.schema.table`):
   ```sql
   CREATE TABLE db_jobs.default.orders (id INT, ... , status STRING, total_amount ...);
   INSERT INTO db_jobs.default.orders VALUES (...), (...), (...), (...);   -- 4 records
   ```
   (Columns seen later in the output: id, customer id, order date, status, total amount.)

### Parameterized SQL
- Write a select with a **parameter marker** instead of a hard-coded value:
  ```sql
  SELECT * FROM db_jobs.default.orders WHERE id = <parameter>;
  ```
  Using the parameter marker syntax creates an **input box** (just like a widget in a notebook). *(The exact marker syntax wasn't clearly visible in the video – Databricks named parameters are written with a colon prefix, e.g. `:order_id`. The parameter in the demo was called "where id".)*
- Typing `1` in the box and running returns order id 1.

### Making the value dynamic in the job
1. Edit **notebook X**: besides `total_records`, set **another key** (you can set multiple keys):
   ```python
   order_id = 1          # or 2 / 3
   dbutils.jobs.taskValues.set(key="order_id", value=order_id)
   ```
2. In the job: **task X** (notebook) runs first.
3. Add a task, search "SQL" → you'll see **SQL query** and **SQL file** options. Sometimes only "SQL query" shows – click it and change **SQL task → File**. Name it e.g. `sql query Q`.
   - **Path:** `intermediate/first file.sql`
   - **SQL warehouse:** the only one available
   - **Depends on:** task X
   - **Parameter:** the SQL parameter name, value = dynamic reference: **`{{tasks.task_X.values.order_id}}`** (key is now `order_id` instead of `total_records`). Because it's a *file*, you get the dynamic-content option.

### Using the SQL result in a notebook
- Create **notebook SQL** with a widget:
  ```python
  dbutils.widgets.text("sql_output", "")
  print(dbutils.widgets.get("sql_output"))
  ```
- Add a task `SQL output` (notebook) with parameter `sql_output` and value:
  **`{{tasks.sql_query_Q.output.rows}}`**
  - **Notebooks use `.values`; SQL tasks use `.output`.** You don't have to memorize – use the dynamic value reference button and scroll.
- **What you get:** `output.rows` returns the result as a **list (array) of dictionaries** – one dictionary per row, with **column names as keys** (customer id, id, order date, … ) and values as values. (If you want only the first row, there's an option like `output.first_row`. Explore the other options.)
- Run it: the SQL task shows the row for order id **1** (value passed dynamically), and the notebook prints the list of dictionaries.

---

## 2. Real-time scenario: dynamic ingestion with an array + For Each

This is likely your **day-to-day activity** with Lakeflow Jobs.

### The problem
- A source has several files: file 1, file 2, file 3 …
- You need **one notebook** that loads each file. Writing code per file is fine for 3 files, but not for **300 files** – you can't repeat code 300 times.

### The idea
1. Create an **array of dictionaries**, each dictionary holding key–value pairs (e.g. `{"file_name": "file1"}`).
2. Feed that array as the input to a **For Each** loop.
3. The loop passes **one dictionary at a time** to the notebook, which uses `file_name` to read/write dynamically.

In Python terms: `for i in array: i.file_name` – in Databricks you use **`input.file_name`** instead of `i.file_name`.

### Prepare data
- Folder `advanced` in the workspace.
- **Catalog → db_jobs → default → create Volume** named `raw_data` (just follow the steps; volumes aren't explained in depth).
- Upload the **three parquet files** (`orders`, `products`, `regions`) into the volume. (They were downloaded from the author's GitHub repo – download individual files or the entire repo as a ZIP via Code → Download ZIP.)

### Notebook `ingest`
```python
dbutils.widgets.text("file_name", "")
file_name = dbutils.widgets.get("file_name")

df = (spark.read.format("parquet")
      .load(f"/Volumes/db_jobs/default/raw_data/{file_name}.parquet"))   # path via Volumes browser: insert a file to get the path

(df.write.format("delta").mode("overwrite")
   .save(f"/Volumes/db_jobs/default/raw_data/sync/{file_name}"))
```
Notes:
- Parquet doesn't need `header` options – everything it needs is in the file.
- Get the volume path by expanding Volumes in the side panel and inserting a file (path comes in double quotes). Then **replace the file name with a variable** using an **f-string** – because it must be dynamic.
- Pass **file names without extension** (good practice – folder names would be messy otherwise). Output goes to a `sync` folder, one sub-folder per file.

### Notebook `array`
```python
file_names = [
    {"file_name": "orders"},
    {"file_name": "products"},
    {"file_name": "regions"},
]
dbutils.jobs.taskValues.set(key="file_names", value=file_names)
```

### Job
1. **Task `array`** – notebook `advanced/array`. No dependency, no parameter.
2. **Task For Each** (e.g. `dynamic ingestion`):
   - Earlier the input was hard-coded; now use **`{{tasks.array.values.file_names}}`**.
   - Question: does it come as an array or as a string? → **As an array** (it keeps the exact data type – list stays list, integer stays integer). Only **widget parameters** give you string forms; task-value references do not.
3. **Inner task** (looped task): notebook `ingest`, with parameter `file_name` = **`{{input.file_name}}`** (use the dynamic reference helper → `input` → key `file_name`).
4. Enable **Performance optimized**, run.
- Without concurrency, iterations run **one after another** (first scheduled → done, second scheduled …).
- Verify: Catalog → db_jobs → default → raw_data → `sync` → folders **orders, products, regions** exist. ✔

---

## 3. Using a mapping table instead of a notebook array (recommended for larger setups)

**Why:** A notebook is a poor place to store a big mapping list. It's hard to maintain, you can't easily do DML on it, and it's not handy for thousands of files. A **table** is the right place.

### Create the mapping table
In a SQL **query** (or file) – e.g. named `mapping table`:
```sql
CREATE TABLE db_jobs.default.mapping (file_name STRING);
INSERT INTO db_jobs.default.mapping VALUES ('orders'), ('products'), ('regions');
```
Gotcha: if you see an error about **Hive metastore / legacy access** – in the SQL **query editor** pick the **catalog (db_jobs) and schema (default)** from the selector at the top (queries need their context set that way; SQL **files** handle DDL/DML more comfortably).
- *Queries are good for SELECT (DQL); for DDL/DML the author prefers SQL files – both work with jobs.*

Then replace the content with:
```sql
SELECT * FROM db_jobs.default.mapping;
```
**Save the query** (and give it a clear name) – otherwise the job fails with *"Query text cannot be empty / bad request"*.

### Update the job
1. Add a new **SQL query task** named `sql array`, pointing to the `mapping table` query, with the SQL warehouse; **remove its dependency** so it's the first task.
2. Change the **For Each** task: **depends on `sql array`**, input **`{{tasks.sql_array.output.rows}}`**, set **concurrency** (e.g. 4–5) so iterations run together.
3. Delete the old `array` notebook task (you must first remove references to it, otherwise it complains about invalid references).
4. To prove it, the author changed the output folder to a new `sync SQL` folder to see fresh results.
- Run: the 3 iterations are scheduled **together** (thanks to concurrency).
- It returns the **same array of dictionaries** the notebook returned – each dictionary has the column name as key. Nothing special; the loop works exactly as before.
- Verify: `sync SQL` has the three folders. ✔

---

## 4. Alerts (SQL alerts)

Found under **Alerts** (or **+ New → Alert**). Use the **modern alert**, not the *legacy* alert (legacy will be deprecated soon).

Alerts can be positive or negative: failures, successes, target achievements (e.g. "revenue crossed $1 million").

### Create an alert
1. **Alerts → Create alert.**
2. Write a query that returns a **single value**, e.g.
   ```sql
   SELECT SUM(total_amount) AS total_revenue FROM db_jobs.default.orders;
   ```
   Run it to preview.
3. **Condition:** pick the column `total_revenue`, operator **≥ (greater than or equal)**, value e.g. **300** (static value; there are other options like min/max).
4. **Notification:** choose who gets notified. To see destinations: **Settings → Notifications → Manage → Add a destination** (your own account email appears once set up).
5. **Schedule** it (daily/weekly/monthly) to keep KPIs monitored.
6. Click **Create**. (Not created in the demo to save resources.)

> The alert itself can also be **a task inside a job** – "SQL alert" is one of the task types, so you can orchestrate it.

---

## 5. Scheduling & triggers

Once a job is ready, you won't run it manually every day. **Schedule it.**

1. Rename the job (e.g. `job data ingestion`).
2. Job page → right-side panel (expand via the three dots/button) → **Schedules & triggers → Add trigger**.

### Trigger types
| Type | Meaning |
|---|---|
| **Scheduled** | Run on a time schedule. Simple (e.g. every day) or **Advanced** (e.g. every day at 9:30 AM). You can see/use the **cron syntax** if you like. |
| **File arrival** | Run the job when a **file arrives** in a configured location in your data lake. Same idea as **storage events in Azure Data Factory**. Needs a data lake, permissions and setup – **not possible in Free Edition**, but you should know it exists (see docs). |
| **Continuous** | Always keeps one active run: a new run starts as soon as the previous one finishes (or if none exists). Similar to **Spark Structured Streaming continuous mode**. Still rare today; likely more common later. |

The two popular ones: **Scheduled** and **File arrival**.
(The demo didn't save a schedule to avoid consuming resources.)

---

## 6. Task types recap (Add task dropdown)

| Task type | Notes |
|---|---|
| **Notebook** | Covered |
| **SQL query / SQL file** | Covered |
| **Python script** | Very similar to notebook |
| **SQL alert** | Create alert and orchestrate it in the job |
| **ETL pipeline (Declarative / Delta Live Tables)** | You can schedule ETL pipelines inside jobs (see the separate declarative-pipelines video) |
| **Run Job** | Job inside a job |
| **dbt, Power BI** | Available |
| **Python wheel, JAR** | No need to cover here |
| **Clean room** | Not for developers – for senior decision-makers. Two organizations can **securely collaborate** (share data, notebooks, resources) to build a proof of concept |
| **Dashboard** | Refresh a dashboard / its dataset (analysts build dashboards; you can orchestrate refreshes) |
| **If/else, For each** | Covered |
| **Git source** | Not covered in this course |

---

## 7. Other job-level settings

### Job parameters
- Parameters defined at the **parent (job) level**, which any task can use.
- So far we defined parameters **inside each task**. Sometimes you define all parameters once at the job level and pass them to subsequent activities.
- Entirely **design/requirement dependent** – use if you want, not mandatory.

### Compute
- So far **serverless compute** is used.
- **Job compute** = compute that runs your job and **automatically stops** afterwards.
- With serverless in Free Edition there are no other options; in your own cloud Databricks instance you'll have more options.

### Job notifications
- Job-level: **Edit notification → Add notification**, choose destination (email, etc.; type the email address, e.g. your organization's alert mailbox).
- Triggers for notification: **on start, on success, on failure, on duration** (e.g. the job takes longer than expected – a very handy alert).
- Contrast with ADF: needs logic apps (easy to set up, but messier). In Databricks it's very convenient.

---

## 8. Final wrap-up

- After this course you should be able to build **any complex Databricks job** with confidence.
- **Practice is essential:** watch → do the same on your own → do it again → if errors/failures happen, redo until it works → revisit the video again and again.

---

## 9. Quick revision checklist (Part 4)

- [ ] SQL **file** tasks accept dynamic values; SQL **query** tasks only static values.
- [ ] Notebook tasks → `{{tasks.<task>.values.<key>}}`; SQL tasks → `{{tasks.<task>.output.rows}}` (also `first_row` etc.).
- [ ] `output.rows` = **list of dictionaries** (column name → value).
- [ ] Real-time pattern: **array of dictionaries → For Each → inner notebook using `{{input.<key>}}`**.
- [ ] Task-value references keep **data types** (arrays stay arrays); widgets are always strings.
- [ ] Prefer a **mapping table** over a notebook array for maintainability (DML, large lists). Save the query! Set catalog/schema in the query editor.
- [ ] Set **concurrency** (10–20 max) to run iterations in parallel.
- [ ] Use **modern alerts** (not legacy); alerts can be tasks in jobs.
- [ ] Triggers: **Scheduled**, **File arrival** (like ADF storage events), **Continuous**.
- [ ] Job parameters, serverless/job compute, job-level notifications (start/success/failure/duration).
- [ ] Practise everything repeatedly – watch, build, break, repair.

**End of notes (4/4).** If you'd like, I can also make a one-page cheat sheet combining all syntax and settings.
