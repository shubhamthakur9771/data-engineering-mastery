# Databricks notebook source
# MAGIC %md
# MAGIC # D1 Practice Notebook — Databricks Platform Fundamentals & Compute
# MAGIC ### Databricks Certified Data Engineer **Associate** — Domain 1 Practice
# MAGIC
# MAGIC This notebook gives you **20 hands-on workspace tasks** + **10 exam-style MCQs**, built directly on the D1 study guide (`D1_Databricks_Platform_Fundamentals_and_Compute.md`).
# MAGIC
# MAGIC ## How to use this notebook
# MAGIC - **Run the Setup cell first** — it creates the sample dataset used across tasks.
# MAGIC - Every task has: **Environment Tag → Dataset (if needed) → Question → Hint → Expected Output → an empty code cell for you to solve it in.**
# MAGIC - Tasks that are **not runnable** (paid-tier-only or account-admin-only features) are converted into **MCQs with the answer + explanation already given**, per your instructions — nothing is skipped.
# MAGIC - Tags used throughout:
# MAGIC
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 `[FREE EDITION]` | Runs as-is on **Databricks Free Edition** (serverless notebooks + SQL) |
# MAGIC | 🟡 `[LOCAL]` | Runs on your **local PySpark + Jupyter** setup |
# MAGIC | 🔵 `[LOCAL CLI → DATABRICKS]` | Runs in your **local terminal** (Databricks CLI / subprocess) but talks to your Databricks workspace |
# MAGIC | 🟣 `[MANUAL UI + VERIFY]` | Core action is a **Databricks UI click-task**; the code cell verifies it |
# MAGIC | 🔴 `[THEORY / PAID-TIER — MCQ]` | Not runnable in Free Edition or locally — tested as an MCQ instead |
# MAGIC
# MAGIC > ⚠️ Replace `YOUR_CATALOG`, workspace URLs, tokens, and file paths with your own values wherever you see them. Never commit real tokens/passwords into a notebook you push to Git.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup — Sample Dataset (run this first)
# MAGIC `[LOCAL]` and `[FREE EDITION]` — this cell works unchanged in **both** environments.
# MAGIC
# MAGIC We simulate a small `orders` dataset (since you can't literally "upload a file" from inside a notebook cell). It writes a local CSV you can then push into a Databricks Volume for the Free-Edition tasks, or read directly for the local tasks.
# MAGIC

# COMMAND ----------

# SETUP — run this first. Works locally AND on Databricks Free Edition unchanged.
import csv
import os

local_path = "/tmp/orders_sample.csv" if os.name != "nt" else "orders_sample.csv"

rows = [
    ("order_id", "customer_id", "order_date", "amount", "status"),
    (1, 101, "2024-06-01", 250.50, "COMPLETED"),
    (2, 102, "2024-06-01", 75.00, "COMPLETED"),
    (3, 101, "2024-06-02", 120.25, "CANCELLED"),
    (4, 103, "2024-06-03", 500.00, "COMPLETED"),
    (5, 104, "2024-06-03", 60.10, "PENDING"),
    (6, 102, "2024-06-04", 310.75, "COMPLETED"),
    (7, 105, "2024-06-04", 45.00, "CANCELLED"),
    (8, 103, "2024-06-05", 220.00, "COMPLETED"),
]

with open(local_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerows(rows)

print(f"Sample dataset written to: {local_path}")


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 1 — Create a local SparkSession (All-Purpose cluster equivalent)
# MAGIC `[LOCAL]`
# MAGIC
# MAGIC **Dataset:** `/tmp/orders_sample.csv` (from Setup cell)
# MAGIC
# MAGIC **Question:** Create a `SparkSession` using `local[*]` as the master (this is your local stand-in for an interactive All-Purpose cluster), name the app `d1_local_practice`, then read `orders_sample.csv` into a DataFrame with header inference and display the schema and row count.
# MAGIC
# MAGIC **Hint:** `SparkSession.builder.master("local[*]").appName(...).getOrCreate()`; use `spark.read.csv(path, header=True, inferSchema=True)`; `.printSchema()` and `.count()`.
# MAGIC
# MAGIC **Expected Output:** A schema showing `order_id: int, customer_id: int, order_date: date/string, amount: double, status: string`, and a row count of `8`.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 2 — Create Catalog & Schema in Unity Catalog
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** none required yet (structure only)
# MAGIC
# MAGIC **Question:** Using `%sql`, create a catalog named `lab_dev` (if it doesn't exist) and a schema `bronze` inside it. Then run `SHOW SCHEMAS IN lab_dev;` to confirm.
# MAGIC
# MAGIC **Hint:** `CREATE CATALOG IF NOT EXISTS lab_dev;` then `CREATE SCHEMA IF NOT EXISTS lab_dev.bronze;`. Remember the 3-level namespace: `catalog.schema.table`.
# MAGIC
# MAGIC **Expected Output:** `SHOW SCHEMAS IN lab_dev;` lists a row for `bronze` (and `information_schema`, which is auto-created in every catalog).
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 3 — Create a Managed Volume and Inspect It
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** none required yet
# MAGIC
# MAGIC **Question:** Create a **Managed Volume** named `raw_files` inside `lab_dev.bronze`, then use `dbutils.fs.ls()` on its path to confirm it exists and is empty.
# MAGIC
# MAGIC **Hint:** SQL: `CREATE VOLUME IF NOT EXISTS lab_dev.bronze.raw_files;`. Volume path format: `/Volumes/<catalog>/<schema>/<volume>/`.
# MAGIC
# MAGIC **Expected Output:** `dbutils.fs.ls("/Volumes/lab_dev/bronze/raw_files/")` returns an empty list `[]` (nothing uploaded yet).
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 4 — Upload the CSV into the Volume & Read It (DBFS-path vs FUSE-path edge case)
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** upload `orders_sample.csv` first (via UI drag-drop into the Volume, or `dbutils.fs.cp`)
# MAGIC
# MAGIC **Question:**
# MAGIC 1. Copy `orders_sample.csv` into `/Volumes/lab_dev/bronze/raw_files/orders_sample.csv` using `dbutils.fs.cp`.
# MAGIC 2. Read it with `spark.read.csv(...)` using the **`/Volumes/...`** path.
# MAGIC 3. Also open it with plain Python `open()` using the **same** `/Volumes/...` path (this works because Volumes are FUSE-mounted) and print the first line.
# MAGIC 4. Now try `open()` on a `dbfs:/...`-style path and observe/explain why it fails (plain `open()` needs the `/dbfs/...` FUSE-mount style, not the `dbfs:/` Spark-native style).
# MAGIC
# MAGIC **Hint:** `dbutils.fs.cp("file:/tmp/orders_sample.csv", "/Volumes/lab_dev/bronze/raw_files/orders_sample.csv")`. Remember: `dbutils.fs.*` uses `dbfs:/`-style paths, plain Python `open()`/`pandas` need the FUSE-mounted `/dbfs/...` or `/Volumes/...` style — mixing them up is a classic bug (see D1 §10 edge cases).
# MAGIC
# MAGIC **Expected Output:** Step 2 shows 8 rows read via Spark. Step 3 prints the CSV header line successfully via plain `open()`. Step 4 raises a `FileNotFoundError`/`OSError` because `dbfs:/...` is not a real OS path — only `/dbfs/...` or `/Volumes/...` are.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 5 — Create a Managed Delta Table
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** the DataFrame from Task 4
# MAGIC
# MAGIC **Question:** Write the orders DataFrame as a **Managed** Delta table `lab_dev.bronze.orders_managed` (do **not** specify a `LOCATION`). Then run `DESCRIBE EXTENDED lab_dev.bronze.orders_managed;` and find the `Location` field in the output — note that it points to a Databricks/UC-managed storage path, not your Volume.
# MAGIC
# MAGIC **Hint:** `df.write.format("delta").mode("overwrite").saveAsTable("lab_dev.bronze.orders_managed")`.
# MAGIC
# MAGIC **Expected Output:** Table created successfully; `DESCRIBE EXTENDED` shows `Type: MANAGED` and a `Location` under the catalog's managed storage root (something like `.../__unitystorage/catalogs/.../tables/...`), **not** under `/Volumes/lab_dev/bronze/raw_files/`.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 6 — Create an External Delta Table
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** the DataFrame from Task 4
# MAGIC
# MAGIC **Question:** Write the same DataFrame as an **External** Delta table `lab_dev.bronze.orders_external`, explicitly pointing its `LOCATION` at a path inside your Volume, e.g. `/Volumes/lab_dev/bronze/raw_files/orders_external_delta/`. Confirm with `DESCRIBE EXTENDED` that `Type` shows `EXTERNAL`.
# MAGIC
# MAGIC **Hint:** `df.write.format("delta").mode("overwrite").option("path", "/Volumes/lab_dev/bronze/raw_files/orders_external_delta/").saveAsTable("lab_dev.bronze.orders_external")`.
# MAGIC
# MAGIC **Expected Output:** `DESCRIBE EXTENDED lab_dev.bronze.orders_external;` shows `Type: EXTERNAL` and `Location: /Volumes/lab_dev/bronze/raw_files/orders_external_delta/`.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 7 — Edge Case: Drop External Table → Files Survive
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_external` from Task 6
# MAGIC
# MAGIC **Question:** Run `DROP TABLE lab_dev.bronze.orders_external;`, then use `dbutils.fs.ls("/Volumes/lab_dev/bronze/raw_files/orders_external_delta/")` to prove the underlying Delta files **still exist** on storage even though the table metadata is gone.
# MAGIC
# MAGIC **Hint:** Dropping an **External** table only removes the catalog pointer/metadata — the physical files at `LOCATION` are untouched.
# MAGIC
# MAGIC **Expected Output:** `SELECT * FROM lab_dev.bronze.orders_external` now fails with a "table not found" error, but `dbutils.fs.ls(...)` on the same path still shows Delta files (`_delta_log/`, `.parquet` part-files).
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 8 — Edge Case: Drop Managed Table → Files Deleted
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_managed` from Task 5
# MAGIC
# MAGIC **Question:** Capture the managed table's `Location` from `DESCRIBE EXTENDED` (Task 5) into a Python variable. Run `DROP TABLE lab_dev.bronze.orders_managed;`, then try `dbutils.fs.ls(<that captured location>)` and observe it now raises a "path does not exist" error.
# MAGIC
# MAGIC **Hint:** Use `spark.sql("DESCRIBE EXTENDED lab_dev.bronze.orders_managed").collect()` to programmatically pull the `Location` row **before** dropping.
# MAGIC
# MAGIC **Expected Output:** After `DROP TABLE`, `dbutils.fs.ls()` on the previously-valid managed location raises `FileNotFoundException` / "path does not exist" — proving Managed tables delete data on drop, unlike External tables (Task 7).
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 9 — Mixing Magic Commands (`%sql`, `%python`, `%md`) in One Workflow
# MAGIC `[FREE EDITION]` (also mostly `[LOCAL]` via `spark.sql()` instead of `%sql`, and native Jupyter `%run`/`%%time` magics)
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_managed` was dropped in Task 8 — re-create it quickly first, or reuse `orders_external`.
# MAGIC
# MAGIC **Question:** In three separate cells: (1) a `%sql` cell that runs `SELECT status, COUNT(*) AS cnt FROM lab_dev.bronze.orders_external GROUP BY status;`, (2) a `%python` cell that takes that result via `_sqldf` (Databricks auto-exposes the last `%sql` result as this Python variable) and converts it to a Pandas DataFrame, (3) a `%md` cell documenting your finding in one sentence.
# MAGIC
# MAGIC **Hint:** In Databricks, after any `%sql` cell, the DataFrame result is automatically available in Python as `_sqldf`. Locally, there's no `_sqldf` — you'd just chain `spark.sql(...).toPandas()` directly.
# MAGIC
# MAGIC **Expected Output:** A small Pandas DataFrame showing counts per `status` (`COMPLETED`, `CANCELLED`, `PENDING`), and one Markdown-rendered sentence summarizing it.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 10 — `%run` vs `dbutils.notebook.run()` (context sharing vs isolation)
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:**
# MAGIC 1. Create a second, tiny notebook in the same Workspace folder named `_helper_notebook` containing just one cell: `helper_value = "I came from %run"` and a second cell `dbutils.notebook.exit("I came from dbutils.notebook.run")`.
# MAGIC 2. In **this** notebook, run `%run ./_helper_notebook` in its own cell, then immediately print `helper_value` in the next cell — it should work (shared context).
# MAGIC 3. In a separate cell, run `result = dbutils.notebook.run("./_helper_notebook", 60, {})` and print `result` — then try printing `helper_value` again from *this* call's perspective and note it was **never set by this call** (isolated context; only the string passed to `dbutils.notebook.exit()` comes back).
# MAGIC
# MAGIC **Hint:** `%run` must be alone in its cell. `dbutils.notebook.run()` returns only the single string given to `dbutils.notebook.exit()` in the child notebook — it cannot return arbitrary Python variables.
# MAGIC
# MAGIC **Expected Output:** Step 2 prints `I came from %run` successfully. Step 3's `result` equals `I came from dbutils.notebook.run` (the exit-value string), proving `dbutils.notebook.run()` gives you an isolated, single-value return — not shared variables like `%run`.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 11 — Widgets: Declare, Get, and the "always returns a string" Edge Case
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_external`
# MAGIC
# MAGIC **Question:** Create a `text` widget `min_amount` (default `"100"`) and a `dropdown` widget `status_filter` (options `["ALL","COMPLETED","CANCELLED","PENDING"]`, default `"ALL"`). Read both with `dbutils.widgets.get()`, **cast `min_amount` to `float`**, and filter the orders DataFrame: `amount >= min_amount` and (if `status_filter != "ALL"`) `status == status_filter`. Print the filtered row count. Then demonstrate the edge case: try comparing the **uncast** string `min_amount` directly against a numeric column and observe the type error / wrong behavior.
# MAGIC
# MAGIC **Hint:** `dbutils.widgets.text("min_amount", "100")`; `dbutils.widgets.dropdown("status_filter", "ALL", ["ALL","COMPLETED","CANCELLED","PENDING"])`; `dbutils.widgets.get(...)` **always returns `str`** — you must `float()`/`int()` it yourself.
# MAGIC
# MAGIC **Expected Output:** With defaults (`min_amount=100`, `status_filter=ALL`), filtered count should be `6` (orders with amount ≥ 100). The uncast-string comparison either throws a type error or (in pandas/py) silently does string comparison — demonstrating why casting matters.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 12 — Local Equivalent of Widgets: `argparse`
# MAGIC `[LOCAL]`
# MAGIC
# MAGIC **Dataset:** `/tmp/orders_sample.csv`
# MAGIC
# MAGIC **Question:** Since `dbutils.widgets` doesn't exist locally, replicate Task 11's parameterization using Python's `argparse` (with sensible `default=` values so it also runs fine inside Jupyter, where `sys.argv` isn't a real CLI invocation — use `parser.parse_args([])` to force defaults inside a notebook). Filter the same way and print the row count.
# MAGIC
# MAGIC **Hint:** `parser.add_argument("--min_amount", type=float, default=100.0)`; `parser.add_argument("--status_filter", default="ALL")`; call `args = parser.parse_args([])` inside Jupyter so it doesn't try to parse the Jupyter kernel's own CLI args.
# MAGIC
# MAGIC **Expected Output:** Same result as Task 11's default case: filtered row count `6`. This is your local, script-based stand-in for Databricks Job task parameters → widgets.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 13 — `dbutils.secrets` and the Redaction Edge Case
# MAGIC `[FREE EDITION]`
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:**
# MAGIC 1. First, in a **local terminal** (not this notebook), create a secret scope and a secret using the Databricks CLI (see Task 14 for CLI setup): `databricks secrets create-scope --scope lab-scope` then `databricks secrets put --scope lab-scope --key demo-password` (enter any dummy value, e.g. `MySecretPass123`).
# MAGIC 2. Back in this notebook, read it with `dbutils.secrets.get(scope="lab-scope", key="demo-password")` and `print()` it directly — observe Databricks auto-redacts it as `[REDACTED]` in the output.
# MAGIC 3. Now demonstrate the **redaction-bypass edge case**: print the secret **reversed** (`secret_value[::-1]`) or base64-encoded, and observe it is **not** redacted, because Databricks' redaction is a literal string match.
# MAGIC
# MAGIC **Hint:** This is exactly the D1 §12 edge case — redaction is string-match based, so any transformation of the secret text evades the filter. **Never actually do step 3 with a real production secret** — this task is to *understand the risk*, not exploit it.
# MAGIC
# MAGIC **Expected Output:** Step 2 prints `[REDACTED]`. Step 3 prints the reversed/encoded string in plain text — proving the redaction filter can be bypassed by transforming the value, which is why secrets should never be manually printed/logged at all, redacted or not.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 14 — Install & Configure the Databricks CLI Locally
# MAGIC `[LOCAL CLI → DATABRICKS]`
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:** From your **local terminal** (you can shell out from this notebook using Python's `subprocess` for convenience, but this is fundamentally a terminal task): install the CLI, configure authentication against your Free Edition workspace using a Personal Access Token, then confirm it works by listing your home workspace folder.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```bash
# MAGIC pip install databricks-cli
# MAGIC databricks configure --token
# MAGIC # Host: https://<your-free-edition-workspace-url>
# MAGIC # Token: generate from User Settings > Developer > Access Tokens
# MAGIC databricks workspace ls /Users/<you>@example.com
# MAGIC ```
# MAGIC Remember: this stores credentials in `~/.databrickscfg` in **plaintext** — treat it like any other credential file.
# MAGIC
# MAGIC **Expected Output:** `databricks workspace ls ...` prints a list of your notebooks/folders in that path (e.g., this very notebook, once uploaded/synced).
# MAGIC

# COMMAND ----------

# You can shell out locally like this once the CLI is installed & configured:
import subprocess
# result = subprocess.run(["databricks", "workspace", "ls", "/Users/<you>@example.com"], capture_output=True, text=True)
# print(result.stdout)
# print(result.stderr)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 15 — Use the CLI to List Jobs (Automation Use Case)
# MAGIC `[LOCAL CLI → DATABRICKS]`
# MAGIC
# MAGIC **Dataset:** none (you'll create a Job in Task 16 first if none exist yet — order-wise, come back to this after Task 16 if the list is empty)
# MAGIC
# MAGIC **Question:** Run `databricks jobs list` from your terminal (or via `subprocess` here) and print the output. This demonstrates why the CLI matters for CI/CD: you could script "does a job named X already exist before creating a duplicate" checks.
# MAGIC
# MAGIC **Hint:** `databricks jobs list --output JSON` gives machine-parseable output you could load with `json.loads()` for real automation.
# MAGIC
# MAGIC **Expected Output:** A list (possibly empty before Task 16, populated after) of job names/IDs in your workspace, in JSON or table format depending on `--output`.
# MAGIC

# COMMAND ----------

import subprocess, json
# result = subprocess.run(["databricks", "jobs", "list", "--output", "JSON"], capture_output=True, text=True)
# jobs = json.loads(result.stdout) if result.stdout else []
# print(jobs)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 16 — Create a Multi-Task Job with a Dependency (Manual UI Task)
# MAGIC `[MANUAL UI + VERIFY]`
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:** In the Databricks UI (Workflows → Jobs → Create Job), create a Job named `d1_lab_job` with two notebook tasks: `task_bronze_ingest` (points at a notebook that reads the CSV and writes `orders_managed`) and `task_silver_clean` with `depends_on: [task_bronze_ingest]` (points at a notebook that reads `orders_managed` and writes a filtered `orders_clean` table). After creating it in the UI, verify it exists from code using the CLI.
# MAGIC
# MAGIC **Hint:** UI path: **Workflows → Jobs & Pipelines → Create Job → + Add Task** (repeat for the 2nd task, setting "Depends on" to the first task's key).
# MAGIC
# MAGIC **Expected Output:** The verification cell prints job details including both task keys and the dependency relationship, confirming the UI-created job is queryable via API/CLI.
# MAGIC

# COMMAND ----------

import subprocess, json
# result = subprocess.run(["databricks", "jobs", "list", "--output", "JSON"], capture_output=True, text=True)
# jobs = json.loads(result.stdout) if result.stdout else []
# job = next((j for j in jobs if j.get("settings", {}).get("name") == "d1_lab_job"), None)
# print(job)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 17 — Add a Cron Trigger to the Job (Manual UI Task)
# MAGIC `[MANUAL UI + VERIFY]`
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:** Edit `d1_lab_job` (from Task 16) in the UI to add a **schedule**: daily at 06:00 in your timezone. Then verify via CLI/API that the `schedule.quartz_cron_expression` field is set as expected.
# MAGIC
# MAGIC **Hint:** UI: Job details page → **Schedules & Triggers** → **Add trigger** → **Scheduled** → set time & timezone. Quartz cron for 6 AM daily looks like `0 0 6 * * ?`.
# MAGIC
# MAGIC **Expected Output:** `databricks jobs get --job-id <id>` (or the equivalent REST call) shows a `schedule` block containing a `quartz_cron_expression` matching what you configured.
# MAGIC

# COMMAND ----------

import subprocess, json
job_id = None  # fill in from Task 16's output
# result = subprocess.run(["databricks", "jobs", "get", "--job-id", str(job_id)], capture_output=True, text=True)
# print(result.stdout)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 18 — Author the SQL Behind a Lakeview Dashboard (Manual UI + Runnable Query)
# MAGIC `[MANUAL UI + VERIFY]`
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_external`
# MAGIC
# MAGIC **Question:** A Lakeview Dashboard is built from saved SQL queries run on a SQL Warehouse. Write and run the exact query you would use as a dashboard tile: daily total `amount` for `COMPLETED` orders only, ordered by date. Then (separately, in the UI) create a Lakeview Dashboard, add a query using this SQL, and pin it as a bar chart.
# MAGIC
# MAGIC **Hint:** `SELECT order_date, SUM(amount) AS daily_total FROM lab_dev.bronze.orders_external WHERE status = 'COMPLETED' GROUP BY order_date ORDER BY order_date;`
# MAGIC
# MAGIC **Expected Output:** The query cell returns rows like `2024-06-01 | 250.50`, `2024-06-03 | 500.00`, `2024-06-04 | 310.75`, `2024-06-05 | 220.00` — this is the exact data your Dashboard tile should visually match.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 19 — Author the SQL Behind an Alert (Manual UI + Runnable Query)
# MAGIC `[MANUAL UI + VERIFY]`
# MAGIC
# MAGIC **Dataset:** `lab_dev.bronze.orders_external`
# MAGIC
# MAGIC **Question:** Write the query an Alert would run: count of orders with `status = 'PENDING'`. Run it here to confirm it returns a numeric result. Then (in the UI) create an **Alert** on this exact query with condition `value > 0`, notification on trigger, and a reasonable re-notification frequency (e.g., don't re-alert more than once every 6 hours) to avoid alert fatigue.
# MAGIC
# MAGIC **Hint:** `SELECT COUNT(*) AS pending_count FROM lab_dev.bronze.orders_external WHERE status = 'PENDING';`
# MAGIC
# MAGIC **Expected Output:** Query returns `pending_count = 1` for this sample dataset (order_id 5). In the UI, the Alert should show as "Triggered" since `1 > 0`.
# MAGIC

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Task 20 — Git Folder: Clone, Branch, Commit (Manual UI/Git Task + Verify)
# MAGIC `[FREE EDITION]` (Git operations) + `[LOCAL CLI → DATABRICKS]` (verification)
# MAGIC
# MAGIC **Dataset:** none
# MAGIC
# MAGIC **Question:** In the Databricks UI, create a **Git folder** cloned from a real GitHub repo you own (Workspace → Create → Git folder). Create a feature branch `feature/d1-lab`, add this notebook (or a copy) to the folder, commit, and push. Then verify from your local terminal that the branch exists on GitHub using plain `git` commands (`git fetch && git branch -r`).
# MAGIC
# MAGIC **Hint:** Prefer the clean-diff `.py`-with-cell-markers export format over raw `.ipynb` if you want readable Git diffs (see D1 §9 edge cases) — Databricks lets you export/save notebooks in this format.
# MAGIC
# MAGIC **Expected Output:** `git branch -r` (run locally after `git fetch` on your own clone of the same repo) lists `origin/feature/d1-lab`, proving the Databricks UI's Git integration pushed real commits to GitHub.
# MAGIC

# COMMAND ----------

import subprocess
# result = subprocess.run(["git", "branch", "-r"], capture_output=True, text=True, cwd="/path/to/your/local/clone")
# print(result.stdout)


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ---
# MAGIC # Exam-Style MCQs (Domain 1) — Theory / Paid-Tier / Account-Admin Concepts
# MAGIC
# MAGIC These 10 questions cover D1 subtopics that are **not runnable** in Databricks Free Edition (classic cluster configuration, cluster policies, autoscaling, access modes) or are pure conceptual/behavioral knowledge (DBFS governance, widgets return type, secrets redaction, serverless trade-offs, Photon limitations). Each includes the **correct answer and full explanation** inline, as requested — nothing is left unanswered.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 1 — DBR Versioning
# MAGIC `[THEORY / PAID-TIER]`
# MAGIC
# MAGIC **Question:** Your team wants to guarantee that a production Databricks Job's Spark behavior will **not** silently change for the next ~2 years due to Databricks-initiated runtime upgrades. Which Databricks Runtime category should the job's cluster be pinned to?
# MAGIC
# MAGIC A. The latest non-LTS runtime, for the newest features
# MAGIC B. A Long Term Support (LTS) runtime version
# MAGIC C. Databricks Runtime ML, since it has more libraries pre-installed
# MAGIC D. It doesn't matter — all DBR versions are functionally identical
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** LTS (Long Term Support) runtimes are Databricks' extended-support, stability-focused releases meant specifically for production workloads — they receive security patches without introducing the faster-moving feature/behavior changes that non-LTS releases do. Non-LTS is better suited for dev/experimentation. DBR ML (C) is about pre-installed ML libraries, orthogonal to support duration. D is false — DBR version changes (e.g., ANSI SQL mode defaults) can change query behavior.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 2 — Cluster Cost Model
# MAGIC `[THEORY / PAID-TIER]`
# MAGIC
# MAGIC **Question:** A scheduled nightly ETL pipeline runs unattended via a Databricks Job. From a cost-optimization standpoint, which compute choice is most appropriate, and why?
# MAGIC
# MAGIC A. An All-Purpose cluster kept running 24/7, so the job never has cold-start delay
# MAGIC B. A Job Cluster (ephemeral, spun up by the Jobs scheduler for the run and terminated after), because it is billed at a lower automated-workload DBU rate than All-Purpose
# MAGIC C. A SQL Warehouse, because it is always the cheapest option for any workload
# MAGIC D. It doesn't matter which is chosen — Databricks bills identically regardless of cluster type
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** Job Clusters are ephemeral (created for the run, torn down immediately after) and billed at a lower "automated/jobs" DBU rate specifically because they're not meant for interactive human use. All-Purpose clusters are billed at a higher interactive rate and are meant for development/exploration, not unattended scheduled runs (A also wastes money via 24/7 idle uptime). SQL Warehouses (C) are for SQL-only analytics workloads, not general-purpose notebook/Python ETL, and are not universally cheaper.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 3 — Cluster Policies
# MAGIC `[THEORY / PAID-TIER — account-admin feature, not available in Free Edition]`
# MAGIC
# MAGIC **Question:** An admin wants every data engineer's cluster to be restricted to two specific VM instance types, while completely hiding the "instance type" field from the cluster-creation UI for non-admins. Which Cluster Policy attribute `"type"` achieves the *hiding* behavior (not just restricting the value)?
# MAGIC
# MAGIC A. `"range"`
# MAGIC B. `"regex"`
# MAGIC C. `"fixed"` (combined with the field being locked/hidden by the policy)
# MAGIC D. `"allowlist"`
# MAGIC
# MAGIC **Correct Answer:** **C**
# MAGIC
# MAGIC **Explanation:** `"allowlist"` (D) restricts the user to choosing among several allowed values but still **shows** the field as a dropdown. `"range"` (A) and `"regex"` (B) similarly constrain but still expose the field. A `"fixed"` value (C) locks the field to exactly one value and — per Databricks policy semantics — fixed fields are hidden from the cluster-creation UI entirely, since there's nothing left for the user to choose. This is how policies simplify the UI for non-admin/business users.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 4 — Autoscaling Behavior
# MAGIC `[THEORY / PAID-TIER]`
# MAGIC
# MAGIC **Question:** A team observes that their classic autoscaling cluster does not immediately scale workers down the moment Spark task backlog drops to zero. What is the most likely explanation?
# MAGIC
# MAGIC A. This is a bug and should be reported to Databricks support
# MAGIC B. Autoscaling has a deliberate scale-down cool-down/delay to avoid "flapping" (rapid scale up/down cycles)
# MAGIC C. Autoscaling only works for scaling up, never down
# MAGIC D. The cluster must be manually restarted to trigger scale-down
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** Databricks' autoscaling algorithm intentionally applies a cool-down period before scaling down, so that a brief lull in load doesn't immediately shed workers only to need them again seconds later ("flapping"). This is expected, documented behavior, not a bug (A is wrong) — and autoscaling absolutely does scale down eventually (C is wrong), without requiring a manual restart (D is wrong).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 5 — Cluster Access Modes & Unity Catalog Enforcement
# MAGIC `[THEORY / PAID-TIER]`
# MAGIC
# MAGIC **Question:** A team needs multiple analysts to attach to the same shared cluster simultaneously to save cost, while still having Unity Catalog enforce each analyst's individual table-level permissions. Which access mode should the cluster use?
# MAGIC
# MAGIC A. No Isolation Shared
# MAGIC B. Single User
# MAGIC C. Shared (with per-user process isolation)
# MAGIC D. Any access mode — UC enforcement is identical across all of them
# MAGIC
# MAGIC **Correct Answer:** **C**
# MAGIC
# MAGIC **Explanation:** "Shared" access mode is specifically designed to let multiple users attach to one cluster while Databricks enforces per-user process isolation, so Unity Catalog's fine-grained ACLs are still respected per attached user. "Single User" (B) only allows one identity to use the cluster at all, which doesn't meet the multi-analyst requirement. "No Isolation Shared" (A) is the legacy mode that does **not** enforce UC fine-grained security — a security smell for governed data. D is false; enforcement genuinely differs by access mode.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 6 — DBFS Mounts vs Unity Catalog Volumes
# MAGIC `[THEORY / PAID-TIER, admin-level storage configuration]`
# MAGIC
# MAGIC **Question:** Why are legacy DBFS mounts (`dbfs:/mnt/...`) discouraged for new development in a Unity-Catalog-governed workspace, in favor of UC Volumes?
# MAGIC
# MAGIC A. DBFS mounts are slower than Volumes for all file operations
# MAGIC B. DBFS mounts use a workspace-wide credential, so any user on any cluster can read data through the mount regardless of their actual Unity Catalog permissions — bypassing fine-grained governance
# MAGIC C. DBFS mounts cannot store CSV or JSON files, only Delta tables
# MAGIC D. DBFS mounts require a paid Databricks tier, while Volumes are free
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** A DBFS mount's underlying storage credential is configured once at the workspace level and then implicitly usable by anyone who can reach that mount path — this completely sidesteps Unity Catalog's per-object GRANT/REVOKE model, which is exactly the governance problem UC Volumes were built to solve (Volumes route file access through the same fine-grained, auditable permission model as tables). A, C, and D are factually incorrect characterizations.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 7 — `dbutils.notebook.run()` Return Semantics
# MAGIC `[THEORY — reinforces Task 10's hands-on result]`
# MAGIC
# MAGIC **Question:** A parent notebook calls a child notebook using `result = dbutils.notebook.run("./child", 300, {"param1": "value1"})`. Inside the child notebook, three variables are computed: `total_rows`, `error_count`, and `status_summary` (a dict). What will `result` contain in the parent notebook?
# MAGIC
# MAGIC A. All three variables (`total_rows`, `error_count`, `status_summary`), automatically shared into the parent's namespace
# MAGIC B. Only whatever single string value the child notebook explicitly passes to `dbutils.notebook.exit(...)` — nothing else is returned automatically
# MAGIC C. Nothing — `dbutils.notebook.run()` cannot return any value, only `%run` can
# MAGIC D. A live reference to the child notebook's entire execution context, queryable after the fact
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** Unlike `%run` (which shares the full execution context/variables, like a Python import), `dbutils.notebook.run()` executes the child in complete isolation and can only return a single string, explicitly passed via `dbutils.notebook.exit("...")` in the child. To return structured data (like multiple variables), the child must serialize them (e.g., as a JSON string) and the parent must parse that string back. A and D describe `%run`-like behavior incorrectly attributed to `dbutils.notebook.run()`; C is false since a value absolutely can be returned via `.exit()`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 8 — Secrets Redaction Edge Case
# MAGIC `[THEORY — reinforces Task 13's hands-on result]`
# MAGIC
# MAGIC **Question:** A developer calls `dbutils.secrets.get(scope="s", key="k")`, then instead of printing it directly, base64-encodes the value and prints the encoded string. What happens, and why is this a security concern?
# MAGIC
# MAGIC A. Databricks still redacts it, since it recognizes the value was derived from a secret
# MAGIC B. The encoded string prints in plain text (not redacted), because Databricks' secret redaction is a literal string-match filter that doesn't recognize transformed/derived versions of the original value
# MAGIC C. The `dbutils.secrets.get()` call itself throws an error if you try to transform its return value
# MAGIC D. Base64-encoding a secret makes it cryptographically safe to print, so this is not a concern at all
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** Databricks' automatic secret redaction works by pattern/string-matching the exact secret value in cell output/logs and replacing it with `[REDACTED]`. Any transformation of that value (reversal, encoding, concatenation with other text, etc.) produces a different string that no longer matches, so it prints in the clear — this is a known real-world risk, not a cryptographic safeguard (D is wrong; base64 is trivially reversible, not encryption). A and C are false; there's no smarter semantic tracking of "derived secret values," and no error is thrown.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 9 — Serverless vs Classic Compute Trade-off
# MAGIC `[THEORY / PAID-TIER — architecture decision]`
# MAGIC
# MAGIC **Question:** A regulated financial-services company has a strict compliance requirement that workload data must **never** be processed outside their own cloud subscription/tenant, even by a vendor-managed compute layer. Which compute choice aligns with this requirement, and why?
# MAGIC
# MAGIC A. Serverless compute, because it is always faster
# MAGIC B. Classic (non-serverless) compute, because its data plane runs inside the customer's own cloud account/subscription, whereas serverless compute runs in Databricks' own managed data plane
# MAGIC C. SQL Warehouses, because they are exempt from all data-residency rules
# MAGIC D. It doesn't matter — serverless and classic compute have identical data plane locations
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** In Databricks' architecture, classic compute's data plane (the actual VMs doing the processing) runs inside the customer's own cloud subscription — data never has to leave that boundary. Serverless compute, by contrast, runs in a Databricks-managed data plane (in Databricks' own cloud account), which — despite strong isolation and encryption — some regulated organizations' compliance policies disallow for certain workloads. A is a true general benefit of serverless but doesn't address the compliance requirement asked about. C and D are factually incorrect.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### MCQ 10 — Photon and Python UDFs
# MAGIC `[THEORY / PAID-TIER — Photon is unavailable in open-source local PySpark]`
# MAGIC
# MAGIC **Question:** A team has a Spark job that's almost entirely a heavy, custom row-at-a-time Python UDF applied to a large DataFrame. They enable Photon on their cluster expecting a major speedup. What is the most accurate expectation?
# MAGIC
# MAGIC A. Photon will accelerate the Python UDF significantly, just like it does native Spark SQL functions
# MAGIC B. Photon provides little to no benefit for custom Python UDF execution — those portions of the query plan fall back to regular JVM/Python execution; only native Spark SQL/DataFrame operators are Photon-accelerated
# MAGIC C. Enabling Photon will cause the Python UDF to fail outright
# MAGIC D. Photon replaces the need for Python UDFs entirely by auto-converting them to SQL
# MAGIC
# MAGIC **Correct Answer:** **B**
# MAGIC
# MAGIC **Explanation:** Photon is a vectorized native-code engine that accelerates Spark's built-in SQL/DataFrame operators (scans, joins, aggregations, sorts, etc.). Custom Python UDFs execute arbitrary user code that Photon cannot vectorize/compile the same way, so those portions of the query plan fall back to standard (non-Photon) execution — meaning a UDF-heavy job sees little benefit from turning Photon on. This is exactly why performance tuning guidance favors native Spark SQL functions (or vectorized/pandas UDFs) over row-at-a-time Python UDFs where possible. A, C, and D are all inaccurate.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Self-Check Summary
# MAGIC
# MAGIC - [ ] Completed Tasks 1–8 (local Spark session, Unity Catalog, Volumes, Managed vs External tables + drop edge cases)
# MAGIC - [ ] Completed Tasks 9–13 (magics, `%run` vs `dbutils.notebook.run`, widgets + local `argparse` equivalent, secrets redaction)
# MAGIC - [ ] Completed Tasks 14–17 (CLI setup, Jobs creation + dependency + schedule)
# MAGIC - [ ] Completed Tasks 18–20 (Dashboard/Alert SQL, Git folder push)
# MAGIC - [ ] Answered all 10 MCQs and understood *why* the incorrect options are wrong, not just which option is correct
# MAGIC
# MAGIC If every box is checked, you've hands-on-drilled and theory-drilled **every single subtopic** in D1.
# MAGIC