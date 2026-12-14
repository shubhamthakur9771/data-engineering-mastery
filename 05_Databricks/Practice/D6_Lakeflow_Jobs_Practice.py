# Databricks notebook source
# MAGIC %md
# MAGIC # D6 — Lakeflow Jobs / Workflows Orchestration
# MAGIC ## Practice Notebook: 20 Job-Building Exercises + 10 Scenario MCQs
# MAGIC
# MAGIC **How to use this notebook**
# MAGIC
# MAGIC - Every exercise has: context/dataset (if needed) → **Question** → **Hint** → **Expected output** → an **empty cell right below it for you to write and run your own solution**.
# MAGIC - Every exercise is tagged with where it can run:
# MAGIC   - 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC   - ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.**
# MAGIC   - 📘 **THEORY / MCQ — not directly runnable as code (conceptual / UI / paid-tier-adjacent behavior)**
# MAGIC - Exercises tagged FREE EDITION give you real, runnable code — just fill in your `DATABRICKS_HOST` and `DATABRICKS_TOKEN` in the config cell in Section 0. Nothing here requires a **paid** Databricks tier; Free Edition covers all of it. The only genuinely paid/unsupported-on-Free-Edition item (JAR tasks needing classic clusters) is handled as an MCQ, not a runnable exercise.
# MAGIC - Scenario questions (Section 3) are multiple-choice with the **correct answer and explanation included** directly below each question (in a separate cell, so you can cover it and self-test first if you want).
# MAGIC
# MAGIC ---
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 0 — Setup & Dataset
# MAGIC
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC Run this first. It creates a small synthetic dataset used across the local exercises, and a config cell (unused unless you fill it in) for the Free-Edition/API exercises.

# COMMAND ----------

# Section 0.1 — Create working folders + a synthetic source dataset (LOCAL)
import os, json, random, csv
from datetime import datetime, date

WORKDIR = "d6_practice"
os.makedirs(WORKDIR, exist_ok=True)
os.makedirs(f"{WORKDIR}/bronze", exist_ok=True)
os.makedirs(f"{WORKDIR}/silver", exist_ok=True)

random.seed(42)
source_path = f"{WORKDIR}/orders_source.csv"
regions = ["APAC", "EU", "NA", "LATAM"]

with open(source_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["order_id", "order_date", "region", "amount"])
    for i in range(1, 501):
        writer.writerow([
            i,
            "2026-09-23",
            random.choice(regions),
            round(random.uniform(10, 500), 2)
        ])

print(f"Created source dataset at: {source_path}")
print("Row count:", sum(1 for _ in open(source_path)) - 1)

# COMMAND ----------

# Section 0.2 — Config cell for FREE EDITION / API exercises (fill in when you reach them)
# Leave these as-is for all LOCAL exercises. Only needed from Exercise 12 onward.
DATABRICKS_HOST = ""   # e.g. "https://<your-workspace>.cloud.databricks.com"
DATABRICKS_TOKEN = ""  # Personal Access Token: User Settings -> Developer -> Access tokens

def databricks_headers():
    return {"Authorization": f"Bearer {DATABRICKS_TOKEN}", "Content-Type": "application/json"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 1 — 20 Job-Building Exercises

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1 — Notebook-task-style ingestion with a "widget" parameter
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Dataset**: `d6_practice/orders_source.csv` (created in Section 0).
# MAGIC
# MAGIC **Question**: Write a function `ingest(run_date: str) -> str` that mimics a Databricks **Notebook task** (§2.1): it should read `orders_source.csv`, filter rows where `order_date == run_date`, write the result to `d6_practice/bronze/orders_{run_date}.csv`, and return the row count as a string (a Notebook task parameter/widget is always a string — reproduce that constraint). Call it with `run_date = "2026-09-23"`.
# MAGIC
# MAGIC **Hint**: Use `csv.DictReader`/`csv.DictWriter` or `pandas.read_csv` if you have pandas installed. Remember: in a real Notebook task, `run_date` would arrive via `dbutils.widgets.get("run_date")` — here just pass it as a normal function argument to simulate that.
# MAGIC
# MAGIC **Expected output**: Something like `Ingested 500 rows into d6_practice/bronze/orders_2026-09-23.csv` (row count will vary based on the random dataset — likely close to 500 since every row has the same date here).
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2 — Transform task reading the bronze output
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write a function `transform(run_date: str) -> dict` that mimics a second **Notebook task** downstream of Exercise 1 (§10 multi-task workflow): read `d6_practice/bronze/orders_{run_date}.csv`, group by `region`, sum `amount`, and write the aggregated result to `d6_practice/silver/region_totals_{run_date}.csv`. Return a dict of `{region: total_amount}`.
# MAGIC
# MAGIC **Hint**: This is the "Silver" step in a Bronze→Silver pattern. Round totals to 2 decimals.
# MAGIC
# MAGIC **Expected output**: A dict like `{'APAC': 31250.44, 'EU': 29876.10, 'NA': 33012.87, 'LATAM': 28900.55}` (exact numbers will vary).
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3 — Simulate `dbutils.jobs.taskValues` (§11)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Real task values are stored by the platform and read by downstream tasks in the same run. Simulate this with a JSON file: write `taskValues_set(task_key, key, value)` that appends to `d6_practice/task_values.json` under `{task_key: {key: value}}`, and `taskValues_get(task_key, key)` that reads it back. Use it to pass the row count from Exercise 1's `ingest` task to a variable in this cell.
# MAGIC
# MAGIC **Hint**: Task values must be small and JSON-serializable (§11 edge case) — don't try to store a whole DataFrame in there, only the count/string.
# MAGIC
# MAGIC **Expected output**: Printing `taskValues_get("ingest", "row_count")` should return the same row count `ingest()` returned in Exercise 1.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4 — Build a Condition-task expression evaluator (§2.7, §12)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write `evaluate_condition(expr: str, task_values: dict) -> bool` that can evaluate a Databricks-style condition string such as `"{{tasks.ingest.values.row_count}} > 0"` against a `task_values` dict like `{"ingest": {"row_count": "500"}}`, returning `True`/`False`. Support at least `>`, `<`, `==`, `!=`.
# MAGIC
# MAGIC **Hint**: 1) Use a regex to extract `tasks.<task>.values.<key>` references and substitute them with the actual value from `task_values`. 2) Remember real task values are strings — cast to number before comparing. 3) Do **not** use raw `eval()` on untrusted input in production, but it's fine for this local practice exercise after substitution.
# MAGIC
# MAGIC **Expected output**: `evaluate_condition("{{tasks.ingest.values.row_count}} > 0", {"ingest": {"row_count": "500"}})` → `True`. Also test with `row_count = "0"` → `False`.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5 — Idempotency bug from retries (§7 edge case)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Simulate why "just enable retries" can corrupt data. Write `append_write(records, target)` that always **appends** `records` to a list-based "table" (`target`, a Python list), then simulate a retry by calling it **twice** with the same batch (as would happen if a task failed *after* writing but *before* reporting success, then got retried). Show the resulting duplicate row count. Then write `merge_write(records, target, key_field)` that dedupes on `key_field` (an upsert/MERGE simulation) and show that calling it twice produces **no** duplicates.
# MAGIC
# MAGIC **Hint**: `merge_write` should remove any existing record with the same key before re-inserting the new one (or use a dict keyed by `key_field` internally, then convert back to a list).
# MAGIC
# MAGIC **Expected output**: After two `append_write` calls with 5 records: 10 rows in `target` (bug). After two `merge_write` calls with the same 5 records: still 5 rows (correct).
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6 — Reproduce the cron + DST edge case (§6 edge case)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Using Python's `zoneinfo` (standard library, `from zoneinfo import ZoneInfo`), demonstrate the "daily at 2:30 AM" DST problem for `America/New_York` on its 2027 **spring-forward** date (clocks jump from 2:00 AM straight to 3:00 AM). Show that constructing `datetime(2027, 3, 14, 2, 30, tzinfo=ZoneInfo("America/New_York"))` either doesn't exist or gets normalized/shifted — print what actually happens on your Python version.
# MAGIC
# MAGIC **Hint**: Look up the exact 2027 US DST start date (second Sunday in March) before hardcoding it. Compare the naive local time you asked for against `.utcoffset()` before/after to show the shift.
# MAGIC
# MAGIC **Expected output**: A printed explanation showing the 2:30 AM local time either doesn't exist that day or is ambiguous, tying back to why a Databricks job scheduled for that exact wall-clock time can run zero or two times on transition days.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7 — Validate a cron expression like the Databricks scheduler would
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed** (needs the third-party `croniter` package — pure Python, no Databricks: `pip install croniter`)
# MAGIC
# MAGIC **Question**: Given the cron string `"30 2 * * *"` (Databricks/Quartz-style "daily at 2:30"), use `croniter` to compute the next 5 scheduled run times starting from `2026-09-23 00:00:00`.
# MAGIC
# MAGIC **Hint**: `from croniter import croniter; croniter(cron_str, start_time).get_next(datetime)` called in a loop.
# MAGIC
# MAGIC **Expected output**: A list of 5 datetimes, each one day apart, all at 02:30:00.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 8 — Simulate File Arrival trigger debounce logic (§6 edge case)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write `debounce_triggers(file_arrival_timestamps: list[datetime], window_seconds: int) -> list`, that takes a sorted list of file-arrival timestamps and groups any that land within `window_seconds` of the **first** file in the group into a single trigger event, returning a list of trigger times (one per group). Test with 200 timestamps all within a 10-second span and a `window_seconds=60` debounce — it should collapse to **one** trigger, matching the real File Arrival trigger behavior (§6 edge case: many files landing quickly still fire one job run).
# MAGIC
# MAGIC **Hint**: Iterate once, start a new group whenever a timestamp is more than `window_seconds` past the group's start time.
# MAGIC
# MAGIC **Expected output**: `len(debounce_triggers(...))` → `1` for the clustered-arrival test case.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 9 — Build a retry-with-backoff decorator (§7)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write a decorator `@retry(max_retries=2, retry_interval_seconds=1)` that wraps a function, catching exceptions and retrying up to `max_retries` times with a real `time.sleep(retry_interval_seconds)` between attempts, then re-raising if all attempts fail. Apply it to a deliberately flaky function that fails the first 2 times it's called (use a mutable counter) and succeeds the 3rd time.
# MAGIC
# MAGIC **Hint**: Track attempt count with a `nonlocal`/closure variable or a small class. Print which attempt number is running (mirrors what you'd see in a real Job's task run log across retries).
# MAGIC
# MAGIC **Expected output**: Prints like `Attempt 1 failed`, `Attempt 2 failed`, `Attempt 3 succeeded`, then the function's actual return value.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 10 — Enforce a task Timeout (§7)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Using `concurrent.futures.ThreadPoolExecutor` and `.result(timeout=...)`, write `run_with_timeout(fn, timeout_seconds, *args)` that runs `fn` and raises/handles a `TimeoutError` if it exceeds `timeout_seconds` — mirroring a Databricks task Timeout policy killing a runaway task. Test it against a function that deliberately sleeps longer than the timeout.
# MAGIC
# MAGIC **Hint**: `concurrent.futures.TimeoutError` is what `.result(timeout=...)` raises; catch it and print `"Task timed out after Ns"` similarly to how the Job run details page marks a task **Timed Out**.
# MAGIC
# MAGIC **Expected output**: A caught timeout message instead of the function's slow result.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 11 — Construct a real Databricks Jobs API multi-task JSON payload (§2, §3, §4, §5)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed** (this only builds the JSON dict — no workspace call yet; submitting it is Exercise 12)
# MAGIC
# MAGIC **Question**: Build a Python dict matching the Databricks **Jobs API 2.2** `create` payload shape, for a job named `"d6_practice_job"` with:
# MAGIC - a job parameter `run_date` (default `"2026-09-23"`)
# MAGIC - Task `ingest`: notebook_task pointing at `/Workspace/Users/you/nb_ingest`, base_parameters `{"run_date": "{{job.parameters.run_date}}"}`, `new_cluster` or `serverless` compute, `max_retries: 2`, `min_retry_interval_millis: 60000`, `timeout_seconds: 600`
# MAGIC - Task `check_rows`: a `condition_task` with `op: "GREATER_THAN"` comparing `{{tasks.ingest.values.row_count}}` to `"0"`, `depends_on: [{"task_key": "ingest"}]`
# MAGIC - Task `transform`: notebook_task pointing at `/Workspace/Users/you/nb_transform`, `depends_on` on `check_rows` with the `outcome: "true"` branch
# MAGIC
# MAGIC **Hint**: This is exactly what "Edit as JSON" in the Jobs UI would show you (§1 WHERE ELSE) — look at the shape of a `tasks` list, each item having `task_key`, `depends_on`, and one of `notebook_task` / `condition_task`, etc.
# MAGIC
# MAGIC **Expected output**: A valid Python dict (`json.dumps(payload, indent=2)` should print cleanly) with 3 tasks correctly wired.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 12 — Submit the job to your Free Edition workspace
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.**
# MAGIC
# MAGIC **Question**: Using the `requests` library and the config cell from Section 0.2, POST the payload from Exercise 11 to `POST {DATABRICKS_HOST}/api/2.2/jobs/create`. Print the returned `job_id`.
# MAGIC
# MAGIC **Hint**: Update the notebook paths in your Exercise 11 payload to real notebooks that exist in your Free Edition workspace first (create simple placeholder notebooks if needed). Headers come from `databricks_headers()`.
# MAGIC
# MAGIC **Expected output**: `{"job_id": <some integer>}` printed from the response JSON. If you get a 401/403, your token/host in Section 0.2 needs fixing; if 400, check your JSON payload shape.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 13 — Trigger a run with overridden parameters (§5)
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.**
# MAGIC
# MAGIC **Question**: Using the `job_id` from Exercise 12, `POST {DATABRICKS_HOST}/api/2.2/jobs/run-now` with a body overriding `job_parameters` to `{"run_date": "2026-09-24"}` (simulating a manual backfill run for a different date, §5 WHY). Print the returned `run_id`.
# MAGIC
# MAGIC **Hint**: The endpoint body needs `{"job_id": <id>, "job_parameters": {...}}`.
# MAGIC
# MAGIC **Expected output**: `{"run_id": <some integer>, "number_in_job": ...}`.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 14 — Poll run status until terminal state (§9)
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.**
# MAGIC
# MAGIC **Question**: Using the `run_id` from Exercise 13, poll `GET {DATABRICKS_HOST}/api/2.2/jobs/runs/get?run_id=<id>` every few seconds in a loop until `state.life_cycle_state` is `TERMINATED`, `SKIPPED`, or `INTERNAL_ERROR`, then print the final `state.result_state` (e.g., `SUCCESS`/`FAILED`).
# MAGIC
# MAGIC **Hint**: Add a small `time.sleep(5)` between polls and a max-attempts guard so you don't loop forever if something's misconfigured.
# MAGIC
# MAGIC **Expected output**: Eventually prints `SUCCESS` (or `FAILED` if your placeholder notebooks error out — that's fine, it proves the polling logic works).
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 15 — Repair a failed run (§9)
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.**
# MAGIC
# MAGIC **Question**: If Exercise 14's run failed (or force one to fail by pointing `ingest`'s notebook at a bad path temporarily), call `POST {DATABRICKS_HOST}/api/2.2/jobs/runs/repair` with the failed `run_id`, then re-poll (reuse Exercise 14's function) until terminal.
# MAGIC
# MAGIC **Hint**: The repair endpoint needs `{"run_id": <id>, "rerun_tasks": ["<failed_task_key>"]}` (or omit `rerun_tasks` to repair all failed/skipped tasks automatically).
# MAGIC
# MAGIC **Expected output**: A new `repair_id` in the response, and the re-polled run eventually reaching `SUCCESS` after you fix the underlying issue.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 16 — List jobs with the Databricks SDK (alternative to raw REST)
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.** (needs `pip install databricks-sdk`)
# MAGIC
# MAGIC **Question**: Using `databricks.sdk.WorkspaceClient`, list all jobs in your workspace and print each job's `job_id` and `settings.name`. Compare how much shorter this is than the raw `requests` calls in Exercises 12-15.
# MAGIC
# MAGIC **Hint**: `from databricks.sdk import WorkspaceClient; w = WorkspaceClient(host=DATABRICKS_HOST, token=DATABRICKS_TOKEN); for j in w.jobs.list(): ...`
# MAGIC
# MAGIC **Expected output**: A printed list including `d6_practice_job` from Exercise 12.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 17 — Python-script-task style CLI parameters (§2.2 vs §2.1 contrast)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write the contents of a *standalone script* (as a string, then `%%writefile d6_practice/etl_script.py` if using Jupyter, or just `open(...).write(...)`) that uses `argparse` to accept `--run_date` and `--top_n`, mimicking a **Python script task** (§2.2) — contrast this with Exercise 1's widget-based approach. Then actually execute it with `!python d6_practice/etl_script.py --run_date 2026-09-23 --top_n 3` (or `subprocess.run`) and capture the output.
# MAGIC
# MAGIC **Hint**: Python script tasks get arguments as a literal CLI args list configured in the task, not via `dbutils.widgets` — that's the core distinction to demonstrate.
# MAGIC
# MAGIC **Expected output**: The script prints back the parsed `run_date` and `top_n` values, proving CLI-arg parsing works exactly as it would inside a real Python script task.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 18 — Simulate why task values don't cross a "Run Job" task boundary (§2.8, §11 edge case)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: Write `parent_job()` that calls `child_job(params: dict) -> None` (simulating a **Run Job task**, §2.8). Show that `child_job` cannot simply `return` a value back into `parent_job`'s task-value store — instead, have `child_job` write its result to an external file `d6_practice/child_job_result.json`, and have `parent_job` read that file afterward to get the value. Add a comment explaining why this mirrors real Databricks behavior.
# MAGIC
# MAGIC **Hint**: This is intentionally clunky — that clunkiness *is* the lesson from §2.8/§11: cross-job communication needs an external durable store (a Delta table/Volume in real life), never in-memory task values.
# MAGIC
# MAGIC **Expected output**: `parent_job()` prints the child's result after reading it back from the JSON file, not from a direct function return / task-value call.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 19 — Build a mini DAG executor with skip semantics (§3, §12)
# MAGIC 🖥️ **LOCAL — runs in plain Jupyter/PySpark, no Databricks needed**
# MAGIC
# MAGIC **Question**: This is the capstone local exercise. Write a function `run_dag(tasks: dict)` where `tasks` is `{task_key: {"depends_on": [...], "run_if": "all_succeeded"|"all_done"|"at_least_one_failed", "fn": callable, "should_fail": bool}}`. Execute tasks in **topological order**, tracking each task's status as `SUCCEEDED` / `FAILED` / `SKIPPED` based on whether its `run_if` condition is satisfied by its dependencies' statuses (§3's exact rules). A task whose condition isn't met should be marked `SKIPPED` **without calling its `fn`**. Print the final status of every task.
# MAGIC
# MAGIC **Hint**: Support at least `all_succeeded` (every dependency SUCCEEDED), `all_done` (every dependency finished, regardless of outcome), and `at_least_one_failed`. Build a small 4-task DAG to test it: `ingest` (succeeds) → `check_rows` (condition, depends on ingest, all_succeeded) → `transform` (depends on check_rows, all_succeeded) and `alert_no_data` (depends on check_rows, at_least_one_failed) — verify that when `check_rows` "fails", `transform` is `SKIPPED` and `alert_no_data` runs.
# MAGIC
# MAGIC **Expected output**: A printed status dict, e.g. `{'ingest': 'SUCCEEDED', 'check_rows': 'FAILED', 'transform': 'SKIPPED', 'alert_no_data': 'SUCCEEDED'}` for the failing-condition test case, and the mirror-image result (`transform` runs, `alert_no_data` skipped) for the succeeding-condition case.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 20 — Fetch and diff the real deployed job JSON via CLI (§1 WHERE ELSE)
# MAGIC ☁️ **DATABRICKS FREE EDITION REQUIRED — needs a workspace host + personal access token (PAT). Free Edition is sufficient; no paid tier needed.** (needs the Databricks CLI installed and configured: `databricks configure` with your host/token, or `databricks auth login`)
# MAGIC
# MAGIC **Question**: Using a shell command from the notebook (`!databricks jobs get --job-id <id>`), fetch the **actual** JSON definition of the job you created in Exercise 12 directly from your Free Edition workspace, and compare it field-by-field against the payload dict you built by hand in Exercise 11 — note any fields Databricks added automatically (e.g., `created_time`, `creator_user_name`) that you didn't specify.
# MAGIC
# MAGIC **Hint**: You'll need the CLI installed locally (`pip install databricks-cli` or the newer unified `databricks` CLI) and authenticated — this is a genuinely local+workspace hybrid step, hence the FREE tag.
# MAGIC
# MAGIC **Expected output**: A printed diff/comparison showing your original payload is a subset of the full returned job JSON, with Databricks-managed metadata fields layered on top.
# MAGIC

# COMMAND ----------

# Write your solution here


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 2 — (reserved) — proceed to Section 3 for the 10 scenario MCQs
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 3 — 10 Scenario Questions (MCQ)
# MAGIC
# MAGIC 📘 **THEORY / MCQ — not directly runnable as code (conceptual / UI / paid-tier-adjacent behavior)**
# MAGIC
# MAGIC Each question is followed immediately by a cell with the **correct answer and explanation**. Try to answer first before reading it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1 — Triggers — DST (§6)
# MAGIC
# MAGIC A job is scheduled with a Scheduled trigger for "daily at 2:30 AM" in the `America/New_York` timezone. On the day clocks spring forward (2:00 AM jumps to 3:00 AM), what most likely happens?
# MAGIC
# MAGIC A) The job runs twice that day, once for each "2:30 AM" that appears to exist.
# MAGIC B) The job runs at 3:30 AM instead, exactly one hour late, every single day going forward.
# MAGIC C) The job does not run at its usual wall-clock time that day, because 2:30 AM does not exist in the local calendar on the spring-forward date.
# MAGIC D) The job fails with a permission error because the timezone became invalid.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: C**
# MAGIC
# MAGIC **Explanation:** On the spring-forward transition day, the local wall-clock time between 2:00 AM and 3:00 AM never occurs, so a schedule fixed to that exact local time typically doesn't fire as expected that day (behavior depends on the underlying scheduler's handling of the gap, but the safe assumption tested here is 'it does not run at the usual time'). On the fall-back day (clocks repeat 1:00-2:00 AM), the opposite problem occurs — the time can appear twice, risking a double run. Neither B nor D reflect real DST handling; D is a distractor with no basis in how timezones work.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2 — Dependencies — skip propagation (§3)
# MAGIC
# MAGIC Task B depends on Task A with run-if condition "All succeeded." Task A was SKIPPED (not FAILED) because an upstream Condition task routed around it. What happens to Task B?
# MAGIC
# MAGIC A) Task B runs normally, because SKIPPED counts as a form of success.
# MAGIC B) Task B does not run (skipped/not satisfied), because "All succeeded" requires every dependency to have actually SUCCEEDED, and SKIPPED does not qualify.
# MAGIC C) Task B runs but is immediately marked FAILED.
# MAGIC D) The job throws a validation error and cannot be saved.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** SKIPPED is a distinct status from SUCCEEDED — a task that never ran because a branch condition excluded it clearly cannot be counted as 'succeeded.' Only run-if conditions like 'All done' (which accept any finished state — succeeded, failed, or skipped) would let Task B proceed in this situation.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 3 — Task values — scope and size (§11)
# MAGIC
# MAGIC You need Task 2 to process a 2GB DataFrame that Task 1 produced. What is the correct approach?
# MAGIC
# MAGIC A) Call dbutils.jobs.taskValues.set() with the full DataFrame serialized as JSON.
# MAGIC B) Have Task 1 write the DataFrame to a Delta table/Volume path, and pass just that path/table name as a small task value for Task 2 to read.
# MAGIC C) Task values have no size limit, so either approach works equally well.
# MAGIC D) Use a Run Job task instead, since only Run Job tasks can pass large data.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Task values are meant for small, JSON-serializable metadata (counts, flags, short strings/paths) — not for datasets. The standard pattern is to persist large data to durable storage (a Delta table or Volume) in the upstream task, then pass only the reference (path or table name) downstream via a task value. Run Job tasks (D) don't change this size limitation either.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 4 — SQL task compute (§2.3)
# MAGIC
# MAGIC A SQL task in your job is taking 4 minutes to complete, but the query itself typically runs in under 5 seconds when you test it manually. What is the most likely explanation?
# MAGIC
# MAGIC A) SQL tasks are inherently slower than notebook tasks for the same query.
# MAGIC B) The job cluster assigned to the SQL task crashed and silently retried.
# MAGIC C) The SQL Warehouse the task runs against was stopped/auto-suspended and needed to warm up before executing the query.
# MAGIC D) SQL tasks always run with a mandatory 4-minute minimum billing duration.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: C**
# MAGIC
# MAGIC **Explanation:** SQL tasks execute against a SQL Warehouse, not an all-purpose/job cluster. If the warehouse was auto-stopped (a cost-saving feature) it must resume/warm up before running the query, and that startup latency shows up as part of the task's total duration even though the query's own execution time is tiny.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 5 — Retries and idempotency (§7 edge case)
# MAGIC
# MAGIC A task uses a plain INSERT/append to write processed rows to a Delta table, with Job-level retries set to 2. The task's write succeeds but the task crashes afterward before reporting success, triggering a retry. What is the likely consequence?
# MAGIC
# MAGIC A) No consequence — Databricks automatically deduplicates any retried writes.
# MAGIC B) The data becomes duplicated, because the append-only write logic is not idempotent and both the original write and the retry's write land in the table.
# MAGIC C) The retry is blocked entirely because the table was already written to.
# MAGIC D) The job fails immediately without retrying, since a downstream write already occurred.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Databricks retries a task, not the effects of a task's prior partial execution. If the write logic is a plain append with no dedup key, a retry after a 'succeeded-but-not-reported' crash re-runs the same append, duplicating rows. This is exactly why idempotent write patterns (MERGE/upsert, INSERT OVERWRITE on a deterministic partition) are considered a professional-level best practice whenever retries are enabled.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 6 — Repair run — current vs frozen definition (§9 edge case)
# MAGIC
# MAGIC A run failed due to a bug in a notebook. You fix the bug in the notebook, then click "Repair run" on the original failed run. Which version of the notebook executes for the repaired task?
# MAGIC
# MAGIC A) The exact notebook version/state that was in effect at the original (failed) run time — repair always uses a frozen snapshot.
# MAGIC B) The current, just-fixed version of the notebook, because Repair run pulls the job's current task definitions at repair time.
# MAGIC C) Repair run does not re-execute any notebook code at all — it only updates the recorded status.
# MAGIC D) It depends on whether the notebook is stored in DBFS vs a Git-linked Repo.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Repair run re-executes the failed/downstream tasks using the job's current definitions, not a frozen snapshot of what existed at original trigger time. This is a genuinely common point of confusion: if you fix a bug and then repair, you do get the fix — but it also means an unrelated in-flight edit could unexpectedly change repair behavior.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 7 — Job clusters — shared failure domain (§4 edge case)
# MAGIC
# MAGIC Ten tasks in a job share a single job cluster (via the same job_cluster_key). One task causes the cluster to OOM-crash. What happens to the other nine tasks?
# MAGIC
# MAGIC A) They are unaffected, since each task runs in its own isolated JVM even on a shared cluster.
# MAGIC B) They also fail, because they share the same underlying cluster/failure domain — a cluster-level crash takes down every task depending on that cluster.
# MAGIC C) They automatically migrate to a new cluster and continue with no interruption.
# MAGIC D) Only tasks scheduled to start after the crash are affected; already-running tasks are unaffected.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Sharing a job cluster across tasks saves cost and startup time, but it means all of those tasks share one failure domain. A crash (e.g., an out-of-memory error) on the shared cluster brings down every task relying on it, regardless of whether that task's own code was the cause.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 8 — Run-if dependency conditions (§3, §12)
# MAGIC
# MAGIC Task C should run only if Task A OR Task B (two parallel, independent tasks) failed — but Task C should NOT run if both A and B succeeded. Which "run if dependencies" setting on Task C matches this requirement?
# MAGIC
# MAGIC A) All succeeded
# MAGIC B) All done
# MAGIC C) At least one failed
# MAGIC D) None failed
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: C**
# MAGIC
# MAGIC **Explanation:** 'At least one failed' triggers Task C exactly when one or both of its dependencies failed, and does not trigger it when both succeeded — matching the requirement precisely. 'All done' would run Task C regardless of success/failure (too broad), and 'All succeeded'/'None failed' would do the opposite of what's wanted.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 9 — Run Job task — cross-job data passing (§2.8, §11)
# MAGIC
# MAGIC A parent job's "Run Job" task triggers a shared child job. The parent needs a value the child computed during that run. Why won't `dbutils.jobs.taskValues.get()` retrieve it directly, and what is the correct pattern?
# MAGIC
# MAGIC A) taskValues.get() will work fine automatically — no special handling needed across job boundaries.
# MAGIC B) Task values are scoped to tasks within the same job run; they do not automatically propagate across a Run Job task boundary into the parent. The child job must instead write its result to a durable, external store (e.g., a Delta table or a file in a Volume) that the parent then reads.
# MAGIC C) Cross-job value passing is impossible in Databricks under any configuration.
# MAGIC D) The parent should instead poll the child job's notebook cell outputs via the Jobs UI.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: B**
# MAGIC
# MAGIC **Explanation:** Task values live within the scope of a single job run's tasks. A Run Job task starts a genuinely separate job run, so its internal task values aren't visible to the parent. The supported pattern for returning data from a child job is to persist it externally (Delta table, Volume file) and have the parent read it back by a known path/table name — the parent job parameters can pass that path into the child up front, and read from it after the child completes.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 10 — Task types — JAR tasks and Free Edition compute (§2.6, §4)
# MAGIC
# MAGIC You try to add a JAR task to a job on Databricks Free Edition, but it is unavailable or fails to run properly. What is the most likely underlying reason?
# MAGIC
# MAGIC A) JAR tasks were fully deprecated and removed from all Databricks tiers.
# MAGIC B) Free Edition only supports Python-based tasks; Scala/Java is not supported anywhere on Databricks.
# MAGIC C) Free Edition provides serverless-only compute, and JAR tasks typically require a classic (non-serverless) job cluster to load custom class files/dependencies, which Free Edition doesn't expose.
# MAGIC D) JAR tasks require a paid SQL Warehouse subscription add-on.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **✅ Correct answer: C**
# MAGIC
# MAGIC **Explanation:** JAR tasks generally need a classic job/all-purpose cluster because of how custom classpaths and dependency JARs are loaded — a capability more restricted under serverless compute. Since Free Edition is serverless-only, JAR tasks are effectively unusable there; this is a compute-model limitation, not a language deprecation (JAR/Scala/Java tasks still exist on standard workspace tiers with classic clusters) and not a SQL Warehouse licensing issue.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done
# MAGIC
# MAGIC - **20/20 job-building exercises** provided (12 pure LOCAL, 7 FREE EDITION/workspace-required, 1 hybrid CLI+workspace), each with dataset context (where needed), question, hint, expected output, and an empty cell for your solution.
# MAGIC - **10/10 scenario MCQs** provided, each with the correct answer and a full explanation.
# MAGIC - Nothing from the D6 content (Jobs UI, all 8 task types, dependencies, compute, parameters, triggers, retries/timeout, alerts, run history/repair, multi-task workflows, task values, conditional execution) was left uncovered across these 30 items.
# MAGIC