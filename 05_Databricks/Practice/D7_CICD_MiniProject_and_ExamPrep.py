# Databricks notebook source
# MAGIC %md
# MAGIC # D7 — CI/CD with Databricks: Mini-Project + Exam Practice
# MAGIC
# MAGIC **Covers:** D7.1 (Repos & Git), D7.2 (Databricks Asset Bundles), D7.3 (CI/CD pipelines, testing, secrets)
# MAGIC
# MAGIC **Tag legend (used on every cell/section):**
# MAGIC
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 `RUNNABLE - LOCAL OR DATABRICKS` | Pure Python/PySpark, runs identically in this notebook locally (Jupyter) and inside a Databricks notebook |
# MAGIC | 🟡 `LOCAL TERMINAL / CLI ONLY` | A shell/Git/`databricks` CLI command — run in your **local terminal**, not as notebook Python. Shown here as a reference/fill-in cell only |
# MAGIC | 🔵 `MANUAL FILE (repo)` | Content that belongs in a file inside your Git repo (`databricks.yml`, GitHub Actions YAML, etc.) — not executable in a notebook at all |
# MAGIC | 🔴 `FREE EDITION NOTE` | A place where Databricks Free Edition behaves differently from a paid/full workspace |
# MAGIC | 🟣 `PAID / FULL-WORKSPACE CONCEPT ONLY` | Cannot be practiced on Free Edition — theoretical understanding only, shown as MCQ instead of runnable code |
# MAGIC
# MAGIC Work top to bottom. Part A is the guided mini-project (Repo + DAB + Pipeline). Part B is 10 exam-style questions.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Dataset
# MAGIC
# MAGIC One small synthetic dataset is used throughout this notebook (mini-project + exam questions) — a `customers` change-feed with duplicate `customer_id` rows at different `updated_at` timestamps, exactly the shape used in D7.3's dedupe example.
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` — plain Python list, no external file needed.
# MAGIC

# COMMAND ----------

# Shared dataset used across this notebook — RUNNABLE - LOCAL OR DATABRICKS
customers_raw = [
    (1, "alice",   "2024-01-01"),
    (1, "alice",   "2024-06-01"),   # latest record for customer_id=1
    (2, "bob",     "2024-03-01"),
    (3, "carol",   "2024-02-15"),
    (3, "carol",   "2024-05-20"),   # latest record for customer_id=3
]
columns = ["customer_id", "name", "updated_at"]

customers_raw


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part A — Mini Project: Repo + DAB + Pipeline
# MAGIC
# MAGIC Practice target (from the D7 roadmap): *"Set up a Repo with a working branch strategy; write a basic Databricks Asset Bundle; deploy the same job to dev and prod via CLI; wire up a simple CI pipeline."*
# MAGIC
# MAGIC Each step below has: instructions → tag → hint → expected output → an empty cell for you to do the work in.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 — Create the Git repo and a feature branch
# MAGIC
# MAGIC 🟡 `LOCAL TERMINAL / CLI ONLY` — this is Git, not Python. Run these in your local terminal (or Databricks Repos UI), not as notebook code.
# MAGIC
# MAGIC **Task:** Create a GitHub repo `databricks-cicd-practice`, clone it locally, link it as a Databricks Repo (Free Edition: User Settings → Git integration → PAT), then create branch `feature/d7-cicd-mini-project`.
# MAGIC
# MAGIC **Hint:** `git clone`, `git checkout -b feature/d7-cicd-mini-project`, then `databricks repos create --url ... --provider gitHub --path /Workspace/Users/<you>/databricks-cicd-practice`.
# MAGIC
# MAGIC **Expected output:** `git branch` shows `* feature/d7-cicd-mini-project`; the Repo appears under Workspace → Repos in Databricks Free Edition, checked out on that branch.
# MAGIC
# MAGIC Use the empty cell below to **paste the exact commands you ran** (as a comment/string) — this cell is for your record, not for execution.
# MAGIC

# COMMAND ----------

# LOCAL TERMINAL / CLI ONLY - paste the commands you actually ran, e.g.:
# git clone https://github.com/<you>/databricks-cicd-practice.git
# cd databricks-cicd-practice
# git checkout -b feature/d7-cicd-mini-project
# databricks repos create --url https://github.com/<you>/databricks-cicd-practice.git --provider gitHub --path /Workspace/Users/<you>/databricks-cicd-practice



# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 — Write the transform module (production logic, plain Python)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Write `dedupe_customers(df)` — keeps only the latest row per `customer_id` (by `updated_at`), using a window function. This is the plain-module logic that would live in `src/customer_etl/transforms.py` in the repo (D7.1 §5 — no notebook header, so it's independently testable).
# MAGIC
# MAGIC **Hint:** `Window.partitionBy("customer_id").orderBy(F.desc("updated_at"))`, add `row_number()`, filter `rn == 1`, drop `rn`.
# MAGIC
# MAGIC **Expected output:** A DataFrame with exactly 3 rows — `customer_id` 1 (2024-06-01), 2 (2024-03-01), 3 (2024-05-20).
# MAGIC

# COMMAND ----------

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[2]").appName("d7-mini-project").getOrCreate()

def dedupe_customers(df: DataFrame) -> DataFrame:
    # TODO: implement using row_number() over a Window partitioned by customer_id,
    # ordered by updated_at descending; keep rn == 1; drop the helper column.
    pass

df = spark.createDataFrame(customers_raw, columns)
result = dedupe_customers(df)
result.orderBy("customer_id").show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 — Unit test it (pytest-style, runnable inline here too)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` (the **real** pytest file with `conftest.py` + `pip install pytest chispa` is 🟡 `LOCAL TERMINAL / CLI ONLY` to actually invoke via `pytest tests/ -v` — but the assertions themselves are plain runnable Python, shown inline below so you can check your Step 2 answer immediately).
# MAGIC
# MAGIC **Task:** Assert `dedupe_customers` returns exactly 3 rows, and that customer 1's surviving `updated_at` is `"2024-06-01"`.
# MAGIC
# MAGIC **Hint:** `.collect()` the result, build a `{customer_id: updated_at}` dict, assert on it — same pattern as D7.3 §3.4.
# MAGIC
# MAGIC **Expected output:** No `AssertionError` raised; a printed `"All assertions passed"`.
# MAGIC

# COMMAND ----------

# TODO: write the assertions
result_rows = result.collect()

# assert len(result_rows) == 3
# assert {r.customer_id: r.updated_at for r in result_rows}[1] == "2024-06-01"

print("All assertions passed")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 — Write `databricks.yml` (the bundle)
# MAGIC
# MAGIC 🔵 `MANUAL FILE (repo)` — this is YAML that belongs in your repo root as `databricks.yml`, not Python. Shown here as a **reference you should copy into a real file**, with two blanks for you to fill in.
# MAGIC
# MAGIC **Task:** Fill in the two `___` blanks: the `dev` target's `mode`, and the `prod` target's `run_as` (service principal placeholder is fine for Free Edition practice — see 🔴 note below).
# MAGIC
# MAGIC **Hint:** `dev` → `development`; `prod` → pin `run_as` so prod never silently runs as whoever last deployed it.
# MAGIC
# MAGIC **Expected output:** A syntactically valid YAML file with `dev` and `prod` targets, both suffixing the job name with `${bundle.target}`.
# MAGIC
# MAGIC 🔴 `FREE EDITION NOTE`: both targets will point at the **same** `workspace.host` (you only have one workspace) — differentiate them via the name suffix and `schema` variable, not via separate hosts.
# MAGIC

# COMMAND ----------

# MANUAL FILE (repo) - fill in the two ___ blanks, then save this as databricks.yml in your repo root
bundle_yml = """
bundle:
  name: cicd-mini-project

variables:
  schema:
    default: dev_bronze

targets:
  dev:
    mode: ___                     # fill in
    default: true
    variables:
      schema: dev_bronze

  prod:
    mode: production
    variables:
      schema: prod_bronze
    run_as:
      ___: <your-service-principal-or-username>   # fill in the key

resources:
  jobs:
    mini_project_job:
      name: mini_project_job-${bundle.target}
      tasks:
        - task_key: dedupe_task
          notebook_task:
            notebook_path: ../src/dedupe_notebook.py
"""
print(bundle_yml)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 — Validate and deploy the bundle to `dev` and `prod`
# MAGIC
# MAGIC 🟡 `LOCAL TERMINAL / CLI ONLY` — the Databricks CLI is a compiled binary, run from your terminal (after `databricks configure --token` against your Free Edition workspace), not from inside a notebook kernel.
# MAGIC
# MAGIC **Task:** Validate, then deploy, to both targets.
# MAGIC
# MAGIC **Hint:**
# MAGIC ```
# MAGIC databricks bundle validate -t dev
# MAGIC databricks bundle deploy -t dev
# MAGIC databricks bundle validate -t prod
# MAGIC databricks bundle deploy -t prod
# MAGIC ```
# MAGIC
# MAGIC **Expected output:** Two distinct jobs appear in the Databricks Jobs UI: `mini_project_job-dev` and `mini_project_job-prod`.
# MAGIC

# COMMAND ----------

# LOCAL TERMINAL / CLI ONLY - paste the exact commands + a one-line note of what you observed in the Jobs UI
# databricks bundle validate -t dev
# databricks bundle deploy -t dev
# databricks bundle validate -t prod
# databricks bundle deploy -t prod
# Observed: ...



# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 — Run the dev job via CLI and confirm
# MAGIC
# MAGIC 🟡 `LOCAL TERMINAL / CLI ONLY`
# MAGIC
# MAGIC **Task:** Trigger `mini_project_job-dev` from the CLI and confirm it succeeds.
# MAGIC
# MAGIC **Hint:** `databricks bundle run mini_project_job -t dev`
# MAGIC
# MAGIC **Expected output:** CLI prints a run URL; job status in the UI shows `Succeeded`.
# MAGIC

# COMMAND ----------

# LOCAL TERMINAL / CLI ONLY
# databricks bundle run mini_project_job -t dev



# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7 — Wire up a simple CI pipeline (GitHub Actions)
# MAGIC
# MAGIC 🔵 `MANUAL FILE (repo)` — belongs at `.github/workflows/deploy-dev.yml` in your repo, triggered by GitHub itself on push, not run inside this notebook.
# MAGIC
# MAGIC **Task:** Fill in the one blank (`on: push: branches: [___]`) so the workflow deploys to `dev` automatically whenever `main` is updated.
# MAGIC
# MAGIC **Hint:** trunk-based strategy (D7.1 §6.2) → the trigger branch is `main`.
# MAGIC
# MAGIC **Expected output:** After merging your `feature/d7-cicd-mini-project` branch's PR into `main`, the Actions tab shows a green run that ends with `databricks bundle deploy -t dev` succeeding — no manual CLI step from you.
# MAGIC

# COMMAND ----------

# MANUAL FILE (repo) - fill in the blank, save as .github/workflows/deploy-dev.yml
workflow_yml = """
name: Deploy to Dev
on:
  push:
    branches: [___]        # fill in
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t dev
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
"""
print(workflow_yml)


# COMMAND ----------

# MAGIC %md
# MAGIC **Mini-project done when:** Repo + branch exist, `databricks.yml` deploys two distinct jobs (dev/prod) confirmed via CLI, and a real push-to-`main` triggers an automatic dev deploy in GitHub Actions with no manual CLI command from you.
# MAGIC
# MAGIC ---
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B — 10 Exam Questions
# MAGIC
# MAGIC Mix of runnable code exercises and MCQs. For MCQs, the correct answer + explanation is included directly under the question (open-book study, not a graded quiz) — try to answer yourself before reading it.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1 (MCQ) — Branching strategy
# MAGIC
# MAGIC Which branching strategy does Databricks' own DAB tooling/examples implicitly assume, and why is a literal `dev`/`staging`/`prod` **branch-per-environment** model discouraged once you're using DABs?
# MAGIC
# MAGIC A. Git Flow, because `release/*` branches map cleanly to bundle targets
# MAGIC B. Trunk-based development with short-lived `feature/*` branches off `main`, because DAB `targets` already provide environment separation
# MAGIC C. Environment branches (`dev`/`staging`/`prod`), because it mirrors ADF's collaboration + publish branch pattern
# MAGIC D. No strategy matters — Databricks Repos don't support branch protection
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** DAB `targets` (dev/staging/prod) already give you environment-specific deployment (D7.2 §4–§5). If you *also* maintain literal environment branches, you get two competing sources of truth for "what is prod" — the branch AND the target. Trunk-based development (main + short-lived feature branches, D7.1 §6.1) is the model Databricks's official CI/CD examples use, keeping environment separation solely in the bundle layer.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2 (Code) — Bundle name interpolation
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC Write a Python function `resolved_job_name(base_name, target)` that reproduces what DABs does with `name: mini_project_job-${bundle.target}` — i.e., returns `"<base_name>-<target>"`.
# MAGIC
# MAGIC **Hint:** simple f-string; this mirrors the exact interpolation Databricks performs at deploy time (D7.2 §4.2).
# MAGIC
# MAGIC **Expected output:**
# MAGIC ```
# MAGIC resolved_job_name("mini_project_job", "dev")  -> "mini_project_job-dev"
# MAGIC resolved_job_name("mini_project_job", "prod") -> "mini_project_job-prod"
# MAGIC ```
# MAGIC

# COMMAND ----------

def resolved_job_name(base_name: str, target: str) -> str:
    # TODO: implement
    pass

print(resolved_job_name("mini_project_job", "dev"))
print(resolved_job_name("mini_project_job", "prod"))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3 (MCQ) — `mode: development` vs `mode: production`
# MAGIC
# MAGIC You deploy a bundle with a job that has a `schedule:` block (a daily cron trigger) to a target with `mode: development`. What happens to that schedule immediately after deploy?
# MAGIC
# MAGIC A. It runs immediately, once, then follows the cron schedule
# MAGIC B. It is automatically paused — you must manually resume it
# MAGIC C. It is deleted — schedules are not supported in development mode
# MAGIC D. It runs on the cron schedule exactly as configured, identical to production mode
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** `mode: development` auto-pauses schedules/triggers on deploy specifically so a developer's local iterative deploys don't spam-run a production-shaped cron job (D7.2 §5). `mode: production` leaves the schedule as configured (active unless you explicitly set `pause_status: PAUSED`).
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4 (Code) — Unit test with chispa-style dict comparison
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` (uses the `spark` session and `dedupe_customers` you built in Part A — run those cells first)
# MAGIC
# MAGIC Write a test function `test_no_duplicate_customer_ids()` that asserts the **output** of `dedupe_customers` has no duplicate `customer_id` values (i.e., `len(distinct ids) == len(rows)`).
# MAGIC
# MAGIC **Hint:** `df.select("customer_id").distinct().count()` vs `df.count()`.
# MAGIC
# MAGIC **Expected output:** Prints `"PASSED"` with no assertion error.
# MAGIC

# COMMAND ----------

def test_no_duplicate_customer_ids():
    out = dedupe_customers(spark.createDataFrame(customers_raw, columns))
    # TODO: assert distinct customer_id count == total row count
    print("PASSED")

test_no_duplicate_customer_ids()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5 (MCQ) — Where secrets belong
# MAGIC
# MAGIC Which of the following is the correct place to store a real database password used by a scheduled Databricks job deployed via a bundle?
# MAGIC
# MAGIC A. As a literal string value directly in `databricks.yml`, committed to Git
# MAGIC B. As a Databricks secret scope entry, referenced in the job config via `{{secrets/scope/key}}`
# MAGIC C. As a `variables:` default value in the bundle, with no `default` shown in Git history
# MAGIC D. Base64-encoded inside a comment in the notebook
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** Databricks secret scopes (D7.3 §4.2) keep the value out of Git entirely; jobs reference it by scope/key, and it's injected at runtime (e.g., via `dbutils.secrets.get(...)` or `spark_env_vars: {{secrets/scope/key}}`). CI-runner-side credentials (to reach Databricks itself) belong in the Git provider's own secret store (GitHub Secrets / Azure DevOps variable groups) — never in a file committed to the repo, and never merely obscured (like base64) rather than actually secured.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6 (Code) — Variable precedence resolution
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC DAB variable precedence (highest → lowest) is: **CLI `--var` → env var `BUNDLE_VAR_<name>` → target-level override → top-level default** (D7.2 §8.1).
# MAGIC
# MAGIC Write `resolve_variable(cli_var, env_var, target_var, default_var)` that returns the first non-`None` value in that precedence order.
# MAGIC
# MAGIC **Hint:** simple chain of `if x is not None: return x`.
# MAGIC
# MAGIC **Expected output:**
# MAGIC ```
# MAGIC resolve_variable(None, None, "dev_bronze", "bronze")      -> "dev_bronze"
# MAGIC resolve_variable(None, "env_schema", "dev_bronze", "bronze") -> "env_schema"
# MAGIC resolve_variable("cli_schema", "env_schema", "dev_bronze", "bronze") -> "cli_schema"
# MAGIC ```
# MAGIC

# COMMAND ----------

def resolve_variable(cli_var, env_var, target_var, default_var):
    # TODO: implement using the precedence order: cli_var > env_var > target_var > default_var
    pass

print(resolve_variable(None, None, "dev_bronze", "bronze"))
print(resolve_variable(None, "env_schema", "dev_bronze", "bronze"))
print(resolve_variable("cli_schema", "env_schema", "dev_bronze", "bronze"))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7 (MCQ) — 🔴 Free Edition / 🟣 Paid concept
# MAGIC
# MAGIC On Databricks **Free Edition**, which bundle resource configuration will fail validation or deployment?
# MAGIC
# MAGIC A. A job task with no `new_cluster:` block, relying on default serverless compute
# MAGIC B. A job task with `new_cluster: { node_type_id: "Standard_DS3_v2", num_workers: 4 }` (custom classic cluster)
# MAGIC C. A `resources.pipelines` block for a single active DLT/Lakeflow pipeline
# MAGIC D. A `targets.dev.variables.schema` override
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** Free Edition only offers **serverless compute** — custom classic clusters with specific node types/worker counts are not available (D7.2 §8 point 8). Omitting `new_cluster:` (A) and letting the task default to serverless works fine; a single DLT pipeline (C) is within Free Edition's "one active pipeline per type" limit; variable overrides (D) are unrelated to compute at all. On a paid/full workspace, option B would deploy normally — this is a Free-Edition-specific constraint, not a DAB syntax error.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8 (Code) — 🟡 LOCAL TERMINAL / CLI ONLY
# MAGIC
# MAGIC This one is inherently a shell command, not executable Python — but write it out precisely as a Python string so you internalize the exact syntax.
# MAGIC
# MAGIC **Task:** Assign a string `deploy_prod_cmd` containing the exact CLI command that validates, then a second string `run_prod_cmd` that runs job key `mini_project_job` against the `prod` target.
# MAGIC
# MAGIC **Hint:** `databricks bundle validate -t <target>`, `databricks bundle run <job_key> -t <target>` (D7.2 §6).
# MAGIC
# MAGIC **Expected output:**
# MAGIC ```
# MAGIC deploy_prod_cmd -> "databricks bundle validate -t prod"
# MAGIC run_prod_cmd    -> "databricks bundle run mini_project_job -t prod"
# MAGIC ```
# MAGIC

# COMMAND ----------

deploy_prod_cmd = None   # TODO: fill in the exact CLI command as a string
run_prod_cmd = None      # TODO: fill in the exact CLI command as a string

print(deploy_prod_cmd)
print(run_prod_cmd)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9 (MCQ) — Orphaned jobs
# MAGIC
# MAGIC You rename a job's `name:` field in `databricks.yml` from `etl_job-dev` to `customer_etl_job-dev`, **without** changing the YAML resource key (`resources.jobs.customer_etl:`). You redeploy. What happens?
# MAGIC
# MAGIC A. A brand-new job is created; the old `etl_job-dev` is left orphaned in the workspace
# MAGIC B. The existing job is renamed in place — no duplicate is created
# MAGIC C. The deploy fails with a naming conflict error
# MAGIC D. Both jobs exist, and DABs automatically deletes the old one
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** DABs tracks resource identity by **bundle name + YAML resource key**, not by the human-readable `name:` field (D7.2 §8 point 3). Changing just `name:` while keeping the resource key the same is treated as an update-in-place (rename). Orphaned duplicates happen when you change the **resource key itself** — that creates a new tracked resource and leaves the old one behind, requiring a manual `destroy`/delete.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10 (Code) — Validate bundle structure with PyYAML
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` (needs `pyyaml`; if missing: `pip install pyyaml` — this install step itself is 🟡 `LOCAL TERMINAL / CLI ONLY` if not already present in your environment)
# MAGIC
# MAGIC Given the `bundle_yaml_str` below (a deliberately simplified snippet), parse it and assert:
# MAGIC 1. `dev` target has `mode == "development"`
# MAGIC 2. `prod` target has a `run_as` key present
# MAGIC
# MAGIC **Hint:** `yaml.safe_load(...)`, then navigate `parsed["targets"]["dev"]["mode"]` etc.
# MAGIC
# MAGIC **Expected output:** Prints `"Bundle structure OK"` with no assertion error.
# MAGIC

# COMMAND ----------

import yaml

bundle_yaml_str = """
bundle:
  name: cicd-mini-project
targets:
  dev:
    mode: development
    default: true
  prod:
    mode: production
    run_as:
      service_principal_name: sp-abc-123
"""

parsed = yaml.safe_load(bundle_yaml_str)

# TODO:
# assert parsed["targets"]["dev"]["mode"] == "development"
# assert "run_as" in parsed["targets"]["prod"]

print("Bundle structure OK")


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Answer key summary (MCQs)
# MAGIC
# MAGIC | Q | Answer |
# MAGIC |---|---|
# MAGIC | Q1 | B |
# MAGIC | Q3 | B |
# MAGIC | Q5 | B |
# MAGIC | Q7 | B |
# MAGIC | Q9 | B |
# MAGIC
# MAGIC Code questions (Q2, Q4, Q6, Q8, Q10) are self-checked against the **Expected output** shown in each question — run your completed cell and compare.
# MAGIC