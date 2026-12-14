# D7.3 — CI/CD Pipelines, Testing, Promotion, and Secrets

**Module:** D7 — CI/CD with Databricks
**Exam mapping:** Associate → "Implementing CI/CD" (10%) · Professional → "Debugging and Deploying" (10%)

This file wires together D7.1 (Repos/Git) and D7.2 (DABs) into an actual **end-to-end CI/CD pipeline**: a Git push triggers automated tests and a bundle deploy, without a human running CLI commands by hand.

---

## 1. GitHub Actions integration

### 1.1 What / Why
**GitHub Actions** is GitHub's built-in CI/CD runner: YAML workflow files in `.github/workflows/*.yml` that execute on events (`push`, `pull_request`, `schedule`, `workflow_dispatch`). For Databricks, the workflow's job is almost always: *checkout code → install Databricks CLI → authenticate → run `databricks bundle validate`/`deploy`/`run`*.

Databricks publishes an official GitHub Action, **`databricks/setup-cli`**, that installs the CLI in a runner in one step.

### 1.2 A real, minimal workflow

```yaml
# .github/workflows/deploy-dev.yml
name: Deploy to Dev

on:
  push:
    branches: [main]

jobs:
  test-and-deploy:
    runs-on: ubuntu-latest
    environment: dev
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install test dependencies
        run: pip install pytest pyspark chispa

      - name: Run unit tests
        run: pytest tests/ -v

      - uses: databricks/setup-cli@main

      - name: Validate bundle
        run: databricks bundle validate -t dev
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}

      - name: Deploy bundle
        run: databricks bundle deploy -t dev
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
```

And a second workflow gated on tags/releases for prod:

```yaml
# .github/workflows/deploy-prod.yml
name: Deploy to Prod

on:
  push:
    tags:
      - "v*"

jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: prod          # can require manual approval via GitHub Environments
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t prod
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST_PROD }}
          DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_SP_CLIENT_ID }}
          DATABRICKS_CLIENT_SECRET: ${{ secrets.DATABRICKS_SP_CLIENT_SECRET }}
```
Note prod authenticates via **service principal OAuth (client ID/secret)**, not a PAT — see §4.

### 1.3 Free Edition practical note
GitHub-hosted runners reach out to your Free Edition workspace's **public REST API endpoint** to deploy — this is inbound traffic to Databricks's control plane, which is always reachable (it's how the web UI and your own local CLI reach it too). It is **not** affected by Free Edition's outbound-from-compute network restriction (that restriction applies to code *running inside* a notebook/job reaching out to arbitrary external sites, which is unrelated to CI calling the Databricks API from GitHub's side). So GitHub Actions → Free Edition workspace deploys work without any special network configuration.

## 2. Azure DevOps Pipelines integration

Same idea, different YAML dialect — relevant to you since you already know **ADF + Azure DevOps** release pipelines.

```yaml
# azure-pipelines.yml
trigger:
  branches:
    include: [main]

pool:
  vmImage: ubuntu-latest

variables:
  - group: databricks-dev-secrets   # Variable group holding DATABRICKS_HOST / TOKEN as secrets

steps:
  - task: UsePythonVersion@0
    inputs:
      versionSpec: "3.11"

  - script: pip install pytest pyspark chispa
    displayName: "Install test deps"

  - script: pytest tests/ -v
    displayName: "Run unit tests"

  - script: |
      curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
    displayName: "Install Databricks CLI"

  - script: databricks bundle validate -t dev
    displayName: "Validate bundle"
    env:
      DATABRICKS_HOST: $(DATABRICKS_HOST)
      DATABRICKS_TOKEN: $(DATABRICKS_TOKEN)

  - script: databricks bundle deploy -t dev
    displayName: "Deploy bundle"
    env:
      DATABRICKS_HOST: $(DATABRICKS_HOST)
      DATABRICKS_TOKEN: $(DATABRICKS_TOKEN)
```

**Relate to ADF:** this directly replaces the role of an ADF "Release pipeline" that deploys `ARMTemplateForFactory.json` with environment-specific parameter overrides. The Databricks version is arguably simpler: no ARM template, no linked-template staging storage account — just `databricks bundle deploy -t <target>` reading `databricks.yml` + target-specific variables. **Variable groups** in Azure DevOps play the same secret-holding role as **Azure DevOps library secrets** you'd already use for ADF's Key Vault-backed linked service secrets.

## 3. Testing notebooks/code — pytest for PySpark

### 3.1 What / Why
Unit testing Spark code is different from testing normal Python because you need a `SparkSession`. The goal: test your **transformation logic** (pure functions taking/returning DataFrames) in complete isolation from any live cluster, running in seconds on a laptop or a CI runner — this is exactly your local Jupyter/PySpark setup's use case.

### 3.2 Project layout (industry standard)
```
my-project/
├── databricks.yml
├── resources/
│   └── customer_etl_job.yml
├── src/
│   └── customer_etl/
│       ├── __init__.py
│       ├── transforms.py        ← plain functions, no notebook header
│       └── main.py               ← entry point (wheel task)
├── tests/
│   ├── conftest.py               ← shared pytest fixtures (SparkSession)
│   └── test_transforms.py
├── requirements-dev.txt
└── setup.py
```

### 3.3 `conftest.py` — the shared local SparkSession fixture
```python
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("pytest-pyspark-local")
        .config("spark.sql.shuffle.partitions", "2")   # keep tests fast
        .getOrCreate()
    )
    yield spark
    spark.stop()
```
This is a **plain local Spark session** — no Databricks connection needed at all for unit tests. This is why "logic lives in plain `.py` modules" (D7.1 §5) matters so much: `transforms.py` has zero Databricks-specific imports, so it runs identically under pytest-local-Spark, under Databricks Connect, or inside an actual Databricks job.

### 3.4 Example test
```python
# src/customer_etl/transforms.py
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def dedupe_customers(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.desc("updated_at"))
        ))
        .filter("rn = 1")
        .drop("rn")
    )
```
```python
# tests/test_transforms.py
from customer_etl.transforms import dedupe_customers

def test_dedupe_customers_keeps_latest(spark):
    data = [
        (1, "2024-01-01"),
        (1, "2024-06-01"),   # latest — should survive
        (2, "2024-03-01"),
    ]
    df = spark.createDataFrame(data, ["customer_id", "updated_at"])
    result = dedupe_customers(df).collect()

    assert len(result) == 2
    assert {r.customer_id: r.updated_at for r in result}[1] == "2024-06-01"
```

### 3.5 `chispa` — DataFrame assertion library
`pip install chispa` gives readable DataFrame-equality assertions (much better failure diffs than manual `.collect()` comparisons):
```python
from chispa.dataframe_comparer import assert_df_equality

def test_dedupe_exact(spark):
    ...
    assert_df_equality(result_df, expected_df, ignore_row_order=True)
```

### 3.6 Testing actual notebooks (not just extracted modules)
If a notebook can't be fully refactored into pure functions (common for exploratory/report notebooks), two options:
- **`%run` + `dbutils.notebook.run()` integration tests**, executed as an actual Databricks Job task in a dev target — these are **integration tests**, run *inside* Databricks (via `databricks bundle run` in CI), not pytest-local. Slower, but validate real behavior including Unity Catalog access, cluster startup, etc.
- **`nutter`** (a community/Databricks Labs testing framework specifically for notebook-level testing) — less commonly required for the exam, but good to know exists as the "if you truly must test at the notebook granularity" tool.

**Rule of thumb (also the exam's implied best practice):** maximize **unit-testable pure-function code** in plain modules; minimize what only an **integration test running on a real job** can validate.

## 4. Secrets in CI/CD

### 4.1 The three places secrets live, and which is which
| Where | Purpose | Example |
|---|---|---|
| **Git provider secrets** (GitHub Actions "Secrets", Azure DevOps "Variable Groups" / Key Vault-linked) | Credentials the **CI runner** needs to *reach and authenticate to* Databricks | `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, or SP `CLIENT_ID`/`CLIENT_SECRET` |
| **Databricks Secret Scopes** | Credentials **Databricks jobs/notebooks** need at runtime to reach *other* systems | JDBC password, storage account key, external API key referenced inside a notebook via `dbutils.secrets.get(scope, key)` |
| **Environment variables injected via DAB variables** | Non-secret, environment-specific config values | schema name, catalog name, log level — **not** for real secrets, since bundle YAML/state can be inspected |

**Never put a real secret as a literal value in `databricks.yml` or any file committed to Git** — even a "dev-only, low-risk" one. Treat the repo as public even if it's private.

### 4.2 Databricks secret scopes — what/why/how
```bash
# Create a scope (once)
databricks secrets create-scope my-scope

# Put a secret (value never printed back, never stored in Git)
databricks secrets put-secret my-scope db-password
```
Referenced inside a notebook:
```python
pwd = dbutils.secrets.get(scope="my-scope", key="db-password")
```
Referenced inside a job config (so it's injected as an env var without ever appearing in plaintext in the job definition):
```yaml
tasks:
  - task_key: load_to_sql
    spark_python_task:
      python_file: ../src/load.py
    new_cluster:
      spark_env_vars:
        DB_PASSWORD: "{{secrets/my-scope/db-password}}"
```

### 4.3 Authenticating CI to Databricks — PAT vs OAuth/service principal
- **Personal Access Token (PAT):** simplest, fine for solo learning/Free Edition practice — but tied to a human user; if that person leaves or rotates their password, CI breaks. Also every job/deploy shows as "run by" that human.
- **Service principal with OAuth M2M (client ID + client secret):** the **production-grade, recommended** pattern. A service principal is a non-human identity registered in the Databricks account; CI authenticates as it (`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` env vars, which the CLI picks up automatically), and `run_as: service_principal_name: ...` in `databricks.yml` (D7.2 §4) ensures deployed jobs run under that identity too — fully decoupled from any individual employee.
- **Free Edition caveat:** account-level service principal creation/management typically requires **account admin** capabilities that may be limited/simplified on Free Edition (which doesn't expose a full account console the way a paid multi-workspace account does). For hands-on Free Edition practice, **using a PAT is the pragmatic, expected approach**; understand the service-principal pattern conceptually for the exam and for what you'd do on a real paid/Azure-backed workspace.

## 5. Promoting code across environments — tying it all together

The full picture, dev → prod, combining D7.1 + D7.2 + this file:

```
1. Engineer branches off main: feature/DE-123-new-transform
2. Commits code (plain .py modules + thin notebooks) + pytest tests + updated resources/*.yml
3. Opens PR → GitHub Actions runs on the PR:
     - pytest (unit tests, local Spark, no Databricks needed)
     - databricks bundle validate -t dev (catches YAML/schema errors)
4. PR reviewed, approved, merged to main
5. Merge to main triggers "Deploy to Dev" workflow:
     - databricks bundle deploy -t dev
     - (optionally) databricks bundle run <job> -t dev as a smoke test
6. Once validated in dev, a release is cut (git tag v1.4.0, or a manual approval gate)
7. "Deploy to Prod" workflow triggers on the tag:
     - databricks bundle deploy -t prod   ← same YAML, same code, -t prod only difference
```

**The core CI/CD principle being tested here:** *the exact same artifact (code + bundle config) is promoted unchanged through environments; only the `-t <target>` and its associated variables/secrets change.* You never hand-edit code differently per environment — if you find yourself doing that, the pipeline design is wrong.

## 6. Edge cases and gotchas (exam-relevant)

1. **CI runners have no Spark/cluster by default.** `pytest` in CI uses a **local** `SparkSession` (`local[2]`) — it never touches your actual Databricks compute, so it's fast and free, but by the same token it **cannot** catch Databricks-runtime-only issues (Unity Catalog permissions, DBFS/Volumes paths, cluster-specific library conflicts). Those require an actual `databricks bundle run` integration-test step against a real dev job.
2. **Flaky tests from a shared/session-scoped SparkSession.** If tests mutate shared state (temp views, configs) without cleanup, order-dependent failures appear. Fix: use function-scoped fixtures for anything stateful, or explicitly reset (`spark.catalog.clearCache()`, drop temp views) between tests.
3. **`databricks bundle deploy` is not automatically idempotent-safe for schedules.** Redeploying with `mode: production` does **not** re-pause an already-running/active schedule — if you need to temporarily halt a prod job, set `pause_status: PAUSED` explicitly via a variable, don't assume redeploying "resets" it.
4. **Secret exposure in CI logs.** `set -x` / verbose shell tracing, or accidentally `echo`-ing an env var for "debugging," leaks secrets into CI logs which are often more widely readable than the secret store itself. GitHub Actions automatically masks known secret values in logs **only if** they were referenced via `secrets.X` — a secret value that arrived via a different code path (e.g., decoded from base64 first) will **not** be auto-masked.
5. **Rotating a token/secret breaks CI silently until the next run.** Because CI pulls secrets fresh each run, there's no "cached old value" — but if you rotate a PAT/SP secret in Databricks without updating the corresponding GitHub/Azure DevOps secret, the **next** pipeline run fails with an auth error; there's no proactive warning. Good practice: rotate in a PR that also updates a lightweight canary check, not silently out-of-band.
6. **Azure DevOps variable groups linked to Key Vault** need an explicit "Allow access to all pipelines" or per-pipeline authorization the first time — a very common first-run CI failure ("secret not found") that's actually a permissions/linking issue, not a bundle/code issue.
7. **Testing notebooks that use `dbutils`** — `dbutils` doesn't exist in a plain local pytest/Spark environment. Code that needs `dbutils.secrets.get(...)` or `dbutils.fs...` cannot be unit tested locally as-is; the fix (and best practice) is to **inject** such values as function parameters (dependency injection) rather than calling `dbutils` deep inside business logic — keeps the pure-function core testable, and pushes the one `dbutils` call to the thin notebook/entry-point layer only.
8. **GitHub Actions `environment:` protection rules** (required reviewers, wait timers) are how you implement a manual "approve before prod" gate without a separate tool — directly analogous to Azure DevOps's **pre-deployment approvals** on a release stage, which you've likely already configured for ADF's prod release stage.
9. **Bundle deploy failures mid-way can leave partial state.** If deploying multiple resources and one fails (e.g., a permissions error on the 3rd job), earlier successfully-created resources in that run are **not** automatically rolled back — you may need to manually fix and redeploy, or `destroy` and redeploy clean, depending on severity. This is unlike an all-or-nothing ARM template deployment in Azure — an important behavioral difference to remember when comparing to ADF/ARM promotion.
10. **CI/CD ≠ Data Orchestration.** A common beginner confusion: GitHub Actions/Azure DevOps pipelines **deploy** the job definitions; they do **not** typically *run* your production ETL on its ongoing schedule — that's the deployed Databricks Job's own `schedule:` (cron) doing the actual orchestration. CI's job ends once `bundle deploy` succeeds (plus maybe one smoke-test run); it does not stay "running" your pipeline day to day.

## 7. Full practice checklist for D7 (tying D7.1–D7.3 together)

- [ ] Repo with `main` + a `feature/*` branch, protected `main` requiring PR review (D7.1).
- [ ] A `databricks.yml` bundle with `dev`/`prod` targets, `mode: development`/`mode: production`, variable-driven schema names (D7.2).
- [ ] `src/<package>/transforms.py` with pure functions, plus `tests/test_transforms.py` using a local `conftest.py` Spark fixture, runnable both in your local Jupyter/venv and in CI.
- [ ] A GitHub Actions workflow: on PR → run pytest + `bundle validate`; on merge to `main` → `bundle deploy -t dev`; on tag → `bundle deploy -t prod` with an `environment:` approval gate.
- [ ] Databricks secrets scope created, one secret referenced via `{{secrets/scope/key}}` in a job's `spark_env_vars`, never hardcoded anywhere in Git.
- [ ] End-to-end proof: push a code change on a feature branch → PR → merge → watch GitHub Actions deploy to dev automatically → confirm the updated job appears in Databricks with no manual CLI step from you.

---
*This completes D7. Next roadmap item: D8.*
