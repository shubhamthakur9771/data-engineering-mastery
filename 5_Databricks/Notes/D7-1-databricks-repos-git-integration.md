# D7.1 — Databricks Repos and Git Integration

**Module:** D7 — CI/CD with Databricks
**Exam mapping:** Associate → "Implementing CI/CD" (10%) · Professional → "Debugging and Deploying" (10%)
**Prerequisite knowledge assumed:** PySpark (done), Azure Data Factory (done) — Git integration in ADF (via "Git configuration" in ADF Studio, linked to a collaboration branch + publish branch) is used as the reference point throughout.

---

## 1. What is a Databricks Repo (Git folder)?

A **Databricks Repo** — officially renamed **Git folder** in the newer UI, but still called "Repos" in the Associate exam and in the `databricks repos` CLI command group — is a workspace object that is a **live clone of a remote Git repository**, mounted directly inside your Databricks workspace folder tree (e.g. `/Workspace/Repos/<user>/<repo-name>` or `/Workspace/Users/<user>/<repo-name>` in the newer folder-based layout).

In plain terms: instead of notebooks living only inside Databricks (with Databricks's own internal, limited revision history), a Repo makes your **GitHub / GitLab / Azure DevOps / Bitbucket repository the source of truth**, and Databricks becomes just one more Git client that can clone, pull, commit, push, and switch branches — from inside the workspace UI or via CLI/API.

Think of it as the Databricks equivalent of cloning a repo onto your laptop and opening it in VS Code — except the "laptop" is your Databricks workspace, and the "files" can be notebooks, Python/SQL scripts, DAB configs, tests, and arbitrary files (images, YAML, JSON, `requirements.txt`, etc.).

## 2. Why does this matter? (the problem it solves)

Before Repos existed, Databricks notebooks had:
- Only **in-workspace revision history** (not real Git — no branches, no PRs, no diff review, no CI triggers).
- No standard way to **promote the same code** from a dev workspace to a prod workspace without manually exporting/importing `.dbc` archives.
- No way to plug into **peer review (Pull Requests)**, which is a hard requirement in almost every real data engineering team.

Repos solve this by giving Databricks **first-class Git semantics**: branch, commit, push, pull, merge, resolve conflicts — all from the workspace, backed by a real Git provider. This is what unlocks the entire CI/CD story in Databricks: Git is the trigger; DABs (D7.2) is the deployment mechanism.

**Relate to ADF:** In Azure Data Factory, "Git integration" connects the **ADF Studio factory** to a **collaboration branch** (usually `main`/`dev`), and every pipeline/dataset/linked service is serialized as JSON under a folder structure (`pipeline/`, `dataset/`, `linkedService/`, etc.). Publishing merges into `adf_publish` (an auto-generated deployment branch) which ARM-template-deploys the factory. Databricks Repos is conceptually similar but more granular and closer to "real" software engineering: there is no separate "publish branch" — your actual code files (notebooks/`.py`/`.sql`) are the artifacts, and **DABs** (not an auto-generated ARM branch) is what turns them into deployed jobs/pipelines.

## 3. Supported Git providers

Databricks Repos natively integrates with:

| Provider | Notes |
|---|---|
| **GitHub** (incl. GitHub Enterprise) | Most common; supports PAT and GitHub App-based auth |
| **GitLab** (incl. self-managed) | PAT-based auth |
| **Azure DevOps (Azure Repos)** | PAT-based auth; important if your org already uses ADF + Azure DevOps together |
| **Bitbucket Cloud/Server** | PAT / App password based |
| **AWS CodeCommit** | Legacy, being deprecated by AWS itself — rarely tested but may appear as a distractor option in exam questions |

**Setup steps (once per user, per workspace):**
1. Go to **User Settings → Linked accounts → Git integration**.
2. Choose the Git provider.
3. Supply a **Personal Access Token (PAT)** with `repo` scope (GitHub) or equivalent, plus your Git username/email.
4. This credential is **per-user**, not per-workspace — every collaborator links their own account. (Service principals use a different mechanism — see §7 edge cases.)

**On Databricks Free Edition:** Git integration is available and works exactly the same way — you link your GitHub account with a PAT under User Settings, then clone a repo into `/Workspace`. This is one of the few CI/CD-relevant features that is **not** paid-tier-gated. The main Free Edition constraint is on **compute** (serverless only, limited concurrency), not on Git/Repos functionality itself.

## 4. Creating and using a Repo

### Via UI
Workspace → **Repos** (or **Git folders**) → **Add Repo** → paste the clone URL → choose branch.

### Via CLI (`databricks repos`)
```bash
# Create/clone a repo into the workspace
databricks repos create \
  --url https://github.com/<org>/<repo>.git \
  --provider gitHub \
  --path /Workspace/Users/<you>/<repo-name>

# List repos
databricks repos list

# Update (pull latest / switch branch)
databricks repos update <repo-id> --branch feature/d7-cicd

# Delete
databricks repos delete <repo-id>
```

### Inside a Repo, from the UI, you can:
- Create/switch **branches** (a dropdown at the top of the Repo view).
- **Pull** the latest remote changes.
- **Stage, commit, and push** changes — including a diff view per file.
- Resolve **merge conflicts** via a built-in text-based conflict resolution UI (not as rich as VS Code's 3-way merge, but functional for notebooks).
- Create a **Pull Request** — Databricks will deep-link you out to the Git provider's PR page; PR review itself always happens in GitHub/GitLab/Azure DevOps, **not** inside Databricks.

## 5. File formats inside a Repo — critical exam detail

This is one of the most commonly misunderstood/tested points:

- A **notebook exported as source format** (`.py`, `.sql`, `.scala`, `.r`) contains a special header comment:
  ```python
  # Databricks notebook source
  # MAGIC %md
  # MAGIC ## My markdown cell
  # COMMAND ----------
  print("hello")
  ```
  The `# COMMAND ----------` markers delineate cells, and `# MAGIC` prefixes magic commands (`%sql`, `%md`, `%run`, etc.). This lets a plain `.py` file **render as a multi-cell Databricks notebook in the UI** while remaining valid, linear Python for tools like `pytest`, `black`, `ruff`, or plain `python file.py` execution outside Databricks.
- A **`.ipynb`** file (Jupyter format) is also supported natively in Repos since Databricks added Jupyter-format notebook support — useful for you specifically, since you already have a local Jupyter/PySpark setup and may want to move notebooks between the two seamlessly. `.ipynb` files sync their outputs/cells more literally with classic Jupyter.
- Any **non-notebook file** (`.py` without the header comment, `requirements.txt`, `conftest.py`, `README.md`, YAML configs) is treated as a **plain workspace file**, viewable/editable but not "run as notebook" unless explicitly imported that way.

**Industry standard convention:** production PySpark logic should live in **plain `.py` modules** (no notebook header), organized as an installable Python package (`src/my_project/...`), with **thin notebooks or workflow tasks** that just call into that package. This is what makes `pytest` testing (D7.3) and code reuse possible — you cannot easily unit-test a `# Databricks notebook source` file with pytest without extra tooling, but you can trivially test a plain `.py` module.

## 6. Branching strategy for notebooks/pipelines

There is no Databricks-specific branching model — it's standard Git branching, but applied with data-engineering-specific conventions.

### 6.1 Common strategies (know all three for the exam)

**a) Trunk-based development (most recommended for small-to-mid DE teams)**
- Single long-lived branch: `main`.
- Developers branch off `main` into short-lived `feature/<ticket-id>-<short-desc>` branches, e.g. `feature/DE-482-add-customer-scd2`.
- Merge back into `main` quickly (ideally < 1–2 days) via PR + review + CI checks.
- `main` is always deployable; environment promotion is handled by **DAB targets** (dev/staging/prod), not by long-lived environment branches.
- This is the strategy Databricks's own official DAB CI/CD examples (GitHub Actions templates) assume.

**b) Git Flow (heavier, common in larger/regulated orgs)**
- Long-lived branches: `main` (prod), `develop` (integration).
- Supporting branches: `feature/*` (off `develop`), `release/*` (stabilization before merging to `main`), `hotfix/*` (off `main`, for urgent prod fixes).
- More ceremony, more merge overhead — but gives a clear "release candidate" stage, which some regulated data platforms (finance, healthcare) require for audit trails.

**c) Environment branches (`dev` / `staging` / `prod` as literal branches)**
- Tempting because it mirrors ADF's collaboration-branch + `adf_publish` pattern, **but Databricks best practice explicitly discourages this** when you're using DABs, because DABs already gives you environment separation via `targets` in `databricks.yml` (D7.2). Using both environment branches **and** DAB targets creates duplicate, conflicting sources of truth for "what is prod."
- Where it's still fine: simple projects with no DABs, where a merge to `main` triggers a "deploy to prod" pipeline and a merge to `dev` triggers "deploy to dev," with no bundle abstraction at all.

### 6.2 Recommended for you (Free Edition + local Jupyter + learning path)
Use **trunk-based development**:
```
main                                   ← always-deployable, protected branch
 └── feature/d7-repos-setup            ← your working branch, short-lived
 └── feature/d7-dab-basic-job
 └── feature/d7-cicd-github-actions
```
Naming convention (industry standard, matches Jira/Azure Boards ticket-linking habits):
`<type>/<ticket-or-topic>-<kebab-case-short-description>`
Types: `feature/`, `bugfix/`, `hotfix/`, `chore/`, `release/`.

### 6.3 Branch protection rules (configured in GitHub/Azure DevOps, not Databricks)
- Require PR before merging to `main`.
- Require status checks to pass (this is where CI — D7.3 — plugs in: `pytest` job, `databricks bundle validate` job).
- Require at least 1 approving review.
- Disallow force-push to `main`.

## 7. Edge cases and gotchas (exam-relevant)

1. **Repos are per-user by default.** Two engineers working on the "same" Repo path actually each have their **own clone** under their own `/Workspace/Users/<user>/...` path (unless using the newer shared **Git folders in `/Workspace/`** top-level structure). This surprises people coming from a single shared filesystem mental model.
2. **Sparse checkout** is supported for very large monorepos — you can configure a Repo to only check out specific subdirectories (`Sparse checkout mode` when adding the repo), useful when only part of a huge company monorepo is Databricks-relevant.
3. **Working branch size limit is 1 GB**; files > 10 MB can't be previewed in the UI. Git operations (clone/pull) are capped at 2 GB memory / 4 GB disk **per operation** — cloning a 5 GB repo in one shot fails, but incremental pulls after an initial smaller clone can succeed. If you hit this, use sparse checkout or split the repo.
4. **Merge conflicts on notebooks** are messier than on plain code, because the `# COMMAND ----------` structure means a conflict often spans what looks like an entire cell. This is another reason production logic belongs in plain `.py` modules, not notebooks — plain Python diffs/merges cleanly with standard Git tooling.
5. **`%run` and relative notebook references break across branches/paths** if you hardcode absolute workspace paths (e.g. `/Workspace/Users/alice/utils`). Best practice: use **relative repo-relative imports** (`sys.path.append` to a repo-relative path, or better, install your package with `pip install -e .` referencing the repo root) so the same code works regardless of which user's clone or which branch checked it out.
6. **Automatic sync to production is a trap.** A Repo checked out on a specific branch does **not** auto-update when someone pushes new commits to that branch upstream — you (or a CI job via API/CLI) must explicitly `git pull` / `databricks repos update`. This is exactly the hook automated CI/CD pipelines use: a CI job authenticates via **service principal**, calls `Repos API`/CLI to update the Repo to latest `main` after a merge, or (more commonly with DABs) simply redeploys the bundle rather than touching a Repo checkout at all.
7. **Service principals, not personal accounts, should own CI's Git credentials.** Linking Git via a human's PAT is fine for interactive dev; production CI/CD pipelines should authenticate to Databricks using a **Databricks service principal** with its own Git credential configuration (`Git Credentials API`), so pipeline runs don't break when an employee leaves or rotates their personal token.
8. **Free Edition nuance:** outbound network access from Free Edition compute is restricted to a limited allow-list of trusted domains. This affects *runtime* network calls from notebooks (e.g., hitting an arbitrary external API), **not** the Git-clone operation itself (which is a workspace-control-plane operation, not compute-plane) — so Repos/Git works normally on Free Edition, but if a subtopic later has your notebook code call out to an arbitrary external REST API at runtime, that's a Free Edition edge case to watch for separately (not a D7 topic, but worth remembering).
9. **Renaming "Repos" → "Git folders":** Databricks has been migrating UI terminology from "Repos" to "Git folders" as part of a unified `/Workspace` file browser. The **CLI command group is still `databricks repos`** as of now, and the Associate exam objective is literally titled "Repos" — expect exam questions to use the older terminology even as the product UI shows the newer one.
10. **`.gitignore` matters.** Databricks will happily let you commit notebook checkpoint files, `.ipynb_checkpoints/`, `__pycache__/`, local venv folders, or DAB build artifacts (`.databricks/`) if you don't exclude them. Standard `.gitignore` for a Databricks + PySpark + DAB project:
    ```
    .databricks/
    __pycache__/
    *.pyc
    .ipynb_checkpoints/
    .venv/
    build/
    dist/
    *.egg-info/
    .DS_Store
    ```

## 8. Practice checklist for this subtopic

- [ ] Create a GitHub repo, e.g. `databricks-cicd-practice`.
- [ ] Link your GitHub account in Databricks Free Edition (User Settings → Git integration) with a PAT.
- [ ] Clone it into your workspace as a Repo.
- [ ] Create branch `feature/d7-repos-setup`.
- [ ] Add a plain `.py` module (no notebook header) with one simple PySpark function, plus a thin notebook (`# Databricks notebook source` header) that imports and calls it.
- [ ] Commit, push, open a PR to `main` from GitHub's UI, merge it.
- [ ] Locally: `git clone` the same repo into your Jupyter/venv setup and confirm the plain `.py` module runs identically outside Databricks (proves the "no notebook-only logic" discipline worked).

---
*Next: D7.2 — Databricks Asset Bundles (DABs) and `databricks.yml` structure.*
