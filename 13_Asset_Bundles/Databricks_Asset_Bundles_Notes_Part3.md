# Databricks Asset Bundles (DABs) – Revision Notes

## Part 3 of 3: Git Folders, Web Terminal, Variables, DLT Pipelines, Overrides, Destroy, GitHub Push

> **Where we are:** Parts 1 and 2 covered CLI setup, authentication, bundle structure, YAML, jobs, presets, snapshots and prod deployment using local VS Code. This final part does the same work from inside **Databricks** using **Git folders**, and adds environment variables and a modern pipeline.

---

## 1. Why use Databricks Git folders and the web terminal?

- **Git folders** were previously called **Repos**. They let you work on different branches in isolation so you don't overlap with other people's changes.
- Many big organizations **don't allow a local terminal** with access to the cloud (you could run anything from it, so it's risky). They keep everything in the cloud and you use the **web terminal** instead.
- Some things are also hard locally:
  - Running Spark code needs a **cluster** attached. Locally you'd need Databricks Connect, a virtual environment, a cluster ID, etc.
  - The **new pipeline (Lakeflow) code editor** is available **only in the Databricks UI**.
- Basic Git knowledge is assumed (branches, commit, push, pull request). If you don't have it, learn Git first.

### Prerequisites
- A **GitHub account** and a **GitHub repo** (private or public). The video uses a private repo named `asset-bundles` containing only a README.
- The GitHub repo acts as the **remote repository**.

---

## 2. Linking GitHub to Databricks

1. In the workspace, click your **profile icon → Settings → Linked accounts**.
2. **Add Git credential** → give a nickname (e.g., `GitHub`).
3. Two options: **Link Git account** (the current recommended way) or **Personal Access Token** (the older method). Choose **Link Git account** → **Link** → authorize with your GitHub login.
4. You'll see *"Link success"*.

### Clean up first
Delete the old `.bundle` folders (dev and prod) so you start fresh.

---

## 3. Creating the Git folder

1. In **Home**, choose **Create → Git folder**.
2. In the GitHub repo, click **Code** and copy the **HTTPS clone URL**; paste it into Databricks.
3. The **Git provider** is auto-detected (GitHub) and the **folder name** defaults to the repo name (keep it).
4. Click **Create Git folder**. You get a folder with the repo icon, and the **`main`** branch with the README.

### Create a feature branch
- Don't work directly on `main`.
- Click the branch button → **Create branch** → name it `feature-branch`.

**Troubleshooting (likely error on first try):**
- You may see an error saying you can't create the branch.
- Click the **first URL in the error message**; it asks you to **install the Databricks app in your GitHub account**. Approve it.
- This is a **one-time task**. After that, branch creation works.

---

## 4. Opening the web terminal

- The terminal needs a **cluster/compute**, so you first create a notebook:
  - Create a **demo notebook** (`demo`) inside the repo folder, attach compute (serverless / environment version 3).
  - Open the terminal via the **terminal icon / "Web terminal"** option. Open it **in a new window** for a dedicated session.
- It works just like the VS Code terminal.

### Initialize the bundle from the terminal
1. `cd` into the repo folder first (otherwise `bundle init` won't run in the right place):
   ```bash
   cd /Workspace/Users/<your-user>/asset-bundles
   databricks bundle init
   ```
2. **No `.databrickscfg` needed**: authentication is handled by the UI session.
3. Use the same answers (default Python template, project name **`dab_project`**, yes to all).
4. `cd dab_project` to enter the bundle.

### Clean up the generated project
Remove sample files in `resources/`, `source/` etc., as before.

### Update `databricks.yml`
- Change the **host** (the sample one is a placeholder). Get it from **Compute → SQL warehouse → Serverless → Connection details**, or copy from the browser URL (include `https://`).
- All changes happen on the **feature branch**.

---

## 5. Developing a realistic notebook with variables

Because we now have a cluster, we can write real code.

### The notebook
- Create folder `source/notebooks` and a notebook called **`ingestion`** (there was a sample catalog `asset_bundles` created via the UI in Part 1).
- Base query:
  ```sql
  SELECT * FROM asset_bundles.information_schema.columns
  ```
- Run it with Spark:
  ```python
  spark.sql("select * from asset_bundles.information_schema.columns")
  ```

### Making the catalog dynamic (parameter / widget)
In real projects you'd have different catalogs per environment: **dev catalog, QA catalog, prod catalog**. So the catalog name must not be hardcoded.

```python
dbutils.widgets.text("catalog_name", "asset_bundles")
catalog_name = dbutils.widgets.get("catalog_name")

df = spark.sql(f"select * from {catalog_name}.information_schema.columns")
display(df)
```
- The widget makes the value changeable at job-run time (needed for QA/prod).

---

## 6. Creating a job for the notebook (UI first, then YAML)

1. **Create → Job**, name it **`ingestion job`**.
2. Task type: Notebook; pick the notebook from the repo path (`.../asset-bundles/dab_project/source/notebooks/ingestion`).
3. Add a **parameter**: key `catalog_name`, value `asset_bundles` (default; will be overridden by the bundle).
4. Create the task.
5. **Three dots → Edit as YAML** → copy.

### Put the YAML into the bundle
- Create `resources/jobs/job.yml` and paste.
- **Fix the notebook path** to a relative one (two levels up) and include the extension:
  ```yaml
  notebook_path: ../../source/notebooks/ingestion.ipynb
  ```
- **Replace the hardcoded parameter** with a variable:
  ```yaml
  base_parameters:
    catalog_name: ${var.catalog_name}
  ```

---

## 7. Environment variables in bundles

### Where to define variables
- **Best practice (as taught):** define them in the **parent `databricks.yml`** so it's more readable.
- Alternative: create `resources/variables/variables.yml` (anything under `resources` gets included).

### Syntax to declare
```yaml
variables:
  catalog_name:
    description: Catalog to use
    default: asset_bundles
```
- `description` is optional.
- Providing a **default** is common practice (typically the **dev** value) so nothing breaks if you forget to pass one.

### Syntax to reference
```yaml
${var.catalog_name}
```
- Use `${var.<variable_name>}`.
- ⚠️ Common mistake made in the video: writing `${va.catalog_name}` or `${where.catalog_name}`. It must be **`var`** (error: "a managed resource `va` has been declared in the root" – fixed by writing `var`).

---

## 8. Adding a Lakeflow / DLT pipeline into the bundle

You don't need deep DLT knowledge here, only how to **include a pipeline in a bundle**. (Declarative pipelines = the newer name for Delta Live Tables.)

### Enable the new editor
- **Settings → Developer →** turn on **Lakeflow pipeline editor** (and tabs for notebooks and files).

### Create a basic pipeline
1. **Jobs & Pipelines → Create → ETL pipeline**.
2. Name it `demo pipeline`; choose catalog `asset_bundles` and a schema (e.g., `bronze`); language **Python**.
3. Remove the unnecessary sample files and add `transformations.py`:
   ```python
   import dlt

   @dlt.table
   def transformed_data():
       return spark.range(10)
   ```
4. Use **Run pipeline → Dry run** (always dry-run first).

### Move the pipeline code inside the bundle (critical)
- By default, the pipeline's root folder is **outside your bundle**.
- Change the **root folder** to a location inside the bundle: **`source/pipelines/demo_pipeline`**, so the code is part of the bundle.
- The structure includes folders such as `transformations`, `exploration`, `utilities`.

### Get the pipeline YAML
- Open the pipeline → **View settings YAML** → copy.
- Create `resources/pipelines/demo_pipeline.yml` and paste.

### Fix paths in the pipeline YAML
- **`root_path`**: relative; the root folder of the **whole pipeline project** (not just the transformation files):
  ```yaml
  root_path: ../../source/pipelines/demo_pipeline
  ```
- **Transformations glob/path:** relative too:
  ```yaml
  libraries:
    - glob:
        include: ../../source/pipelines/demo_pipeline/transformations/**
  ```
  - Whatever is in the **`transformations`** folder gets executed as the pipeline (this is the folder name configured in the new UI).
  - If you rename it (e.g., `enriched`), you **must change it here** too.
- **Catalog:** make it dynamic:
  ```yaml
  catalog: ${var.catalog_name}
  ```

---

## 9. The complete `databricks.yml` for this setup

Make sure the dev target has presets and the prod target has permissions:

```yaml
bundle:
  name: dab_project

include:
  - resources/*.yml
  - resources/**/*.yml

variables:
  catalog_name:
    description: Catalog name
    default: asset_bundles

targets:
  dev:
    mode: development
    default: true
    presets:
      name_prefix: "dev_${workspace.current_user.short_name}_"
      source_linked_deployment: false
    workspace:
      host: https://<workspace-url>

  prod:
    mode: production
    workspace:
      host: https://<workspace-url>
      root_path: /Workspace/Users/<your-user>/prod/.bundle/${bundle.name}/${bundle.target}
    permissions:
      - group_name: admins
        level: CAN_MANAGE
```

---

## 10. Validate, summary, and deploy from the web terminal

```bash
databricks bundle validate --target dev
databricks bundle summary  --target dev
databricks bundle deploy   --target dev
```

- **Validate** shows bundle name, target, host, user, path and "Validation OK".
- **Summary** gives a more detailed view; here you'll see **two resources: the job and the pipeline**.
- The pipeline editor path is the trickiest part of bundles, and now you know the necessary configuration (root path, transformations path).
- You can ignore the **metastore-related warning/error** in free edition.
- After a successful deploy: both the **job and the pipeline** appear in Jobs & Pipelines, with the dev prefix.
  - Open the job → **Edit as YAML** → `catalog_name` shows the **default value** (`asset_bundles`) since nothing was overridden.
  - Pipeline settings show the bundle (`.bundle`) path, because `source_linked_deployment` is **false**.

---

## 11. Overriding variables at deploy time (e.g., for prod)

### The flag
Explore: `databricks bundle deploy -h` → look at **`--var`** ("set values for variables defined in the bundle config").

```bash
databricks bundle deploy --target prod --var="catalog_name=asset_bundles_prod"
```
- Format: `--var="<variable_name>=<value>"`.
- (The video spells the command wrongly once: it's `databricks`, not `datab bricks`; and the target must be `prod`, not `dev`.)

### Real-world problem you'll hit
- Error: **"cannot create pipeline: catalog `asset_bundles_prod` doesn't exist."**
- Meaning: the override works, but the catalog isn't there.
- Fix: create the catalog **`asset_bundles_prod`** in the UI (Catalog → Create catalog), then redeploy.
  - Real projects require such errors to be fixed along the way; this is the realistic part of data engineering.

### Verify
- Deployed resources: **demo pipeline** and **ingestion job** (in `prod/.bundle/dab_project/prod/...`).
- Job YAML shows `catalog_name = asset_bundles_prod` → **overridden successfully**.
- Pipeline settings also show the overridden catalog.
- Jobs and pipelines refer to the notebook/code **inside the prod bundle path** (not your dev path) because `source_linked_deployment: false`.

---

## 12. Destroying a bundle

```bash
databricks bundle destroy -h
databricks bundle destroy --target prod
```

- **Destroy all resources deployed by this bundle** from the workspace.
- What happens:
  1. Deletes **everything inside the `.bundle` folder** for that target (the folder remains but is **empty**).
  2. Deletes **all jobs and pipelines** deployed by the bundle.
- You'll get a **warning** that this is **permanent and can't be reverted**; confirm to proceed ("deleting files… destroy complete").
- Afterwards: the prod folder's `.bundle` is empty, and the production jobs/pipelines are gone from Jobs & Pipelines.
- Flags: `--target` plus the normal global flags (including variables).
- Use case: you want to **remove everything** you deployed.

---

## 13. Pushing your work to GitHub and merging

### Why this matters for the data engineer
- **You** (the data engineer) build the bundle, YAML files, and structure, then verify you can deploy to multiple environments.
- A **DevOps/CI-CD engineer** then **automates** deployment to QA/prod using your bundle.
- That's why you must know how to build bundles even though someone else automates them.

### Steps
1. In the Git folder, click the **branch (`feature-branch`)** button.
2. Write a commit message (e.g., "bundle development") → **Commit & push**.
   - Commits your changes **and** pushes the branch to the remote repo.
3. In GitHub: the new **`feature-branch`** shows with recent pushes (`main` still has only the README).
4. Click **Compare & pull request → Create pull request → Merge pull request → Confirm merge**.
   - `main` on GitHub now contains the bundle (`dab_project`).
5. **Sync the local (Databricks) `main`:** its Git folder is still behind.
   - Switch to the `main` branch in the Git folder → click **Pull** → confirm (it may warn about clearing outputs; confirm).
   - Now it has all the changes that exist in the remote `main`.

---

## 14. Final recap of the whole course

**Concepts**
- DABs = **end-to-end project definition** deployed as one unit; built **on top of the Databricks CLI** (itself a wrapper over REST APIs).
- Bundles sit on the **CD side** of CI/CD.

**Workflow**
1. Install the **CLI**, authenticate via **U2M** (profile stored in `.databrickscfg`).
2. `databricks bundle init` → structure (`resources`, `source`, `.databricks`, `databricks.yml`, etc.).
3. Develop notebooks/pipelines; create jobs/pipelines in the **UI**, copy their **YAML** into `resources/...`.
4. Use **relative paths** and file extensions; set **`source_linked_deployment: false`**.
5. Define **targets** (dev with `mode: development` + presets; prod with `mode: production`, `permissions`, `root_path`).
6. Use **variables** (`${var.name}`) and override with `--var` at deploy time.
7. **Validate → Summary → Deploy** (`--target <env>`); use **Destroy** to clean up.
8. **`.databricks`** holds per-target snapshots for incremental deploys; delete it if manual changes at the target cause drift.
9. Use **Git folders + web terminal** when local development isn't allowed or when you need clusters and the new pipeline editor.
10. **Commit → push → PR → merge → pull** to share your bundle.

**Key commands cheat sheet**

| Task | Command |
|---|---|
| Check CLI version | `databricks -v` |
| Login/profile | `databricks auth login` |
| List profiles | `databricks auth profiles` |
| Initialize bundle | `databricks bundle init` |
| Validate | `databricks bundle validate --target <env>` |
| Summary | `databricks bundle summary --target <env>` |
| Deploy | `databricks bundle deploy --target <env>` |
| Deploy with override | `databricks bundle deploy --target <env> --var="name=value"` |
| Destroy | `databricks bundle destroy --target <env>` |
| Help | `databricks bundle -h` |

**🎉 That completes all 3 parts of the revision notes.**
