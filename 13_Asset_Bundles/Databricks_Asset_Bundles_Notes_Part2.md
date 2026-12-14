# Databricks Asset Bundles (DABs) – Revision Notes

## Part 2 of 3: CI/CD Concept, Bundle Init, Structure, YAML, Deployment, Presets, Snapshots, Prod

> **Where we are:** Part 1 covered setup, CLI installation and authentication (profile `dev`). Now we build and deploy our first bundle.
> **Coming in Part 3:** Git folders, web terminal, environment variables, DLT pipelines, overriding variables, destroy, pushing to GitHub.

---

## 1. First, the big picture: CI/CD and DevOps

Before asset bundles, understand where they fit.

- DevOps is an **endless loop**:
  **Plan → Code → Build → Test → Release → Deploy → Operate → Monitor → (back to Plan)**
- The **left half** is the **Dev** side = **Continuous Integration (CI)**.
- The **right half** is the **Ops** side = **Continuous Deployment/Delivery (CD)**.
- **Asset bundles fit into the right half**, the deployment part.

### What are Databricks Asset Bundles (DABs)?

- A **new way to deploy changes to different environments** (dev, QA, prod).
- They make your CI/CD workflow **easy, efficient, and easy to reconfigure**.
- A tool to facilitate adopting **SDLC (software development life cycle)** best practices, which is the backbone of CI/CD.
- Bundles let you include **metadata alongside your project source files**, and describe Databricks **resources** (jobs, pipelines) **as source/code**.
- **A bundle is an end-to-end definition of a project**: how it is structured, tested, deployed, its targets/environments, profiles, everything.
- A bundle is a **collection of source files and metadata deployed as a single unit** to your target environment. It includes:
  - Infrastructure/resources
  - Source files (notebooks, Python files)
  - Definitions and settings for resources (jobs, DLT pipelines)
  - Unit tests, integration tests
- That's why it's called an **asset bundle**: everything is bundled into one folder.

### When should you use bundles?
- Whenever you develop data/analytics/ML projects in a **team-based environment**. Bundles help organize and manage source files, ensure smooth collaboration, and streamline processes.

### Requirements
- **Databricks CLI** installed (the backbone).
- Databricks runtime version (if not using serverless; with serverless it's fine).

---

## 2. Initializing a bundle

With an **empty folder** open in VS Code, run:

```bash
databricks bundle init
```

Prompts and answers used in the video:

| Prompt | Answer |
|---|---|
| Which template? | Press Enter (**default Python**) |
| Unique project name | `dab_tutorial` (just a project name) |
| Include a sample notebook? | Yes |
| Include a Lakeflow (DLT) pipeline? | Yes |
| Include a Python package? | Yes |
| Use serverless compute? | Yes (only option) |

The bundle folder is created automatically.

### Important practice: open the project folder itself
- Use **File → Open Folder** and open the **`dab_tutorial`** folder (the bundle folder itself), not the parent.
- Benefit: you don't have to `cd` into the bundle every time you run a terminal command. You are now "inside the bundle".

---

## 3. Bundle folder structure

| Folder / File | Purpose |
|---|---|
| **`.databricks/`** | The **transaction log / state** of the bundle (like `_delta_log` in Delta Lake, or `.git` in Git). Covered in detail below. |
| `.vscode/` | Only for VS Code settings; ignore it. |
| **`fixtures/`** | For test fixtures; may be empty (a `.gitkeep` file just makes Git track the empty folder). |
| **`resources/`** | Where you keep YAML definitions of **resources** (jobs, pipelines). |
| **`scratch/`** | A **scratchpad**: quick analysis, prototypes, test reads that you **don't want to deploy or track**. It is listed in `.gitignore`, so it is **not deployed**. |
| **`src/` (shown as `source`)** | **Very important.** Holds all **source code**: notebooks, files, scripts. |
| `tests/` | Unit/integration tests. |
| `databricks.yml` | **The backbone/parent configuration file** of the bundle. |
| `.gitignore` | Files to ignore (e.g., `scratch`). |
| Others | `pyproject.toml`, `README.md`, etc. |

**Notes on structure**
- Your structure may differ depending on the options you chose in `bundle init`. It's **not mandatory** to use the same naming convention; you can structure the project how you like.
- The presenter likes this structure, so he answers "yes" to everything and then **deletes the sample files** (keeping the folders).
- For the demo, the sample files in `resources`, `source`, and `tests` were deleted to leave an **empty skeleton**.

---

## 4. Preparing the workspace

- In the Databricks workspace, delete any sample content in Home.
- Create a folder called **`prod`** in your home (this simulates a production environment inside the same workspace; used later).

---

## 5. Creating and deploying a first notebook

1. In VS Code: inside `source/` create a folder **`notebooks`**.
2. Inside it create **`notebook1.ipynb`** (`.ipynb` = IPython notebook) with a simple cell: `print("hello world")`.
   - You can't run Spark code here because there is no cluster attached. This is **just development**.
3. Think of it like agile sprints: in Sprint 1 you might only build 2–3 notebooks and want to deploy **just those**.

### The YAML file (`databricks.yml`) – basics

- **YAML** = "YAML Ain't Markup Language" / "Yet Another Markup Language".
- It's a **human-readable alternative to JSON**. JSON gets messy for hierarchical key-value data; YAML is easy to read and interpret.
- CI/CD and DevOps configuration files **prefer YAML**.
- Syntax basics:
  - `key: value` (no double quotes needed)
  - Lists use hyphens:
    ```yaml
    my_list:
      - 1
      - 2
      - 3
    ```
    (Inline lists are possible too, but the hyphen form is recommended.)
  - `include:` is a **list** of file paths.

### Reading the parent file section by section

1. **`bundle:`** – the bundle `name` (matches your project name `dab_tutorial`) and a `uuid` identifier (no need to worry about it).
2. **`include:`** – lists which other YAML files to include (explained below with `resources`). You can delete the `artifacts` section (we're not covering wheels).
3. **`targets:`** – environments such as **dev**, **prod** (or QA/test). You deploy to different environments using targets.

**Default dev target:**
```yaml
targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://<your-workspace-url>
```
- `mode: development` creates a **development copy**, and deployed resources get **prefixed with `dev <your username>`** (explained under Presets).
- `default: true` makes it the default target.
- `workspace.host` – your workspace URL.

### Deploying

Explore bundle commands:
```bash
databricks bundle -h
```
You'll see: `deploy`, `deployment`, `destroy`, `generate`, `init`, `validate`, `summary`, `run`, etc.

Deploy to dev:
```bash
databricks bundle deploy --target dev
```
Output: building Python artifact → uploading files → uploading bundle → done.

**Result in the workspace:**
- A **`.bundle`** folder appears under your Home.
- Path structure: `.bundle / <project name> / <target name> / files / ...`
- You'll see `source`, `fixtures`, `.vscode`, etc.
- **`resources` folder is not deployed when empty** (empty folders aren't uploaded).
- `scratch` is **not deployed** because it's in `.gitignore`.
- Open `source/notebooks/notebook1` and you see the exact code you wrote.

---

## 6. Deploying a Job through the bundle

Notebooks are easy; the more realistic case is deploying a **Databricks workflow job** that orchestrates notebooks.

### Recommended approach
- **Create the job using the Databricks UI first**, then extract its YAML. Writing job YAML from scratch by hand is error-prone (there's code behind every UI element).

### Steps

1. In the workspace: **Jobs & Pipelines → Create → Job**.
2. Add a task of type **Notebook**; pick the notebook path from the deployed bundle location: `.bundle/dab_tutorial/dev/files/source/notebooks/notebook1`.
3. Compute: **Serverless**. Create the task, rename the job (e.g., `demo job`).
4. Click the **three dots → "Edit as YAML"** and copy the YAML.
5. Put the YAML in your bundle.

### Where to put the YAML: keep the parent file clean
- You *could* paste under a `resources:` key in `databricks.yml`, but with 20 jobs and 30 pipelines that file would be a mess. The parent file should handle **targets, variables, etc.**, not every resource.
- **Better:** create `resources/jobs/demo_job.yml` and paste the job YAML there.
- The parent `databricks.yml` includes it with:
  ```yaml
  include:
    - resources/*.yml
    - resources/**/*.yml
  ```
  - `resources/*.yml` → includes any YAML in `resources`.
  - Subfolders are included too (the double-star pattern).
  - Result: the code is "hidden" but still included; same effect as pasting inline.

### Fix the notebook path: use **relative paths**

The pasted YAML has the **full absolute workspace path** (containing your email/user). That's a problem:
- The bundle will be deployed to **multiple environments**, and other workspaces **don't have your user path**.
- So use a **relative path** from the YAML file to the notebook.

**Relative path rules**
- `.` (single dot) = current folder
- `..` (double dot) = go one folder up

From `resources/jobs/demo_job.yml`, the notebook lives at `source/notebooks/notebook1`, so you go **two levels up**:
```yaml
notebook_path: ../../source/notebooks/notebook1.ipynb
```

**Common error:** *"notebook1 not found / local notebook references are expected to contain one of the following extensions"*
- Cause: without the extension, it treats `notebook1` as a **folder**.
- Fix: **include the extension**: `notebook1.ipynb`.

Redeploy:
```bash
databricks bundle deploy --target dev
```
Now the **`resources`** folder is present too (because it's no longer empty), with `jobs/demo_job.yml`.

---

## 7. Presets and the dev name prefix

After deploying, **two jobs** appear in Jobs & Pipelines:
1. The one you created manually through the UI.
2. One created by the bundle, named like **`[dev your_username] demo job`**.

### Why the prefix?
This is a **preset** applied by default in `mode: development`.
- Default `name_prefix`: `dev ${workspace.current_user.short_name}` (formula uses the **current user's short name**).
- **Why it matters:** imagine several developers deploying the same job named `demo job`. Without a prefix they would **conflict**. With the prefix every developer gets their own copy. That's the expected behavior in the **dev** environment.
- Presets are especially for dev; optional for QA/prod.

### Custom presets
You can customize in the target:
```yaml
targets:
  dev:
    mode: development
    default: true
    presets:
      name_prefix: "dev_${workspace.current_user.short_name}_"
      source_linked_deployment: false
```
(Use quotes if the value contains special characters like braces.)

- You *can* hard-code a prefix like `dev_anil`, but you **shouldn't** (that defeats the conflict-avoidance idea). Keep it **dynamic** with the variable.
- Even if you don't set it, Databricks sets it for you.

### `source_linked_deployment: false`
- By default, resources can use **notebooks linked from the source location** (the `.bundle` folder).
- If you leave it as default, a job might keep referring to a notebook at some **other path** you used originally, instead of the bundle path.
- **Set to `false`** so the resource always refers to the **deployed bundle's files** (the path you specified relatively). You're overriding the default.
- Test: delete the job and the `.bundle` folder, redeploy → everything comes back from scratch.

---

## 8. The `.databricks` folder: how bundles track changes (advanced, interview-worthy)

- `.databricks` is the **transaction log / version control system** of the bundle.
- Look at: `.databricks/bundle/<target>/sync-snapshots/` → a **JSON file** = the **snapshot of the last deployment** (file names + last modified timestamps).

### How an incremental deploy works
- Before deploying, the CLI **compares your local files to this snapshot**.
- If nothing changed, nothing is uploaded.
- Demonstration:
  1. Add `notebook2.ipynb` (`print("hello bro")`) and modify `notebook1`.
  2. Deploy → only **notebook1 (changed)** and **notebook2 (new)** are uploaded; everything else keeps its old timestamp.
  3. The snapshot JSON now shows the new timestamps for those two files.

### The gotcha: manually deleting something in the workspace
- If you **delete `notebook1` directly in the workspace**, then run deploy again, it **will not re-upload notebook1**, because locally nothing changed and the snapshot says it's already deployed. The bundle doesn't know it was deleted at the target.
- **Fix options (recommended: do a full refresh):**
  - Delete the **`.databricks` folder** (removes all history/state) and redeploy → everything is deployed fresh.
  - Or remove just the specific entry (e.g., `notebook1` from the snapshot JSON) and redeploy. You may see a note like "notebook1 is missing its last modified time". That's expected, because the history entry is gone.
- Why the full refresh is better: with thousands of lines of code, manually editing snapshot entries is risky.

> Remember: **each target (dev, prod) has its own snapshot** under `.databricks`.

> Interview tip: understanding this (state/snapshot, incremental deploy, how to recover from manual deletes) is the difference between *"I copy-pasted from docs"* and *"I understand what's happening."*

---

## 9. Deploying to Prod

Use the same workspace (the `prod` folder created earlier). In real projects, prod would be a **different workspace with a different host**, and you'd create another profile for it (you already know how).

### Prod target configuration

```yaml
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

Key points:
- **`permissions`**: when promoting to higher environments you don't want everyone to manage/modify resources. Define who can:
  - By `user_name` (a person), or
  - Preferably, in real projects, by **`group_name`** (e.g., `admins`).
  - Groups can be created in **Settings → Identity and access → Groups**.
  - Level: `CAN_MANAGE`.
- **`root_path`**: because our "prod" is a folder in the same workspace, set it to point to the `prod` folder so the bundle deploys there. (In real life, a separate workspace/host makes this less critical.)

### Do I need `--profile` when deploying?
- No. When you define a target, the CLI reads the **`host`**, looks it up in your **`.databrickscfg`** profiles, and if that host matches an authenticated profile, it **authenticates automatically**.
- You *can* pass `--profile`, but it's not required.

### Before deploying: validate and summary

Always check before deploying to critical environments.

```bash
databricks bundle summary --target prod     # what will be deployed, by whom, where
databricks bundle validate --target prod    # configuration checks
```
- **Summary** shows: host, user, deployment path, and the **list of resources** (e.g., the job).
- **Validate** shows the name, target, workspace info, and any **warnings**.

Deploy:
```bash
databricks bundle deploy --target prod
```
- You may see a **permission error/warning** in Free Edition (limited permissions), but the resources still get deployed. That's fine.

### Verify in the workspace
- The job exists and is marked as **deployed by the bundle**. In the task view, there's a note saying *"This task was deployed as part of a bundle. Avoid editing this copy; instead edit the source."*
- Under `prod/.bundle/dab_tutorial/prod/` you see `files`, `resources`, `source`, `fixtures`, and both notebooks.
- Because it's a different target, **the `.databricks` folder keeps a separate snapshot for prod**: dev and prod are tracked independently. That's the power of the transaction log.

---

## 10. Recap of Part 2

- **CI/CD** = continuous integration (dev side) + continuous deployment (ops side); **bundles live on the deployment side**.
- **Bundle = end-to-end project definition**: source, resources, tests, targets, all in one deployable unit.
- `databricks bundle init` creates the structure; open the **bundle folder itself** in VS Code.
- Key folders: `.databricks` (state), `resources` (YAML for jobs/pipelines), `source` (code), `scratch` (not deployed), `tests`, `fixtures`.
- `databricks.yml` = parent file: `bundle`, `include`, `targets`, (later also `variables`).
- **Keep the parent file clean**; put resources in `resources/` and include them.
- Create jobs in the **UI**, then **"Edit as YAML"** and copy into the bundle.
- Use **relative paths** and include the **file extension** (`.ipynb`).
- **Dev mode** auto-prefixes resource names (e.g., `[dev username]`) to avoid developer conflicts; customize with `presets.name_prefix`; set **`source_linked_deployment: false`**.
- `.databricks/.../sync-snapshots` stores last-deploy timestamps for **incremental deploys**; after manual deletes at the target, **delete `.databricks`** and redeploy.
- **Prod target:** `mode: production`, `permissions` (prefer groups), `root_path`; no `--profile` needed because the host links to the profile.
- Always run **`bundle summary`** and **`bundle validate`** before deploying to critical environments.

**➡️ Say "next" to get Part 3** (Git folders, web terminal, environment variables, DLT pipeline, overriding variables at deploy time, destroy, pushing to GitHub and PR merge).
