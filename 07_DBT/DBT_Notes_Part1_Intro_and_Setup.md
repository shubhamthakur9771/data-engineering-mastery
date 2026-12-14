# DBT Masterclass Notes: Part 1 of 5
## Introduction, Concepts and Environment Setup

> **Roadmap of all 5 parts**
> 1. Intro, what DBT is, platforms, and environment setup (this file)
> 2. Databricks source setup, `dbt init`, profiles, project structure, bronze layer, configs, custom schemas, node selection
> 3. Data tests (generic, singular, custom generic), seeds, analysis folder
> 4. Jinja and macros, silver layer (one big table)
> 5. Snapshots (SCD Type 2), `dbt build`, deployment (CD) with target variables, pushing to GitHub

---

## 1. What this course covers

By the end you will have worked with:

- DBT Core and the DBT CLI
- DBT models
- Jinja (templating)
- DBT macros
- Generic tests and singular tests
- DBT seeds
- Slowly changing dimensions built with snapshots
- Node selection
- DBT profiles
- CI/CD workflows, so you can deploy your objects

**Why learn it now:** many organizations are hiring DBT developers. Writing "DBT" on a resume is easy. The interview is where people get filtered, with questions like "What are models? What are snapshots? What are seeds?" and then deeper ones on Jinja and macros. That is why you need the ins and outs, not just a quick tutorial.

**No prior DBT knowledge is needed.** The course is hands-on: a little theory first, then straight into practical work, with more theory introduced along the way.

---

## 2. What is DBT?

**DBT = Data Build Tool.**

The name alone is vague ("data" is the domain, "build" could mean anything, "tool" is a tool), so the clearest way to understand it is through ETL and ELT.

### ETL vs ELT
- **ETL** = Extract, Transform, Load.
- With the rise of big data we mostly do **ELT**: Extract, Load, then Transform.

### Where DBT fits
**DBT is the "T": the transformation layer.**

| Step | Done by |
|---|---|
| Extract (data extraction / orchestration) | Apache Airflow, Azure Data Factory, Databricks Lakeflow Jobs, etc. |
| Load (store data in lakehouse / warehouse) | Databricks, Snowflake, Synapse, Redshift, BigQuery, Fabric, SQL pools |
| **Transform** | **DBT** |

### Common myths to clear up
People often think DBT is:
- an orchestration tool (no)
- a data warehousing tool (no)
- a general ETL tool (no, it is only the transformation part)

### DBT vs PySpark
- PySpark does far more than transform. It reads data, parses JSON, makes API calls, writes to multiple lakes, partitions and optimizes data.
- **If you use PySpark only for transformation, DBT can replace that part.** Only the transformation part.
- So you should not drop PySpark. In practice companies **integrate DBT with existing PySpark code**.

---

## 3. Why do we need DBT?

Everyone is already writing SQL, Python and PySpark, so why a new framework?

### a) Modularity and templating
Imagine you built a data warehouse with slowly changing dimensions, silver and gold layers. Then in another project or business unit you build the same thing again, and again. Without modularity you rewrite static code every time, with no plug and play.

DBT lets you define code **once** and reuse it everywhere using **Jinja templates**. You write **dynamic code instead of static code**.

(If you know Jinja already, that is a small advantage. Developers who used Flask or HTML templates know it. If not, it will be taught later.)

### b) "People already wrote dynamic code before DBT, right?"
Yes, with Python list comprehensions, classes and functions. But that was not an efficient way. DBT makes it easy.

### c) Built for data engineering
DBT is purely focused on data engineering, so it gives extra support for the things data engineers need constantly:
- Incremental data loading
- Slowly changing dimensions

(DBT can be used for other things too, but this is its focus.)

### d) Proven in organizations
Organizations that adopted DBT got good results in code management, which is why companies are actively demanding DBT developers.

---

## 4. DBT platforms: Core vs Cloud vs Canvas

This confuses many people because there are several names.

### DBT Core
- A **CLI tool**, the **open-source** backbone / core engine of DBT.
- **Free.**
- Because it is open source, **you manage it yourself**: compute and the CI/CD part.
- Comparable to Apache Spark (open source, you manage it).
- You can build almost everything related to DBT with it.

### DBT Cloud
- A **managed product built on top of DBT Core**.
- Comparable to how **Databricks** is a managed product built on top of open-source Spark.
- Managed by DBT, with all Core capabilities plus extras:
  - Managed Git repos
  - A UI (Core is CLI only)
  - Many other enhancements
- Not entirely free: there is a free trial period, then you pay.

### DBT Canvas
- A **feature inside DBT Cloud** (not a separate environment).
- It has a dedicated tab.
- It is a **drag-and-drop** way to build the same transformations without writing code.
- Coders will generally use normal coding in Cloud/Core. Non-coders can use Canvas. Organizations have a mix of both types of people, so DBT serves both.

### What this course uses
**DBT Core** (free, CLI). Being comfortable with Core makes everything else easy.

---

## 5. The backbone of DBT: Models

- **DBT models are the code of DBT.** A model holds your transformation logic.
- It is **not** a machine learning model.
- Models populate data into your platform (Databricks, Snowflake, Synapse, Redshift, BigQuery, Fabric, etc.).
- Canvas lets you build models by drag and drop, but you should learn the coding way first.

### Example flow
A data engineer works in an organization using, say, Databricks or Snowflake and wants to build **bronze, silver and gold** layers using DBT.

1. There is a **source** (an API, a SQL database, anything).
2. The engineer uses the source in DBT.
3. DBT **builds models**, and those models **populate data back** into the platform.

### Important: DBT has no compute of its own
- DBT is only a transformation/templating layer. It has no cluster and no warehouse.
- It **uses your platform's compute**: Databricks clusters or SQL warehouses, Snowflake compute, Fabric compute, BigQuery, Redshift, and so on.
- In short, DBT says: "I'll transform your data, make your code modular and give you templates, but I'll use your resources to do it."

---

## 6. Platform and tools used in this course

### Platform: Databricks (free edition)
Chosen because:
- Completely free: no cluster cost, no warehouse cost, no storage cost
- No credit or debit card
- No business email needed
- Easy to set up

**It doesn't really matter which platform you use** (Databricks, Snowflake, Fabric, Redshift, BigQuery). About 99% of the course is pure DBT. The platform is only needed in the final ~1% to check that tables and layers exist.

### Things to install
1. **Python** (DBT uses a Python interpreter)
2. **Git** (needed for the CI/CD part; no Git knowledge required, it will be explained)
3. **UV** (a modern Python package manager that replaces `pip` in day-to-day use)
4. **VS Code** (code editor)

Installing them is a pain, but worth it. Installation is the foundation for everything else.

---

## 7. Step-by-step environment setup

### 7.1 Create the Databricks account
1. Search **"Databricks free edition"**.
2. Open the first link. If it lands on a different page, click "Try ...".
3. **Do not choose "Express setup"**, because that is free only for a limited time. Choose the **free edition** option ("looking for Databricks Free Edition").
4. Sign up with a regular Gmail/Microsoft account (no business or student email needed).
5. Back on the same page, scroll down, click **"Already have an account" and then log in**, then continue with Google (or your account type).
6. You land on the Databricks workspace homepage. Done.

(The source data and catalogs are created later. This step is just the account.)

### 7.2 Install VS Code
- Search "VS Code", download it from the official site for your OS, and install.
- The video treats basic installs like VS Code, Git and Python as homework you should be able to troubleshoot yourself. As a data engineer, you should be able to fix basic install issues via a Google search.

### 7.3 Install Git
- Search "git download", pick your OS (e.g. Windows 64-bit setup), and click next, next, next.
- **Verify** in Command Prompt:
  ```
  git --version
  ```
  It should print a version (e.g. `2.50.1.windows.1`).

### 7.4 Install Python (3.12, not 3.13)
**Why not just use what you have?** DBT's latest version is **not compatible with every Python version**. In the DBT compatibility table, **Python 3.13 is flagged (danger mark)**, so use **3.12**.

Steps:
1. Check your version with `python` in cmd.
2. Go to the Python downloads page. **Don't click the big default download button** (it gives 3.13).
3. Scroll to "Looking for a specific release?" and find a **3.12.x** version (e.g. 3.12.9 or 3.12.10, anything starting with 3.12).
4. Download the **Windows installer (64-bit)**.
5. **Very important:** in the installer, tick **"Add python.exe to PATH"**. Otherwise VS Code won't find Python and you'll get errors.
6. Click **Install now**.
7. Open a **new** cmd/PowerShell window (the old one won't see the change) and run `python`. It should now show 3.12.

**"What happens to my 3.13?"** Both versions stay on your machine. The newer install just changes which one the PATH picks by default. Your other projects are fine, because each project uses a **virtual environment** where you choose the Python version. You just need the versions installed on the machine.

### 7.5 Install UV
- **What is UV?** A new package manager in the Python world. Instead of using `pip` and manually creating virtual environments, everyone is moving to UV.
- Install it using pip (which comes with Python):
  ```
  pip install uv
  ```
- You can also see the official docs (by Astral) for other installation methods. UV can even run `pip` commands with a `uv` prefix, so you lose nothing.

### 7.6 Create the project folder and open it in VS Code
1. Create an **empty folder** anywhere (e.g. `dbt-tutorial`).
2. In VS Code: **File → Open Folder** and pick that folder.

### 7.7 Install the Python extension in VS Code
- Open Extensions, search **Python**, and install the one **by Microsoft**.
- It is not an interpreter. It provides IntelliSense/Pylance (code completion, hints), debugging, formatting, linting, code navigation, refactoring, variable explorer and test explorer.
- This is one of the main reasons developers prefer coding locally. You get support that hosted platforms don't fully match.

### 7.8 Using the terminal in VS Code
- Open from the three dots → Terminal → New Terminal, or use the shortcut **Ctrl + `** (the backtick key, above Tab).
- You can run `python`, `git --version`, etc. here, and open multiple terminals side by side with your code.
- Since DBT Core is all CLI, **you will be using this terminal constantly**.

---

## 8. Creating the virtual environment and installing DBT (with UV)

### The old way (for comparison)
```
python -m venv venv
```
UV makes this unnecessary.

### The UV way

**Step 1: initialize the project**
```
uv init
```
This one command creates several files for you. It also creates a `.git` folder (UV init embeds `git init`, so you don't need to run `git init` yourself).

- `.git` is hidden by default. That is intentional, because touching it can mess up your codebase. You can show or hide it via VS Code settings (search "exclude" in settings and remove `.git` from the exclusion list), but you don't need to.

**Step 2: the `.python-version` file**
- This file defines which Python version the project uses. Set it to **3.12** and save.
- To use 3.13 instead, just change it here.
- With UV you don't have to create an environment "based on a specific Python version" manually. You just declare it in this file.

**Step 3: create the virtual environment**
```
uv sync
```
This creates the `.venv` folder (the virtual environment) based on your project properties.

**Step 4: install DBT Core and the adapter**
```
uv add dbt-core
uv add dbt-databricks
```

> **What is an adapter?** (a likely interview question)
> DBT has no compute of its own, so it needs a platform to run on. The platform connector is called an **adapter**. There are adapters for Databricks, Snowflake, Fabric, Synapse, and so on. Because we use Databricks, we install **`dbt-databricks`**.
>
> *You can't install only dbt-core. You always need an adapter alongside it.*

(The DBT docs describe `pip install` plus manual venv creation. That is the older way, and UV replaces it.)

### What `uv add` does: `pyproject.toml`
- `pyproject.toml` replaces the old `requirements.txt`. It lists your packages under a `dependencies` list.
- It stores only the **parent packages** you added, not every sub-dependency.

### If you still want a `requirements.txt`
UV runs normal pip commands if you prefix them with `uv`:
```
uv pip freeze > requirements.txt
```
(That one lists **all** dependencies, including sub-dependencies, so it's longer.)

To install from a requirements file:
```
uv add -r requirements.txt
```
(This replaces `pip install -r requirements.txt`.)

### Is the virtual environment active?
- Ideally you activate it **before** installing packages, so they don't go to your global Python. Usually UV does it for you, though.
- How to tell it's active: the terminal prompt shows the folder name (e.g. `dbt-tutorial`), or the VS Code status bar shows the project name with `3.12.x`. If it only says "Python 3.x" with no project name, you're on the global environment.
- Manual activation (Windows):
  ```
  .venv\Scripts\activate
  ```
- To remove packages (e.g. if they went to the wrong place):
  ```
  uv remove dbt-core
  uv remove dbt-databricks
  ```
  Then re-add them:
  ```
  uv add dbt-core dbt-databricks
  ```
  and refresh `requirements.txt` again with `uv pip freeze > requirements.txt`.

### Verify DBT is installed
Just type:
```
dbt
```
If it prints the manual/help text (build, clean, run, and so on), the installation is good. You may see some warnings or errors. Those are okay as long as the help text appears.

---

## 9. First Git commit (local)

You only need two Git commands to start. Git isn't the main subject here.

```
git branch -M main
git add .
git commit -m "initial commit"
```

What each does:
- `git branch -M main`: renames the default `master` branch to `main` (the newer standard).
- `git add .`: selects **all** files for the next commit (staging them for the "continuous integration" part).
- `git commit -m "message"`: saves a commit on the current branch with your message.

You are now on the `main` branch with an initial commit. Git will be learned gradually as you work (feature branches, merges, and so on come later). Working with DBT teaches you Python setup, Git basics and code organization all at once.

---

## Part 1 Recap

- DBT = Data Build Tool, the **T in ELT** (transformation only). It is not an orchestrator or warehouse.
- Use it for **modular, template-driven, reusable** SQL via **Jinja**, with built-in support for incremental loads and SCDs.
- **DBT Core** (free, CLI, self-managed) vs **DBT Cloud** (managed, UI, paid) vs **Canvas** (drag-and-drop inside Cloud).
- **Models** are the code. DBT has **no compute**, so it uses your platform's (via an **adapter**).
- Tools used: **Databricks Free Edition, VS Code, Git, Python 3.12 (not 3.13), UV**.
- Setup flow: `uv init` → set `.python-version` to 3.12 → `uv sync` → `uv add dbt-core dbt-databricks` → verify with `dbt` → initial Git commit.

**Next (Part 2):** setting up Databricks catalogs, schemas and source tables, running `dbt init`, connecting with a token, `profiles.yml`, project folder structure, `dbt_project.yml`, the Power User extension, building the bronze layer with sources, materializations, the three configuration levels, custom schema names and node selection.

Tell me when you're ready for Part 2.
