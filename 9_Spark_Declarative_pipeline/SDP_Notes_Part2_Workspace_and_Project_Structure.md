# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 2 of 6: Workspace, Settings, the Pipeline Editor and Project Structure

> **Where we are:** Part 1 gave you the concepts. Now we get hands-on: create the free workspace, switch on the right settings, set up source data, create your first pipeline and understand every folder in it. Do read the structure section carefully; it looks like "just folders" but it is the most common source of confusion and a favourite interview topic.

---

## 1. Getting a workspace: Databricks Free Edition

- Search for **"Databricks Free Edition"** in any browser.
- Be careful which link you click. Several results lead to the **14-day free trial**, which is *not* free after 14 days. You want the page that says something like *"Get the core features free forever with Free Edition"* (personal use).
- Sign up with a normal **Gmail/Google** account (or Microsoft, or a new email). No credit card, no cloud subscription, no work email.
- Later, to log back in, use the **"Already have an account? Log in"** option and pick the same account.
- The Free Edition was announced only recently (mid-2025). Compared with the old Community Edition you get far more of the platform: **almost everything** you can use in a paid workspace. A few things are restricted, for example you can *view* but not *change* some metastore settings. That doesn't matter for SDP.

> **Compare:** If you've used Community Edition, you'll see many more menu items here. Think of Free Edition as "paid Databricks with limits on compute and admin".

---

## 2. Quick tour of the workspace UI

Don't memorize the UI, just know where things live. (If a menu entry is missing, click **New → More** to see all options; small screens hide entries.)

| Sidebar item | What it is |
|---|---|
| **Home / Workspace** | The location where you create and store folders, notebooks, files, queries |
| **Recents** | Things you opened recently |
| **Catalog** | Everything data-related: catalogs, schemas, tables, views, volumes |
| **Jobs & Pipelines** | The heart of this course. Pipelines (SDP) live here. Jobs are a separate big topic (Lakeflow Jobs) |
| **Compute** | Compute resources (see next section) |
| **Marketplace** | Third-party tools and data (similar in spirit to a cloud marketplace; tools like dbt and Fivetran appear here) |
| **SQL** | SQL editor, queries, dashboards, Genie, alerts, query history, **SQL warehouses**: the area for SQL workloads |
| **Data Engineering** | **Job runs** (a monitoring tab for your jobs and logs) and **Data ingestion** |
| **AI / ML** | The AI and ML side. Data engineers increasingly touch it, but it's not needed here |

The focus of this course is SDP only. Databricks is just the environment to run it.

---

## 3. Compute in Free Edition (and the errors you will see)

- **SQL warehouse:** the compute used for SQL workloads. By default you'll see one **2X-Small** warehouse. In Free Edition you **cannot create a new one**, you just use this. It starts automatically when needed (or you can start it beforehand from the Compute page). **Turn it off when you are not using it**, otherwise you burn resources.
- **Serverless compute:** used for PySpark/Python (notebooks and pipelines). You **don't create a cluster at all**. When you click *Connect* in a notebook you simply pick **Serverless**. There's no node size, VM size or core count to decide; it autoscales and handles everything behind the scenes. The very first cell takes longer (the machine warms up); later cells are quick.
- **"Resources are exhausted" error:** if you work aggressively (long sessions, many notebooks), the free resources can run out, for SQL warehouse or serverless. **Don't panic.** Wait about **30 minutes to 1 hour**, refresh the workspace, and the resources come back.
- **"Maximum number of retries exceeded" / intermittent failures:** happens when the same compute is attached to too many things (for example a notebook attached while a pipeline runs). Simply rerun, or wait 15 to 30 minutes. **Avoid opening many tabs/files/notebooks at once** on Free Edition. Detach notebooks you don't need.
- **One pipeline at a time (practical tip):** don't keep more than one pipeline around; if you want a new one, delete the old one. Free resources run out quickly otherwise.

---

## 4. Settings you must switch on first

This step is important. Without it you'll see an older/different pipeline UI and the rest of the notes won't match your screen.

1. Click your **profile icon** (top right). If you see **Previews**, open it and enable the previews (it's optional, and sometimes it isn't shown).
2. Go to **Settings → Developer**.
3. Scroll down and make sure everything related to **declarative pipelines / Lakeflow** is on. The one you definitely want is **Lakeflow pipeline editor**.
   - It is described as a *purpose-built IDE for declarative data pipelines*: **code-first authoring, folder-based organization, everything you need in one place**.
   - It gives a VS-Code-like experience: files in a folder tree, multiple tabs, and a live DAG next to your code.
4. Also enable the **multi-tab / multi-file notebook editing** option (listed among the experimental features, "not generally available yet"). Without it every notebook opens in a separate browser instance; with it you get **tabs, one per file/notebook**.
5. Optional: **Dark mode** (under Developer). It looks especially nice in the pipeline editor because the DAG gets glowing edges.
6. Optional: **Editor theme**. Several popular themes are offered (Atom One Dark, Tomorrow, Dracula, "Winter is Coming", the Databricks default, and so on). You only see the change once you're in a code editor. Pick whatever helps you enjoy working.
7. Optional: the **AI code assistant** (shown as Databricks advisor/assistant) autocompletes code and is very helpful while learning. If you want to write everything yourself, you can turn it off from **View → Developer settings**. *(A heads-up from practice: its suggestions can introduce small mistakes, for example a wrong table name, so always check what it fills in.)*

> Menu locations keep moving between releases (Previews, Settings, Developer). If you can't find an option, scroll the Settings pages and explore a bit.

---

## 5. Set up the catalog, schemas and a folder for your work

SDP needs data to read, so the first job is a **source**.

### 5.1 Catalog
Catalog → **+** → **Create a catalog**. Pick any name (if it's rejected, choose another). The example here uses **`sdp_catalog`**. Use default storage, then *Configure catalog* → next → save. (If prompted for access, "all workspaces have access" and granting privileges to all account users is fine for learning.)

A **catalog** is, in layman's terms, similar to a database. Inside it you get two schemas automatically: `default` and `information_schema`.

### 5.2 Schemas
Create a schema called **`source`** to hold source tables. Leave the storage location empty.

You also need a **separate schema for the pipeline's output**. All objects created by SDP will land there, and it should not be the same as `source`. The pipeline setup page lets you create it on the fly (the example calls it **`target`**).

### 5.3 A workspace folder
Workspace/Home → **Create → Folder**. Give it a name for this learning project. Everything (queries, notebooks, pipeline) will go here.

> **Rule:** save things inside your project folder from the start. New queries and notebooks land in the root of your account by default; use the three-dot menu → **Move** to relocate them.

---

## 6. Create the source tables

You can use either the **SQL editor** or a **notebook**.

### 6.1 SQL editor features worth knowing (new editor)
- It supports **multiple statements in one file** (you couldn't run several commands per query before) with multiple results.
- You can **select a statement and run only that selection**.
- Select the **catalog and schema** from the dropdown at the top. Then you can write `orders` instead of `catalog.schema.orders`. (If a new schema doesn't appear in the dropdown, **refresh** to sync.)
- You can save your work either as a **SQL query** or as a **SQL file**. Both work; they have different advantages.
- To run, attach to the SQL warehouse (it will prompt you to start it if it is off).

### 6.2 A tiny source for the first experiments

First example (orders):

```sql
CREATE TABLE orders (
  order_id INT,
  order_date DATE,
  customer_id INT,
  order_status STRING
);

INSERT INTO orders VALUES
  (1, '...', 101, '...'),   -- five rows initially
  ...;
```

Later in the course two more rows are added to show incremental processing (order IDs 6 and 7).

### 6.3 The notebook used for the sales examples (`source_prep`)

In a notebook, attach **Serverless** and run SQL cells (shift+Enter). The table is fully qualified, because the notebook has no default schema:

```sql
-- Create the sales source (schema: order_id, product_id, revenue, date, store_id)
CREATE TABLE sdp_catalog.source.sales (
  order_id   INT,
  product_id INT,
  revenue    FLOAT,
  date       DATE,
  store_id   INT
);

INSERT INTO sdp_catalog.source.sales VALUES
  (1, 1001, 100.00, '2022-01-01', 1),
  (2, 1002, 200.00, '2022-01-02', 2),
  (3, 1003, 300.00, '2022-01-03', 3),
  (4, 1004, 400.00, '2022-01-04', 4);

SELECT * FROM sdp_catalog.source.sales;
```

This is the four-row first load. Notice the pattern used throughout the course: **comment out the statements you've already run** and only run the cell you need. In the repo version of this notebook, rows are added in waves to demonstrate incremental behaviour, for example later runs insert:

```sql
INSERT INTO sdp_catalog.source.sales VALUES
  (5, ...), (6, ...);      -- first top-up (two new sales)

INSERT INTO sdp_catalog.source.sales VALUES
  (7, 1001, 100.00, '2022-01-01', 1),   -- same days as earlier rows,
  (8, 1002, 200.00, '2022-01-02', 2);   -- used to prove aggregation behaviour (Part 3)
```

The same notebook also holds all the other source setup used later. Here is the complete picture so you know what each cell is for:

| Cell in `source_prep` | Purpose | Used in |
|---|---|---|
| `sales` insert + `SELECT` | Source for first DAGs | Part 3 |
| `SELECT * FROM sdp_catalog.target.cur_sales_stream` | Check the result of the streaming aggregation experiment | Part 3 |
| `sales_north` and `sales_south` (same schema; north has orders 1 to 4, south has 5 to 8) | Two regional sources for the **append flow** | Part 4 |
| `SELECT * FROM sdp_catalog.target.total_sales` | Check the append flow target | Part 4 |
| Markdown cell "**SLOWLY CHANGING DIMS**" + `products` table (`product_id INT, product_name STRING, category STRING, subcategory STRING, updated_at TIMESTAMP`) with inserts using `current_timestamp()` | Source for **Auto CDC** (SCD1/SCD2) | Part 4 |
| `SELECT * FROM sdp_catalog.target.products_scd1` | Check the SCD1 result | Part 4 |

The two regional tables:

```sql
CREATE TABLE sdp_catalog.source.sales_north (
  order_id INT, product_id INT, revenue FLOAT, date DATE, store_id INT
);
INSERT INTO sdp_catalog.source.sales_north VALUES
  (1, 1001, 100.00, '2022-01-01', 1),
  (2, 1002, 200.00, '2022-01-02', 2),
  (3, 1003, 300.00, '2022-01-03', 3),
  (4, 1004, 400.00, '2022-01-04', 4);

CREATE TABLE sdp_catalog.source.sales_south (
  order_id INT, product_id INT, revenue FLOAT, date DATE, store_id INT
);
INSERT INTO sdp_catalog.source.sales_south VALUES
  (5, 1001, 100.00, '2022-01-01', 1),
  (6, 1002, 200.00, '2022-01-02', 2),
  (7, 1003, 300.00, '2022-01-03', 3),
  (8, 1004, 400.00, '2022-01-04', 4);
```

And the products dimension source (four products first; later "changes" are simply **new rows** with a newer `updated_at`, which is how a transactional source would behave):

```sql
CREATE TABLE sdp_catalog.source.products (
  product_id INT, product_name STRING, category STRING,
  subcategory STRING, updated_at TIMESTAMP
);
INSERT INTO sdp_catalog.source.products VALUES
  (1001, 'Product1', 'Category1', 'Subcategory1', current_timestamp()),
  (1002, 'Product2', 'Category2', 'Subcategory2', current_timestamp()),
  (1003, 'Product3', 'Category3', 'Subcategory3', current_timestamp()),
  (1004, 'Product4', 'Category4', 'Subcategory4', current_timestamp());
```

(The exact product names/categories above are illustrative; what matters is four products with a timestamp column. One row with a **NULL** `product_id` is inserted later on purpose to trigger the expectation demo in Part 4. The orders example in 6.2 is likewise only a shape: any five rows with those four columns work.)

---

## 7. Creating your first pipeline

1. Go to **Jobs & Pipelines**.
2. Click **Create → ETL pipeline**.
   - **"ETL pipeline" means a Spark / Lakeflow declarative pipeline.** (The other choice, "Job", is for orchestration, see Part 6.)
   - You only get this new configuration UI if you enabled the Lakeflow pipeline editor in settings.
3. On the configuration page:
   - **Name** your pipeline.
   - Pick the **catalog**.
   - Pick the **schema** where output objects will be written. This should *not* be your `source` schema; create a new one (for example `target`) right there if needed.
   - Choose how to start:
     - **Start with sample code in Python**
     - **Start with sample code in SQL**
     - **Advanced: start with an empty file** or **add existing assets** (use "add existing assets" only when you've *already written* declarative pipeline source code and want to attach it).
4. **Python or SQL?**
   - Python is recommended if you're a PySpark person: it feels exactly like writing PySpark.
   - SQL is natural if you come from a SQL/warehouse background.
   - They're ~99% the same in concept; the course uses Python and shows a little SQL.
5. Keep **Lakeflow pipelines editor ON** (turn it off and you lose the structured new UI).

> **For open-source Spark users:** the same configuration is expressed in a **pipeline project YAML file** that you must create yourself. Databricks fills this in for you through the UI, but under the hood it's the same idea. YAML is becoming popular everywhere (CI/CD, many modern frameworks), so be comfortable reading it. It takes about 10 to 15 minutes to learn the basics (key/value pairs, and lists with a hyphen prefix).

---

## 8. The pipeline editor: what you're looking at

When the pipeline opens you'll see a canvas with arrows explaining each area:

1. **Pipeline assets browser (left):** the folder tree: your pipeline's root folder, source code, explorations, utilities.
2. **Code editor (centre):** where you write Python or SQL **files**. (You *can* use notebooks, but **files are recommended over notebooks** for declarative pipelines in the new editor.)
3. **Pipeline graph (right/bottom tab):** the **DAG / lineage**. You see each dataset and how they depend on each other. You can maximize it and flip the layout between **horizontal and vertical**.
4. **Results / errors panel:** details of each dataset (data, columns, metrics, performance) and, importantly, **error messages** when a run fails.
5. **Settings (gear):** root folder, source code paths, catalog, schema, configuration (parameters), and views of the config as **UI, JSON and YAML**.

### Run options
- **Run pipeline:** runs *everything* in the pipeline's source code and creates/updates real tables.
- **Run file:** runs a single transformation file.
- **Dry run:** **always the first thing to do when testing.** It **does not process data or create tables**. It validates syntax and logic and **builds the DAG**, so you see "this is what you can expect if you run it". If something's wrong the error appears in the panel. Only the *first* initialization takes a bit longer.
- **Diagnose error:** a button next to errors that asks the assistant to help find the bug.

A typical beginner error: a typo in a table name, like referencing `...source_sales` instead of the actual table name. The panel says the table or view can't be found; fix the name, dry run again. Typos in column names, missing imports (forgetting to import `sum`, for example) and misspelled dataset names are the common ones.

---

## 9. Project structure: the most important section of this part

Creating a pipeline creates a **folder/package** with this layout (names are the defaults, not requirements):

```
<root folder>
├── README.md
├── explorations/
│   └── sample_exploration.py       (non-source: rough work)
├── transformations/                (SOURCE CODE: the pipeline)
│   ├── sample_users_<pipeline>.py
│   └── sample_aggregation_<pipeline>.py
└── utilities/
    └── utils.py                    (non-source: helper modules)
```

### 9.1 Two kinds of content

| | **Source code** | **Non-source code** |
|---|---|---|
| Folder (default) | `transformations` | `explorations`, `utilities` |
| Executed when the pipeline runs? | **Yes: everything inside, all subfolders, all files** | **No** |
| Purpose | Defines the datasets and flows, i.e. builds the pipeline | Rough work and helper code |

**Root folder:** the top folder of the pipeline. It holds the source code folder and the non-source folders.

**Source code folder (`transformations`):**
- Whatever you put here is **evaluated to build the pipeline**. If you have 20 files, all 20 run when you run the pipeline.
- You can create **subfolders to any depth** (for example `bronze`, `silver`, `gold`); the scope is the whole folder tree.
- **Dependencies, DAG and lineage across files are taken care of automatically.** A dataset in one file that reads a dataset defined in another file is linked in the DAG even though they're different files.
- **You can rename the folder** (the course renames it, for example "transformations" to another name), but you must keep it registered as the source code location. Doing the rename **from the assets browser** keeps that in sync automatically.
- **Identification:** a folder/file that is part of the source code shows a small **pipeline icon**. That icon is how you know what's source code (a classic interview-style question).
- **Narrowing the scope:** by default the whole folder is source code. You can narrow it: **Settings → Configure path →** pick a specific subfolder → Select → Save. Then only that subfolder keeps the pipeline icon and everything else is no longer source code. (Example: with `demo` and `demo2` folders, you can make only `demo` count.) Best practice is usually to keep the entire folder as source code, so set it back afterwards.

**`explorations`:**
- Not source code. It has **zero role** in building the pipeline.
- Use it for ad-hoc analysis: notebooks where you peek at data, check column names, test a transformation with `display(df)`.
- It **does not run** during dry run or pipeline run, so it won't waste resources.
- **Don't** put an exploration notebook inside the source code folder: then it *would* run.

**`utilities`:**
- Not source code. For helper modules (functions, classes, UDFs).
- Databricks **adds this path to the Python system path automatically**, so you can simply import from it in your transformation files:
  `from utilities import utils`
  If you ever structure imports yourself, remember you must go one level above the transformation file to reach `utilities`.
- You can create your own modules in here too. (Wheel files or extra libraries weren't used in the course.)

### 9.2 The golden rule: change structure only from the assets browser

> **Rename, move, create, delete folders and files from the pipeline assets browser, never by copying/pasting or moving them in the workspace file view.**

Why: the pipeline's configuration (root folder path, source code path) is kept in sync **only** when you change things through the editor UI. If you change them outside, the sync breaks and your pipeline breaks. The official guidance says the same.

**Moving the root folder:** by default a new pipeline's root folder is created in your own user area (visible in settings, something like `/Workspace/Users/<your email>/<folder>`). To relocate it, use the three-dot menu on the root folder → **Move root folder**, then choose the destination (for example inside your project folder). After that, check **Settings** and you'll see the new path. Renaming the root folder (three dots → rename) works the same way and stays in sync.

### 9.3 The default sample files (what the repo contains)

The pipeline is created with sample code. The files are in the repo with their datasets commented out so they don't run:

**`transformations/sample_users_first_sdp_pipeline.py`**: reads sample data and creates a table:
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.table
def sample_users_first_sdp_pipeline():
    return (
        spark.read.table("samples.wanderbricks.users")
        .select("user_id", "email", "name", "user_type")
    )
```
`@dp.table` with a **batch** read here (the sample code); note the function name becomes the table name since no `name=` is given.

**`transformations/sample_aggregation_first_sdp_pipeline.py`**: reads the previous dataset, adds a column using a UDF from `utilities`, aggregates:
```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, count_if
from utilities import utils

@dp.table
def sample_aggregation_first_sdp_pipeline():
    return (
        spark.read.table("sample_users_first_sdp_pipeline")
        .withColumn("valid_email", utils.is_valid_email(col("email")))
        .groupBy(col("user_type"))
        .agg(
            count("user_id").alias("total_count"),
            count_if("valid_email").alias("count_valid_emails")
        )
    )
```
Notice: it reads `sample_users_first_sdp_pipeline` just by **name** (no catalog.schema, no `live.`). That single read is what creates the dependency in the DAG.

**`utilities/utils.py`**: the helper (a UDF):
```python
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType
import re

@udf(returnType=BooleanType())
def is_valid_email(email):
    """Checks whether the email has a valid format using regex."""
    pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    if email is None:
        return False
    return re.match(pattern, email) is not None
```
This shows how **helper logic lives in `utilities`** and gets imported with `from utilities import utils`.

**`explorations/sample_exploration.py`** (a notebook; not part of the run):
```python
# Databricks notebook source
# MAGIC %md
# MAGIC ### Example Exploratory Notebook
# MAGIC Use this notebook to explore the data generated by the pipeline ...
# MAGIC **Note**: This notebook is not executed as part of the pipeline.

# COMMAND ----------
import sys
sys.path.append("/Workspace/Users/<your-user>/first_sdp_pipeline")

# COMMAND ----------
# Before analysing, run the pipeline so the sample tables exist.
display(spark.sql("SELECT * FROM sdp_catalog.target.sample_aggregation_first_sdp_pipeline"))
```
Two takeaways: (1) in explorations you use a normal notebook to *look at* pipeline output; (2) it can read the tables the pipeline produced, but it must be run on its own and **only after the pipeline has materialized the tables**.

**`README.md`**: the generated guide, in short:
- `explorations`: ad-hoc notebooks to explore data.
- `transformations`: **all dataset definitions and transformations**.
- `utilities`: helper functions and Python modules.
- **By convention, every dataset under `transformations` is in a separate file.**
- **Run file** runs and previews a single transformation; **Run pipeline** runs all transformations; **+ Add** creates a new dataset definition; **Schedule** runs the pipeline on a schedule.

In practice, you often **delete the generated samples** (move them to trash from the assets browser) and create your own structure, because you'll organize files your way, for example one folder per medallion layer.

> **Organizing tip:** one dataset (or one source) per file, grouped in folders. Earlier, all pipeline code lived in one giant notebook; now you can open exactly the file that owns "sales ingestion" or "silver customers". This is one of the best practical upgrades of the new editor.

---

## 10. Things that surprise beginners (behaviour of runs)

- **Everything in the source folder runs, whichever file is open.** If you press Dry run / Run while looking at file B, the graph still includes datasets from file A, because A also lives in the source code folder. That's expected.
- **To focus on one file while learning**, comment out the other files' code (select all, `Ctrl + /`). With everything commented out, an empty file contributes nothing, so the graph shows just what you want. Un-comment later in one go with the same shortcut.
- **A pipeline with no datasets errors out**: it expects at least one table/view to be defined.
- **Independent datasets appear side by side in the graph.** No dependency, no line between them. They can run independently. Several flows, dependent or not, can live in one pipeline.
- **Names of other datasets in your pipeline:** just use the name. Behind the scenes it is expanded using the pipeline's **default catalog and schema** from the settings. (Part 3 explains this in detail.)
- **Don't use a notebook inside the source folder unless you want it executed.** Files work better than notebooks in the new editor.
- **Exploration notebooks are your friend:** you can't "see" data from a transformation file, so use the explorations notebook for `df.display()`, a quick count, a look at the schema. (If compute is busy, you can also check sample data from the **Catalog** page.)

---

## 11. Part 2 revision checklist

1. Which sign-up path gives *free forever* access, and what's the trap?
2. Which compute do SQL and PySpark use in Free Edition? Can you create a cluster or a new SQL warehouse?
3. What do you do on a "resources exhausted" error?
4. Which settings must be on to see the new pipeline editor?
5. What does **ETL pipeline** mean in the Create menu?
6. Name the default folders in a pipeline and say which are **source code** and which aren't.
7. How do you recognise source code in the assets browser? How can you narrow the source code scope?
8. Why must you rename and move things only from the assets browser?
9. What does **dry run** do, and why is it the default way to test?
10. What happens when you press Run while a different file is open?
11. How do `utilities` imports work without touching `sys.path`?

**Next up: Part 3** builds the core datasets hands-on: streaming tables, materialized views and views, the decorators, how datasets reference each other, and the experiments that show exactly how each one processes new data.
