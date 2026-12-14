# DBT Masterclass Notes: Part 2 of 5
## Source Setup, Connecting DBT to Databricks, Project Structure, Bronze Layer, Configs, Custom Schemas, Node Selection

> **Roadmap**
> 1. Intro and environment setup (done)
> 2. **Source setup, `dbt init`, profiles, project structure, bronze layer, configs, custom schemas, node selection (this file)**
> 3. Data tests, seeds, analysis folder
> 4. Jinja and macros, silver layer
> 5. Snapshots, `dbt build`, deployment, GitHub

---

## 1. Preparing the source data in Databricks

DBT is installed, but we need data to transform. Here we set up the source in Databricks.

### 1.1 Create a catalog
- Go to **Catalog** in Databricks and click the **+** button to create a new catalog.
- Name it **`dbt_tutorial_dev`** (it's the dev catalog).
- Click Create, then Configure catalog, scroll down, Next, then Save.
- **A catalog is the equivalent of a database.** Inside it we have schemas.

### 1.2 Create a schema called `source`
- Inside the catalog, create a new schema named **`source`**. This will hold our raw source tables.

### 1.3 Create the tables from CSV files
- The data is a set of CSV files in a GitHub repo (the DBT masterclass folder). **Download all the CSVs.**
- In the `source` schema: **Create → Table → browse and upload the CSV**.
- Databricks converts the CSV into **Delta format** and creates a **managed table** for you.
- Tables to create (one per CSV):
  - `fact_sales`
  - `fact_returns`
  - `dim_customer`
  - `dim_product`
  - `dim_store`
  - `dim_date` (added later because some advanced scenarios need a date dimension)

**Common mistake:** while uploading, make sure the **catalog and schema selected are the right ones** (`dbt_tutorial_dev` and `source`). If your table doesn't show up under `source`, you picked the wrong schema, so create it again with the right selection.

You now have the source ready in Databricks. From here on, all transformation happens with DBT, not Databricks (Databricks only provides compute and storage).

---

## 2. Initializing the DBT project and connection

### 2.1 Project vs connection
- A **project** is what you build in (models, tests, and so on).
- A **connection** is how DBT talks to your platform.
- They are **independent**. You can use one connection with multiple projects, or many connections inside one project. (There used to be a hierarchy, but not anymore.)

### 2.2 Run `dbt init`
Open a fresh terminal in your parent folder and run:
```
dbt init
```
It's interactive. In **DBT Cloud** all of this would be a nice UI form. In **DBT Core** it's prompts in the terminal. Be patient, since it can take a few seconds between prompts and you don't need to press any key.

Prompts and what to answer:

| Prompt | What to enter |
|---|---|
| Project name | e.g. `dbt_youtube` (your choice) |
| Which database/adapter | Choose **Databricks** (`1`). Only Databricks and Spark are listed because you only installed the `dbt-databricks` adapter |
| Host | Databricks → **Compute → SQL Warehouses** → your warehouse → **Connection details** → copy the **Server hostname** |
| HTTP path | Same connection details page → copy **HTTP path** |
| Auth method | Choose **token** (`1`) |
| Token | See below |
| Use Unity Catalog? | **Yes (`1`)**. "You can't say no to Unity Catalog" nowadays |
| Catalog name | `dbt_tutorial_dev` |
| Schema | `default` (we'll change schemas later) |
| Threads | `1` |

**Key concept:** DBT uses **your SQL Warehouse** as its compute. The free edition includes one.

**Creating the token:** in Databricks go to **Settings → Developer → Access tokens → Manage → Generate new token**. Name it, create it, and copy it right away. When you paste it in the terminal **you won't see any characters** (a security feature), but it is pasted. Just hit Enter.

After finishing, the output says your connection is established and suggests testing it with `dbt debug`.

### 2.3 Test the connection: `dbt debug`
- If you run `dbt debug` from the **parent folder**, it fails with an error (it can't find `dbt_project.yml`). **DBT commands must be run from inside the project folder.**
- So first change directory into the project:
  ```
  cd dbt_youtube
  dbt debug
  ```
- You should now see **"All checks passed"**.

> **Remember: every time you run DBT commands, make sure you `cd` into the project folder first.** Otherwise you get a "no dbt_project.yml found" error. Forgetting is a very common mistake.

---

## 3. `profiles.yml`: the most important file for DBT Core

- `dbt debug` shows the profile location, by default something like:
  `C:\Users\<your-user>\.dbt\profiles.yml`
- This file stores **all connection details**: host, HTTP path, token, catalog, schema, threads, type.
- Without it, DBT Core can't connect to anything.
- It's in your user home folder (a hidden `.dbt` folder, so enable "show hidden files" to see it).

### Where DBT looks for it
DBT first searches **the current project folder**. If it doesn't find it there, it falls back to the default location.

**Good practice:** copy `profiles.yml` into your **project root, next to `dbt_project.yml`**. (Copy, don't move.)

### Notes
- In the video a second copy named `profiles_ps.yml` ("ps" = pseudo) is kept with the **token removed**, purely so it can be shown on screen. In your own setup the real file contains your token, which is needed for authentication to the SQL warehouse.
- **Token expiry:** if you set the token to expire (e.g. 1 day) and later get a database error (e.g. concurrency/connection failure), just generate a **new token in Databricks and update it in `profiles.yml`**. You do **not** need to run `dbt init` again.

### Profile names must match
- In `dbt_project.yml`, the `profile:` field must have **the same name** as the top-level key in `profiles.yml`.
- Both must match your project name (e.g. `dbt_youtube`). The default might say `default`, so change it to match.
- Inside the profile there's an `outputs` section with named connections. Currently one called **`dev`**, with `target: dev`. We'll add `prod` later.

---

## 4. Project folder structure

After `dbt init`, the project folder contains:

| Item | Purpose |
|---|---|
| `analyses/` (or `analysis`) | Scratch queries for reference that are **not** part of the build |
| `logs/` | DBT logs |
| `macros/` | Reusable Jinja functions (macros) |
| `models/` | **Your main SQL transformation code** |
| `seeds/` | CSV lookup/mapping files |
| `snapshots/` | Slowly changing dimension (Type 2) definitions |
| `tests/` | Singular tests (and custom generic tests) |
| `.gitignore` | Git ignore rules |
| `dbt_project.yml` | **Project configuration, the backbone of DBT Core** |
| `README.md` | Readme |

It's just a folder convention. Nothing scary.

### `dbt_project.yml`: the backbone
Whatever you do in DBT Core, you give its metadata/configuration here. It tells DBT where to look and how to behave.
- Example: it has `model-paths: ["models"]`, meaning "to run models, go to the `models` folder". You *could* rename the folder, but then you'd have to change this path too. Usually people don't, though your organization's naming convention might demand it.
- It contains the project `name`, the `profile`, the paths, and later your folder-level model configs (materialization, schema, and so on).
- It gets covered in much more detail as we go.

---

## 5. YAML and Jinja: the Power User for dbt extension

The `dbt_project.yml` file is **YAML** ("YAML Ain't Markup Language" / "Yet Another Markup Language"). We'll be writing **Jinja inside both SQL and YAML**, but VS Code doesn't know that by default. Plain YAML doesn't understand Jinja. So we tell it.

### Install the extension
- VS Code → Extensions → search **"dbt"** → install **"Power User for dbt"** (the more popular one).
- It gives you **autocomplete, suggestions, lineage, DAG graphs, query preview/run, compile**, and most things you'd get in DBT Cloud, for free. After this you'll wonder why you'd need Cloud while learning (Cloud is still what organizations tend to use, because it's a managed product).

### Set it up
1. Click the **dbt Core** button in the bottom status bar → **Setup extension**.
2. Select the Python interpreter (already done).
3. Choose **Associate file types**. The extension tells you:
   - `*.sql` files should be associated with **`jinja-sql`**
   - `*.yml` files should be associated with **`jinja-yaml`**
4. Add items in the settings:
   - Item: `*.sql` → Value: `jinja-sql`
   - Item: `*.yml` → Value: `jinja-yaml`
   (Use `yml` here, not `yaml`, to match the files.)
5. Finish setup / mark all as done.

**Check it worked:** open `dbt_project.yml`. The file icon changes (red logo becomes grey) and the language shown in the status bar changes from **YAML → Jinja YAML**. Small detail, but "details are everything when you're a data engineer."

(Optional: the video also uses the Material Icon Theme extension for nicer folder icons. It's purely cosmetic.)

---

## 6. Building the bronze layer

### 6.1 Prepare the folders
Inside `models/`:
1. **Delete the `example` folder** (it contains sample SQL files and a schema file). We prefer our own naming and the **medallion architecture**.
2. Create folders at the same level inside `models`:
   - `bronze`
   - `silver`
   - `gold`
   - `source` (for source definitions, an "advanced" feature)

### 6.2 First bronze model (the simple way)
In **bronze**, create `bronze_sales.sql`:
```sql
select * from dbt_tutorial_dev.source.fact_sales
```
- **Do not add a semicolon**, since DBT will throw an error.
- Medallion rule: in bronze we do **no transformations**, only pull the data as-is.
- A DBT model is just a **SELECT statement**. You don't write `CREATE TABLE`. DBT adds that.

**Running it from the extension:** click the **play** button in the toolbar (that's the Power User extension). It runs the SQL on your Databricks SQL warehouse and shows the output. You can also pick a color theme for the results grid.

(The first run can be slow because the warehouse needs to start, and occasional "syntax error" blips can happen. Rerunning often fixes them.)

### 6.3 The problem with hardcoding: no lineage
If you open the **Lineage** tab for this model, you see only one object, with no idea where the data comes from. That's because the table name is hardcoded.

This is how many people do it, but it's not the ideal way. **The professional way is to define sources and reference them dynamically**, so DBT can track lineage.

### 6.4 Define sources: `sources.yml`
In `models/source/`, create **`sources.yml`**.

Don't try to memorize YAML. **YAML is for understanding, not memorizing.** Grab the structure from the DBT docs ("add sources to your DAG"). The structure:

```yaml
version: 2

sources:
  - name: source
    database: dbt_tutorial_dev
    schema: source
    tables:
      - name: fact_sales
      - name: fact_returns
      - name: dim_date
      - name: dim_store
      - name: dim_product
      - name: dim_customer
```

Explanation:
- `version: 2` is the schema version.
- `sources:` is a key whose value is a **list** (note the hyphen).
- **`name`**: the source name. Recommended practice: **one source per schema**. (Here the schema is also named `source`, which is just a coincidence.) By default the schema name equals the source name, and you only add `schema:` if they differ.
- **`database`**: in DBT terms, "database" = **catalog** in Databricks.
- **`tables`**: a list of dictionaries, each with a `name`.

**YAML vs JSON mental model:** YAML key/value pairs are like dictionary entries. A hyphenated line is an item in a list. Once you map it to JSON, YAML becomes obvious and it's much cleaner to read than nested JSON with braces and quotes. YAML is everywhere in DBT and CI/CD pipelines, so get comfortable with it.

### 6.5 Use the source with the `source()` function
Rewrite the bronze model:
```sql
select * from {{ source('source', 'fact_sales') }}
```
- Double curly braces `{{ }}` are Jinja. `source()` is a Jinja function.
- First argument: the **source name**. Second: the **table name** from that source.
- Run it again, then open **Lineage**. Now you see `fact_sales` as an upstream source of `bronze_sales`. That's the advantage of defining sources.

### 6.6 Create the remaining bronze models
Same pattern for each, all in `models/bronze/`:
- `bronze_returns.sql` → `source('source','fact_returns')`
- `bronze_customer.sql` → `source('source','dim_customer')`
- `bronze_date.sql` → `source('source','dim_date')`
- `bronze_product.sql` → `source('source','dim_product')`
- `bronze_store.sql` → `source('source','dim_store')`

(You wouldn't build every bronze model in a tutorial setting, but they're being created here for completeness.)

**Gotcha:** if you misspell a table name in a model (e.g. `dim_date`), you get a **compilation error** telling you which model failed. Check the name against `sources.yml`.

---

## 7. Running models: materializations and `dbt run`

### 7.1 Materialization in `dbt_project.yml`
Under `models:` in `dbt_project.yml`, the default example config references the `example` folder. Rename that to match **`bronze`**:

```yaml
models:
  dbt_youtube:
    bronze:
      +materialized: table
```
- The default (from the template) materializes as view. If you want **tables** in Databricks, set `+materialized: table`.
- This is called a **configuration**. It tells DBT *how* and *where* to build your models.

### 7.2 Run the models
From inside the project folder:
```
cd dbt_youtube
dbt run
```
- Logs show each model being built (1, 2, 3 … 6) and finally "completed successfully."
- The same info shows up in a pretty UI in DBT Cloud; in Core it's the terminal.
- In Databricks, go to the **default** schema. You'll see all six bronze tables, because your `profiles.yml` schema is `default`, so everything lands there for now.

### 7.3 The `target` folder: see the real SQL
After a run, a **`target/`** folder appears. Under `target/run/...` you can open any model and see the **actual SQL DBT executed**, e.g.:
```sql
create or replace table <catalog>.<schema>.<table> using delta as
select * from ...
```
You wrote only the `SELECT`. DBT added all the boilerplate (`create or replace table ... using delta as ...`). This is the place to go to **troubleshoot or confirm** what's running behind the scenes. Nothing is hidden.

Also: `target/compiled` holds compiled SQL (Jinja resolved), and later you'll see tests and seeds there too.

### 7.4 Cleaning: `dbt clean`
- Every run regenerates `target/`. To remove it:
  ```
  dbt clean
  ```
  The `target` folder disappears.
- **Important:** if you delete a model from your project, DBT does **not** automatically delete the corresponding table in the warehouse. That leftover is "garbage" you must clean yourself.

---

## 8. Configurations: three places to define them

A **configuration** tells DBT how to build models (materialization, schema, and so on). You can define config in **three places**:

| # | Where | Notes |
|---|---|---|
| 1 | **`dbt_project.yml`** | Folder-level defaults for many models. Lowest precedence |
| 2 | **Properties file** (a YAML file next to your models) | Model-level config. Medium precedence |
| 3 | **Config block** inside the model's `.sql` file | Highest precedence |

**Precedence rule (important):** the **most specific** config wins.
**Block > Properties file > `dbt_project.yml`.**
This matches the official docs: "the most specific config always takes precedence."

Example: set all bronze models to `table` in the project file, but make `bronze_date` a `view` in properties or a block. The view setting wins for that model.

### 8.1 Properties file
A properties file is **YAML**, lives in the model folder, and can hold configs, tests (covered in Part 3) and more. Convention used here: name it **`properties.yml`**, one per folder.

In `models/bronze/properties.yml`:
```yaml
version: 2

models:
  - name: bronze_date
    config:
      materialized: view

  - name: bronze_product
    config:
      materialized: view
```
- The `name` must **match the model file name** (without `.sql`).
- This sets those two models to views, overriding the project-level `table`.

### 8.2 Config block (inside the model)
In `bronze_sales.sql`, add at the top:
```sql
{{ config(materialized='view') }}

select * from {{ source('source', 'fact_sales') }}
```
This is the **block-level** config and wins over both other places.

### 8.3 Verify with `dbt run`
Run `dbt run` again. In Databricks you'll see views for `bronze_date`, `bronze_product` and `bronze_sales`, and the rest are still tables. (Sometimes you may still see an older table of the same name next to a view, depending on permissions. DBT doesn't always drop the old one, but the view is created.)

This shows precedence working across all three levels.

---

## 9. Committing and feature branches

Commit the bronze layer on `main` (you're still on main at this point):
```
git status
git add .
git commit -m "bronze layer"
```
(Run these from the **parent/root** folder or wherever the repo root is. You're committing everything, not just the dbt project. No `cd` into the project is needed.)

From now on, **don't work directly on `main`**. Create a **feature branch**:
```
git switch -c feature/<your-name-or-feature>
```
This creates and switches to a new branch from the current HEAD (main). Everything you do now stays in the feature branch until you merge.

---

## 10. Custom schemas per layer

Currently everything is created in the `default` schema. We want:
- bronze models → `bronze` schema
- silver models → `silver` schema
- gold models → `gold` schema

This is where configs come in handy.

### 10.1 Set the schema in `dbt_project.yml`
```yaml
models:
  dbt_youtube:
    bronze:
      +materialized: table
      +schema: bronze
    silver:
      +materialized: table
      +schema: silver
    gold:
      +materialized: table
      +schema: gold
```
You *could* also set `schema` in the properties file or a config block per model, but in ~90% of cases all models in a layer share one schema, so the project file is the right place. (Per-model schema is for the one-off case.)

### 10.2 The catch: DBT prefixes the default schema
By default DBT's behavior is: **`<default schema>_<custom schema>`**. With default schema `default` and custom schema `bronze`, you'd get **`default_bronze`**, not `bronze`.

This is driven by a built-in macro called **`generate_schema_name`**.

### 10.3 Fix: override the macro
1. Take the default `generate_schema_name` macro from the DBT docs ("custom schema" page).
2. Create **`macros/generate_schema.sql`**.
3. Paste the macro and **remove the part that adds the default schema as a prefix**, so that when a custom schema name is given, it is used as-is.

For reference, the typical version after modification looks like this:
```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```
(You don't need to understand this macro in depth right now. Macros are covered later. The key idea is just **drop the `default_schema ~ '_'` prefix**.)

### 10.4 Run
```
cd dbt_youtube
dbt run
```
Now the objects are created in the **`bronze`** schema, with no prefix. DBT even **creates the schema automatically** if it doesn't exist. Check in Databricks and you'll see the `bronze` schema with all the models.

Note: you may get a warning like "configuration paths exist which do not apply to any resource". That's only because the `silver` and `gold` folders have no models yet.

---

## 11. Node selection

Until now `dbt run` runs **every model**. Often you want to run only some. That's **node selection**.

**One model:**
```
dbt run --select bronze_date
```

**Multiple models** (put them in quotes, space-separated):
```
dbt run --select "bronze_date bronze_store"
```

**All models in a folder** (path-based):
```
dbt run --select models/bronze
```
With silver and gold folders present, this runs only bronze. (Right now only bronze exists, so all six run.)

"Node selection" is just a fancy name for this. It saves compute and time when you only want to test or rebuild part of the project.

---

## Part 2 Recap

- Source layer in Databricks: catalog `dbt_tutorial_dev` (catalog = database), schema `source`, tables from CSVs (Delta managed tables).
- `dbt init` builds the project and `profiles.yml` (host, HTTP path, token, Unity Catalog, catalog, schema, threads). Always **`cd` into the project** before running DBT commands. Verify with `dbt debug`.
- `profiles.yml`: the key connection file. Keep a copy in the project root. Profile names must match in `dbt_project.yml`. Refresh the token in that file if it expires.
- Folder structure: analyses, macros, models, seeds, snapshots, tests, `dbt_project.yml`.
- **Power User for dbt** gives preview, lineage and compile, and you must associate `*.sql → jinja-sql` and `*.yml → jinja-yaml`.
- A **model = a SELECT**. DBT writes the `CREATE` for you (see `target/`).
- **Sources** (`sources.yml` + `{{ source() }}`) give lineage and avoid hardcoding.
- **Materialization** (table / view) and configs live in 3 places: project file < properties file < config block (most specific wins).
- `dbt clean` removes `target/`. Deleted models are not auto-dropped from the warehouse.
- **Custom schemas** need `+schema:` in the project file and an overridden **`generate_schema_name`** macro to avoid the `default_` prefix.
- **Node selection**: `--select model`, `--select "a b"`, `--select models/bronze`.
- Work on **feature branches**, not `main`.

**Next (Part 3):** data tests (generic: unique, not_null, accepted_values, relationships; severity; singular tests; custom generic tests), `ref()`, seeds and the analysis folder.

Tell me when you're ready for Part 3.
