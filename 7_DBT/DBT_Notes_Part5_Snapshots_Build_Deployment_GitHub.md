# DBT Masterclass Notes: Part 5 of 5
## Snapshots (SCD Type 2), `dbt build`, Deployment with Target Variables, GitHub

> **Roadmap**
> 1. Intro and environment setup (done)
> 2. Source setup, `dbt init`, profiles, bronze layer, configs, custom schemas, node selection (done)
> 3. Data tests, `ref()`, seeds, analysis folder (done)
> 4. Jinja, macros, silver layer (done)
> 5. **Snapshots, `dbt build`, deployment, GitHub (this file, final part)**

---

## 1. Snapshots and slowly changing dimensions

### Why snapshots?
One of the most important tasks for a data engineer is building **slowly changing dimensions (SCDs)**.
- **SCD Type 1** is simple: just an upsert/overwrite.
- **SCD Type 2** is harder, because you must **keep the history** of changes.

**DBT snapshots exist so you can build SCD Type 2 easily.** From the docs: analysts often need to look back at previous states of mutable tables. Some source systems don't keep history, and a snapshot **records changes to a mutable table over time**.

### How SCD Type 2 looks
Example: an order has status `pending` on one date and `shipped` the next day. A snapshot keeps **both rows**, with these columns added by DBT:
- **`dbt_valid_from`**: when this version became valid
- **`dbt_valid_to`**: when it stopped being valid. For the **current** version this is `NULL`, or a very large date such as `9999-12-31` if you configure it that way.

(Also created: `dbt_scd_id` and `dbt_updated_at`.)

### Modern way: YAML snapshots
- **Newer DBT versions define snapshots in YAML files** inside the `snapshots/` folder.
- Earlier, snapshots were `.sql` files with a snapshot block. That's the **legacy/deprecated** way, so learn the YAML way.

### Snapshot strategies
- **`timestamp`** (recommended by DBT and used in industry): uses a timestamp column to decide which record is newest.
- **`check`**: compares column values.

You need a **date/timestamp column** in the table to use the timestamp strategy.

---

## 2. Practical: building an SCD Type 2 snapshot

### 2.1 Create a table with a timestamp column
None of the existing tables has an update timestamp, so create a demo table. In a Databricks SQL query, in the **`source`** schema of the dev catalog:

```sql
create table dbt_tutorial_dev.source.items (
    id int,
    name string,
    category string,
    update_date timestamp
);

insert into dbt_tutorial_dev.source.items values
    (1, 'item 1', 'category 1', current_timestamp()),
    (2, 'item 2', 'category 2', current_timestamp()),
    (3, 'item 3', 'category 3', current_timestamp());
```
(The video first created it in `bronze` by mistake, then recreated it in `source`, which is where raw data belongs.)

Then register it in **`models/source/sources.yml`** by adding a table:
```yaml
      - name: items
```

### 2.2 Why you need a dedicated, deduplicated source for the snapshot
You *can* point a snapshot straight at a source table, but **good practice is to build a dedicated model first** whose job is **deduplication**. Reason:

- Say the source has `3, item 3` and later a new row `3, item 3 new` (same primary key, changed value). The source is behaving correctly as an upsert-style history.
- But the snapshot needs a **unique key**, and two rows with key `3` would cause a problem.
- So the upstream model picks **only the latest row per key** and passes it to the snapshot. The snapshot then manages the history.

### 2.3 Create the dedup model
`models/gold/source_gold_items.sql`:
```sql
with dedup_query as (
    select
        *,
        row_number() over (
            partition by id
            order by update_date desc
        ) as dedup_id
    from {{ source('source', 'items') }}
)

select
    id,
    name,
    category,
    update_date
from dedup_query
where dedup_id = 1
```
- `row_number()` is the standard way to dedupe.
- Order by the update timestamp **descending** so that row 1 is the **latest** version.
- Select only the columns you need (not the `dedup_id`).

### 2.4 Create the snapshot YAML
`snapshots/gold_items.yml`:
```yaml
snapshots:
  - name: gold_items
    relation: ref('source_gold_items')
    config:
      schema: gold
      database: dbt_tutorial_dev
      unique_key: id
      strategy: timestamp
      updated_at: update_date
      dbt_valid_to_current: "to_date('9999-12-31')"
```

What each setting means:
- **`name`**: the snapshot (and resulting table) name. Keep it consistent with the file name.
- **`relation`**: the upstream object, using `ref()` (or `source()`). Here it points at the model you just created.
- **`schema`**: target schema (`gold`).
- **`database`**: the catalog (DBT's word for it).
- **`unique_key`**: the key column (`id`).
- **`strategy`**: `timestamp`.
- **`updated_at`**: the timestamp column (`update_date`).
- **`dbt_valid_to_current`**: what to put in `dbt_valid_to` for current records. If you omit it, you get `NULL`. If you set it to a big date, you get that date. Some organizations prefer a big date over nulls.

### 2.5 Run it: `dbt snapshot` vs `dbt build`
Running only:
```
cd dbt_youtube
dbt snapshot
```
**fails** with "table or view gold.source_gold_items cannot be found", because the upstream model hasn't been built yet. `dbt snapshot` only builds snapshots.

You *could* run `dbt run` then `dbt snapshot` in order, but that doesn't scale. That's why DBT has:

### **`dbt build`**
```
dbt build
```
- Builds **everything in dependency order**: **models, seeds, snapshots and tests**, in one command.
- It's the main command used to **orchestrate DBT pipelines and for deployment**.
- You'll see it process all items (e.g. "1 of 17 ... 17 of 17"): macros, seeds, sources, models, tests, the snapshot.

When it completes, query:
```sql
select * from dbt_tutorial_dev.gold.gold_items;
```
You'll see the 3 rows plus the added columns (`dbt_valid_from`, `dbt_valid_to` as the big date, and so on).

### 2.6 Prove it works as SCD Type 2
Add a new version of item 3 to the **source** table with a fresh timestamp:
```sql
insert into dbt_tutorial_dev.source.items values
    (3, 'item 3 new', 'category 3', current_timestamp());
```
The source now has two rows for id 3, but the dedup model only passes the **latest**.

Run `dbt build` again, then query `gold_items`:
- **Old item 3** row: `dbt_valid_to` is now set to **the timestamp when it was replaced** (it expired).
- **New item 3** row: `dbt_valid_to` is the **big date** (current record).

That's SCD Type 2 built in minutes. Doing the same in PySpark means manually updating existing rows and inserting new ones, which takes much more effort.

---

## 3. Merging the feature branch

You've been working on the feature branch. Commit, then merge into `main`:
```
git add .
git commit -m "all done"
git switch main
git merge <your-feature-branch-name>
```
(In a real team this would be a pull request. Locally you merge directly.) You're now on `main` with everything committed. This is the best way to learn Git: just use it as you build.

---

## 4. Continuous deployment: moving to production

### The scenario
Everything was built in the **dev catalog**. Companies have different environment setups (dev, QA, prod), but the idea is the same: **deploy the same project into a separate production catalog**, without hardcoding anything again. Deployment is crucial. As the video puts it, no one cares about your development until it's deployed.

DBT makes this easy through **`profiles.yml` and target variables**.

### 4.1 Create the prod catalog and source
1. Databricks → Catalog → create catalog **`dbt_tutorial_prod`** (configure, grant access, next, save).
2. Create a schema named **`source`** in it.
3. Create the source tables. Instead of re-uploading CSVs, copy them from dev using SQL ("a smarter way"):

```sql
create table dbt_tutorial_prod.source.dim_customer as
select * from dbt_tutorial_dev.source.dim_customer;
```
Repeat for each source table: `dim_customer`, `dim_product`, `fact_sales`, `fact_returns`, `dim_date`, `dim_store`, and `items`.

In the real world prod source data would differ from dev. Copying is only to **simulate that environment** here. Only the `source` schema is created. **DBT will create bronze, silver and gold in prod.**

### 4.2 Add a prod connection in `profiles.yml`
Copy the `dev` output block and add a second one named **`prod`**, same details but with catalog **`dbt_tutorial_prod`**:

```yaml
dbt_youtube:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: dbt_tutorial_dev
      schema: default
      host: ...
      http_path: ...
      token: ...
      threads: 1
    prod:
      type: databricks
      catalog: dbt_tutorial_prod
      schema: default
      host: ...
      http_path: ...
      token: ...
      threads: 1
```
- **`target:`** names the **default** connection (currently `dev`).
- You could change `target: dev` to `target: prod` to deploy, but that's the **unprofessional way**. Don't edit the default target. Instead, **override the target from the command line** (below).

Apply the same change to your real `profiles.yml` (the video used a masked copy for display).

### 4.3 Target variables
DBT exposes **target variables**, which work like **environment variables** (in DBT Cloud they have a dedicated environment-variables area. In Core/Cloud they're called "target variables"). Examples:
- `{{ target.catalog }}`
- `{{ target.schema }}`
- `{{ target.name }}`

Test in `analyses/target_variables.sql`:
```sql
{{ target.catalog }}
```
Compile: it returns **`dbt_tutorial_dev`**, because the current target is `dev`. If the target were `prod`, it would return `dbt_tutorial_prod`.

### 4.4 Parameterize every hardcoded catalog
Search the project for anywhere you hardcoded the catalog and replace it with the target variable:

1. **`sources.yml`**:
   ```yaml
   database: "{{ target.catalog }}"
   ```
2. **Snapshot YAML (`gold_items.yml`)**:
   ```yaml
   database: "{{ target.catalog }}"
   ```
(**Keep the quotes** around the Jinja expression in YAML, otherwise it breaks.)

`dbt_project.yml` has no catalog hardcoded, and models use `source()` and `ref()`, so they follow automatically. With that, the same code points to dev or prod depending on the target.

### 4.5 Deploy to prod with one command
From inside the project:
```
cd dbt_youtube
dbt build --target prod
```
- `--target prod` overrides the default target and **must match the output name in `profiles.yml`** (the video hit "does not have a target named ... valid targets are dev" because of a typo in the prod name. Make sure the names match exactly).
- DBT builds everything: "8 models, 7 analyses, 7 data tests, 1 seed, 1 snapshot, 7 sources", **and runs the tests too** (`dbt build` takes care of tests, so nothing gets skipped).
- Expect "completed successfully" with no failures.

### 4.6 Verify
In Databricks, open the prod catalog. It now has the **bronze, silver and gold** schemas, all created by DBT. Everything has been deployed.

### Lineage view (bonus)
Opening a model (for example `silver_sales_info`) and viewing the lineage graph shows its direct upstreams (`bronze_customer`, `bronze_product`, `bronze_sales`) and their sources. Click the **+** next to a node to expand more upstream or downstream dependencies. Highlighting a node shows only its related lineage. It's dynamic and a great way to understand dependencies.

Then commit the final change:
```
git add .
git commit -m "<message>"
```

---

## 5. Pushing to GitHub (homework)

So far you have a **local repo**. Create a **remote repo** on GitHub and push to it, which also lets you put this project on your **resume** and show it in interviews.

### Steps
1. Create a GitHub account and a **new empty repository**. Ideally **don't create a README there**, so the remote has no commits to pull.
2. Check whether a remote is already connected:
   ```
   git remote -v
   ```
   If you see a URL, it's already linked. If not:
3. Add the remote:
   ```
   git remote add origin <your-repo-url>
   ```
4. *(Optional)* If the remote already has commits (e.g. you made a README), pull them first: `git pull origin main`.
5. Push your local `main`:
   ```
   git push origin main
   ```
   It will ask for credentials. Use a **personal access token** (GitHub → Settings → Developer settings → create a **classic token**).

After pushing, your remote repo mirrors your local one. If you need more help with Git and GitHub, search "git and github" on the channel for the dedicated masterclass.

> **Note (my addition, not from the video):** your `profiles.yml` in the project root contains your Databricks token. Before pushing a project to GitHub, make sure `profiles.yml` is excluded (add it to `.gitignore`) or that the token has been revoked, so you don't expose credentials publicly.

---

## 6. Closing thoughts from the video

- DBT is a new, rapidly updating technology, and this course used the **latest syntax** (YAML snapshots, `arguments:` in tests, and so on).
- You aren't expected to answer every interview question perfectly. What matters is having **solid context** so you can find the right docs and keep learning.
- Comfortable topics now: models, sources, configs (3 levels), custom schemas, node selection, generic/singular/custom tests, seeds, analyses, Jinja, macros, CTE-based silver layer, snapshots (SCD2), `dbt build`, target variables and deployment, and Git basics.

---

## Part 5 Recap

- **Snapshots** build **SCD Type 2** (`dbt_valid_from` / `dbt_valid_to`). They are now defined in **YAML** in `snapshots/`, using the **`timestamp`** strategy with `unique_key` and `updated_at`.
- Feed a snapshot from a **deduplicated model** (`row_number() ... order by update_date desc`, keep row 1).
- `dbt_valid_to_current` sets a big date instead of null for current rows.
- **`dbt build`** = models + seeds + snapshots + tests, in dependency order. This is your deployment/orchestration command.
- **Deployment** uses multiple outputs in `profiles.yml` (dev, prod) and **target variables** like `{{ target.catalog }}`. Never hardcode the catalog.
- Deploy with **`dbt build --target prod`**. Don't edit the default `target:`.
- Merge feature branch to `main`, then push to GitHub (`git remote add origin`, `git push origin main`).

---

## Appendix: Full command cheat sheet (whole course)

| Task | Command |
|---|---|
| Initialize UV project | `uv init` |
| Create venv | `uv sync` |
| Install packages | `uv add dbt-core dbt-databricks` |
| Export requirements | `uv pip freeze > requirements.txt` |
| Create DBT project + connection | `dbt init` |
| Test connection | `dbt debug` (from inside the project folder) |
| Run all models | `dbt run` |
| Run specific models | `dbt run --select name` / `--select "a b"` / `--select models/bronze` |
| Run tests | `dbt test` |
| Load seeds | `dbt seed` |
| Run snapshots | `dbt snapshot` |
| Build everything | `dbt build` |
| Build in prod | `dbt build --target prod` |
| Clean `target/` | `dbt clean` |
| New branch | `git switch -c <branch>` |
| Commit | `git add .` then `git commit -m "msg"` |
| Merge | `git switch main` then `git merge <branch>` |
| Push | `git remote add origin <url>` then `git push origin main` |

## Appendix: Key concepts to remember for interviews
- DBT = the **T** in ELT, uses the platform's compute via an **adapter**.
- **Core vs Cloud vs Canvas**.
- **Models** are SELECT statements, and DBT writes the DDL.
- **`source()`** vs **`ref()`**.
- **Config precedence:** block > properties > `dbt_project.yml`.
- **`generate_schema_name`** override for clean schema names.
- **Test types:** generic (4 built-in), singular, custom generic. **Severity** error/warn.
- **Seeds** for small static lookup data. **Analyses** for non-build queries.
- **Jinja:** `{{ }}` vs `{% %}`, loops, ifs, `loop.last`. **Macros** = functions.
- **Snapshots** with timestamp strategy for SCD2, fed by a deduplicated model.
- **`dbt build`**, **profiles targets**, **target variables** for CI/CD style deployment.
