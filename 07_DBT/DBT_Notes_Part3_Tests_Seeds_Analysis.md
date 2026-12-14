# DBT Masterclass Notes: Part 3 of 5
## Data Tests (Generic, Singular, Custom Generic), `ref()`, Seeds and the Analysis Folder

> **Roadmap**
> 1. Intro and environment setup (done)
> 2. Source setup, `dbt init`, profiles, bronze layer, configs, custom schemas, node selection (done)
> 3. **Data tests, `ref()`, seeds, analysis folder (this file)**
> 4. Jinja and macros, silver layer
> 5. Snapshots, `dbt build`, deployment, GitHub

---

## 1. Why DBT tests?

Writing code in a templated format is great, but real data engineering means **validating data before building on top of it**. Duplicates, for example, are non-negotiable. DBT thought about this and gives us a **test module**.

A DBT test is an **assertion / validation check / expectation** you make about your models and other resources (sources, seeds, snapshots). When you run `dbt test`, DBT tells you whether each test **passes or fails**.

(In this section we're talking about **data tests**, not unit tests. Unit tests are a separate topic.)

There are two main kinds of data tests:
1. **Generic tests**: reusable checks applied to columns
2. **Singular tests**: custom SQL checks for business/KPI logic

---

## 2. Generic tests

Generic tests are used in almost every solution. DBT ships with **four built-in generic tests**:

| Test | What it checks |
|---|---|
| `unique` | No duplicate values in the column |
| `not_null` | No null values |
| `accepted_values` | Column only contains values from an allowed list |
| `relationships` | Values exist in a column of another model (referential integrity) |

`unique` + `not_null` go on essentially every primary key, since a primary key should be unique and non-null.

### Where do you define them?
**In the properties file (YAML)** of the model's folder, on the **column level**. The structure:

```yaml
version: 2

models:
  - name: bronze_sales
    columns:
      - name: sales_id
        data_tests:
          - unique
          - not_null
```
- `models` is a **list** (so you can add many models).
- Each model has a list of `columns`.
- Each column can have a list of `data_tests`, and **you can add multiple tests to one column**.

### Do we test the bronze layer if we don't transform?
Yes. In bronze we don't *transform*, but we should still **expect a primary key to be unique and not null**. If the source claims to have a primary key and it has duplicates, that's the **source provider's problem, not yours**. You don't silently dedupe it. The test failing tells the right people. (If the source says it has *no* primary key, that's a different story.)

---

## 3. Practical: adding generic tests

### 3.1 Find the primary keys
Run the bronze models and inspect them:
- `bronze_sales` → primary key is **`sales_id`** (the video briefly mistypes it as `sale_id`, so double-check the real column name before writing the test).
- `bronze_store` → primary key **`store_sk`** (surrogate key).

### 3.2 Add unique and not_null
In `models/bronze/properties.yml` (the same file that held the materialization configs), add under `models:`:

```yaml
  - name: bronze_sales
    columns:
      - name: sales_id
        data_tests:
          - unique
          - not_null

  - name: bronze_store
    columns:
      - name: store_sk
        data_tests:
          - unique
          - not_null
```

### 3.3 Add `accepted_values`
Suppose the store name must be one of a fixed list (guarding against spelling or case-sensitivity differences):

```yaml
      - name: store_name
        data_tests:
          - accepted_values:
              arguments:
                values: ['Mega Mart Manhattan', 'Mega Mart Brooklyn', 'Mega Mart San Jose', 'Mega Mart Toronto']
```

**Notes on the syntax:**
- The test is `accepted_values`, and **its parameters now go under `arguments:`**, then `values:`. This is a recent change, as older versions put `values` directly under the test.
- In YAML a list can be written with dashes or **inline with brackets**. An inline list is more readable here.
- **Watch indentation.** `arguments` is nested inside `accepted_values`.

### 3.4 Run the tests
From inside the project folder:
```
cd dbt_youtube
dbt test
```
Result summary: "Found 6 models, 5 data tests, 6 sources..." and then pass/fail per test.

**What happened in the demo:** one test failed (`accepted_values` on the store name). Checking the real data in Databricks showed the cause was a **spelling mistake in the list** ("Manhattan" had been written wrongly). This is the point: **one wrong value can stop you from processing bad data**, and that's what tests are for. After fixing, it still failed once more for another naming mismatch. The lesson: compare against the actual data.

---

## 4. Test severity: error vs warn

By default a failing test **throws an error**. But sometimes a check is just "good to have", not critical. You can set the **severity** to `warn` so it only warns:

```yaml
      - name: store_name
        data_tests:
          - accepted_values:
              arguments:
                values: [...]
              config:
                severity: warn
```
- `config` goes inside the test (same nesting level as `arguments`).
- Save the file before running (DBT only picks up saved files).

After `dbt test`, the summary now shows something like: **PASS=4, WARN=1, ERROR=0**. The test still flags the issue, but doesn't fail the run.

### Another accepted_values example: country
Add a test on the `country` column that allows only the two countries in the dataset:
```yaml
      - name: country
        data_tests:
          - accepted_values:
              arguments:
                values: ['USA', 'Canada']
```
(Try single quotes first. Double quotes work too if needed.)
This one passed with zero warnings and zero errors.

**Side note:** you may see a warning "configuration paths exist in your dbt_project.yml which do not apply to any resource". That's just because silver and gold folders have no models yet. Ignore it.

You can apply tests not just to bronze but to **silver, gold, seeds and snapshots** as well.

---

## 5. `ref()` function (introduced here)

Before the singular test, you meet the second key Jinja function:

- **`source()`** references tables from a defined **source**.
- **`ref()`** (short for **reference**) references **another DBT model** (or seed or snapshot).

```sql
select * from {{ ref('bronze_sales') }}
```

At compile time, DBT resolves it into the full object name. For example `bronze_sales` becomes `<catalog>.<schema>.bronze_sales` pointing to the actual table. You can click **compile** in the extension to see it. Using `ref()` also builds the **lineage** and ensures models run in the right dependency order.

---

## 6. Singular tests

Generic tests are for column-level checks like unique or not null. **Singular tests are one step ahead: logical tests.**

Think of them as tests for **business logic / KPIs**. They can involve multiple columns and multiple tables, with joins and sub-queries. It's *any SQL* you want to run as a test. Business stakeholders may care about these even though "unique/not null" is the data engineer's concern.

### How they work
- You put a `.sql` file in the **`tests/`** folder. Whatever is there is treated as a singular test.
- **The query should return the *bad* rows.**
  - If it returns **any rows → test FAILS**.
  - If it returns **no rows → test PASSES**.
  - (It works "in reverse" compared to what you might expect.)

### Example: no negative amounts
Why this matters: a single minus sign in the source can disrupt a whole finance sheet. We want to make sure `gross_amount` and `net_amount` in `bronze_sales` are never negative. (Discount amount can be negative in some situations, so we don't test it.)

Create **`tests/non_negative_test.sql`**:
```sql
select *
from {{ ref('bronze_sales') }}
where gross_amount < 0
   or net_amount < 0
```
Why `< 0`? Because we want to **find the violations**. If nothing is returned, all values are non-negative, so the test passes.

You can run the query in the editor first (no rows returned = pass). Then run `dbt test`:
- Total tests now: **6** (previously 5).
- The new test, `non_negative_test`, passes.

(Reminder: if you get "no dbt_project.yml found", you forgot `cd dbt_youtube`.)

### Examples of what singular tests can do
Anything complex: multiple joins, nested subqueries, KPI logic. Even something like **"fail if profit drops by more than 20%"**, which works like an alert.

### Seeing the generated SQL
In `target/`, open the test folder to see the query DBT actually runs, wrapped like `select count(*) ... from (<your query>)`. That's how singular tests execute.

---

## 7. Custom generic tests

What if you want something **reusable like a built-in generic test** but customized, for example a "non-negative" test you can drop onto any column in any model? That's a **custom generic test**.

### Setup
1. Inside `tests/`, create a folder named exactly **`generic`** (this folder name is mandatory so DBT treats files there as custom generic tests).
2. Create a file in it, e.g. **`generic_non_negative.sql`**. It's good practice to keep the **file name and test name the same**.

### The code
Start with a plain SQL statement:
```sql
select *
from model
where column < 0
```
Then wrap it in a **macro with the `test` keyword**:
```sql
{% test generic_non_negative(model, column_name) %}

select *
from {{ model }}
where {{ column_name }} < 0

{% endtest %}
```

Explanation:
- A **macro** is like a function in Python. Here the macro/test has **two parameters**: `model` and `column_name`.
- `{% test <name>(params) %}` ... `{% endtest %}` are the **only two reserved lines**. Everything between is your SQL.
- Inside the SQL, use **`{{ model }}`** and **`{{ column_name }}`** so they're treated as variables (not hardcoded literals).
- The parameter must be named **`column_name`** (not `column`). The video initially wrote `column` and corrected it to `column_name` to match the DBT docs.
- Same rule as singular tests: **return rows = fail**.

### Using it
In the properties file, apply it just like a built-in test:
```yaml
      - name: gross_amount
        data_tests:
          - generic_non_negative
```
You do **not** pass the parameters manually. DBT automatically passes the **model** (the model it's under) and the **column_name** (the column it's under).

Run `dbt test`: now **7 tests**, and `generic_non_negative_bronze_sales_gross_amount` passes.

> **Summary of tests**
> - **Generic**: built-in, column-level, defined in YAML
> - **Singular**: custom one-off SQL in `tests/`
> - **Custom generic**: your own reusable test (macro with `{% test %}`) in `tests/generic/`

---

## 8. Seeds

### What are seeds?
If you've worked with **lookup tables / mapping tables / parameter files**, seeds are the same idea in DBT. They are:
- Very **small**
- Very **static** (rarely change)
- Not worth loading from a source system, just there for reference/development (e.g. a mapping of category codes)

**How seeds work:** you place **CSV files** in the `seeds/` folder. DBT loads them into your warehouse as **tables**, in your chosen schema and catalog.

### Create a seed
Create **`seeds/lookup.csv`** (any name works). Contents: a small CSV, for example customer information columns with a few rows. (The video uses a dummy table with a customer ID and a few values just for demonstration.)

### Configure the schema for seeds
Without config, seeds go to the default schema/catalog. Just like models, configure in `dbt_project.yml`:

```yaml
seeds:
  dbt_youtube:
    +schema: bronze
```
(You *can* use a properties file for seeds too, but defining schema at the project level is easier to find.)

### Load seeds with `dbt seed`
Running `dbt run` does **not** create seeds. You need a dedicated command:
```
cd dbt_youtube
dbt seed
```
The summary now shows things like "6 models, 1 seed, 7 data tests, 6 sources". Creating a new table takes some time. When done, check Databricks: the **`lookup`** table exists in the **bronze** schema with the same name as the file.

### Use a seed in your models
Reference it with **`ref()`**, exactly like any model. No difference at all:
```sql
select * from {{ ref('lookup') }}
```

---

## 9. The `analyses` folder

Sometimes you want to run a **quick SQL query for reference or exploration** without it being part of the project build. That's what the **`analyses`** folder is for.

Example, `analyses/explore.sql`:
```sql
select * from {{ ref('lookup') }}
```
- DBT will **not** run or build this as part of your project. It won't create any table or view.
- It stays for **your reference**. You can open it, compile it, and run it from the editor whenever you need.
- Good for scratch queries, quick checks and Jinja experiments (you'll use it a lot in the next part).

---

## 10. Lineage and the `target` folder (recap)

- With seeds in place, you can view lineage of a seed file too (click **reset** in the lineage panel if it shows a message instead of the graph). Lineage becomes richer when silver and gold are built.
- `target/` now has queries for **runs, tests and seeds**. Every query DBT runs is stored there, so nothing is hidden.
- `dbt clean` removes it whenever you want.

---

## 11. Commit your work

You're on the feature branch. From the root:
```
git add .
git commit -m "seeds and tests"
```
(The message is anything descriptive, such as what you learned or built in this stage.)

---

## Part 3 Recap

- **Tests** = assertions about your data. Run with `dbt test`. Always `cd` into the project first.
- **Generic tests**: `unique`, `not_null`, `accepted_values`, `relationships`. Defined in a **properties YAML** on columns under `data_tests`. Newer syntax for parameters: `arguments:` (e.g. `values`).
- **Severity**: `config: severity: warn` makes a failure a warning instead of an error.
- **`ref('model')`** references models/seeds/snapshots and builds lineage.
- **Singular tests**: SQL in `tests/` that returns **bad rows**. Rows = fail, no rows = pass.
- **Custom generic tests**: `tests/generic/` with `{% test name(model, column_name) %} ... {% endtest %}`, reused like built-ins.
- **Seeds**: CSV files in `seeds/`, loaded with **`dbt seed`**, configured under `seeds:` in `dbt_project.yml`, used via `ref()`.
- **`analyses/`**: scratch SQL that is **not** part of the build.

**Next (Part 4):** Jinja in depth (variables, loops, if/else, whitespace control, `loop.last`, incremental-load logic), macros, and building the silver layer as a one-big-table with CTEs and a custom multiply macro.

Tell me when you're ready for Part 4.
