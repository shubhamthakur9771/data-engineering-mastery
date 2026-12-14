# DBT Masterclass Notes: Part 4 of 5
## Jinja, Macros and the Silver Layer

> **Roadmap**
> 1. Intro and environment setup (done)
> 2. Source setup, `dbt init`, profiles, bronze layer, configs, custom schemas, node selection (done)
> 3. Data tests, `ref()`, seeds, analysis folder (done)
> 4. **Jinja, macros, silver layer (this file)**
> 5. Snapshots, `dbt build`, deployment, GitHub

---

## 1. What is Jinja?

- **Jinja is a templating framework.** It lets you build templates with dynamic content.
- It's commonly used with **HTML** (for example Flask web apps pass dynamic content into pages), but it's not limited to HTML. Whatever sits inside the Jinja code, whether HTML, Python or SQL, Jinja doesn't care. The actual **rendering** is done by libraries and an interpreter (Python has libraries to render Jinja, and DBT does it for SQL).
- If you used Python list comprehensions to produce dynamic content before, Jinja is the more professional way to do it.

### Why it matters in DBT
SQL by itself lacks **programming capabilities** (loops, if conditions, variables). **Jinja adds programming capability on top of SQL.** DBT's docs describe it as turning your DBT project into a programming environment for SQL. You can do for loops, if conditions, case-like logic and so on. This is the **main power of DBT**: templates and dynamic code.

> You've already used Jinja: `{{ source() }}`, `{{ ref() }}` and `{{ config() }}` are all Jinja.

### Where to practice
Use the **`analyses/`** folder. Files there aren't part of the build, so they're a safe playground. You can **compile** them (to see the rendered output) but plain Jinja without a real query can't be "run".

---

## 2. Jinja syntax basics

Two kinds of delimiters:

| Syntax | Purpose |
|---|---|
| `{{ ... }}` | **Print / output** an expression or variable (the "mustache" syntax) |
| `{% ... %}` | **Statements**: `set`, `for`, `if`, `macro`, and so on |

**Rule of thumb:** whenever you *define* something or control flow (set, for, if), use `{% %}`. Whenever you *use or print* a value, use `{{ }}`.

### 2.1 Variables: `jinja_1.sql`
Create `analyses/jinja_1.sql`:
```sql
{% set name = 'anlamba' %}

{{ name }}
```
- `{% set name = ... %}` creates the variable.
- `{{ name }}` prints it.
- Click **compile** to see the output. The compiled result prints the value.

### 2.2 Whitespace control
When you compile, you may notice **extra blank lines** in the output (from the lines occupied by your `set` statement). To strip them, add a **minus sign** inside the delimiters, next to the percent sign:

```sql
{%- set name = 'anlamba' -%}
```
Minus on the left strips whitespace before; minus on the right strips whitespace after. It's optional, but it makes compiled output cleaner and more readable.

(Tip: if compile output doesn't seem to update, **save the file and refresh**. The extension sometimes lags.)

---

## 3. Loops and conditions: `jinja_2.sql`

### 3.1 For loop
```sql
{% set apples = ['Gala', 'Red Delicious', 'Fuji', 'Macintosh', 'Honeycrisp'] %}

{% for i in apples %}
    {{ i }}
{% endfor %}
```
Points:
- Same idea as Python `for i in list`.
- **Inside a `{% %}` block you don't need extra braces** to refer to variables (e.g. `apples` in the `for` line). You only use `{{ }}` when **printing** the value.
- The closing tag is **`{% endfor %}`** (not `endloop`).
- Anything you write between the tags that isn't Jinja is treated as **plain text/string**. To print the *variable* `i`, you must write `{{ i }}`.
- Use `{%- ... -%}` to remove extra whitespace between iterations.

### 3.2 If / else condition
Skip one item (e.g. we "don't like Macintosh"):
```sql
{% for i in apples %}
    {% if i != 'Macintosh' %}
        {{ i }}
    {% else %}
        I hate {{ i }}
    {% endif %}
{% endfor %}
```
Result: Gala, Red Delicious, Fuji, then "I hate Macintosh", then Honeycrisp.

Notes:
- `{% if ... %}` / `{% else %}` / `{% endif %}`. (The `else` isn't required. It's just to show.)
- Mixing a string with a variable (`I hate {{ i }}`) is equivalent to an **f-string in Python**. In Python the variable goes in single curly braces. In Jinja it's double.

---

## 4. Real-world Jinja: dynamic incremental query (`jinja_3.sql`)

### Background: incremental loading
**Don't create two separate pipelines** (one for the initial/full load and one for incremental loads). Handle both in **a single piece of code** controlled by a **flag**.

### Step 1: set variables
```sql
{% set incremental_flag = 1 %}
{% set last_load = 3 %}
```
- `incremental_flag`: 1 = incremental load, 0 = full/initial load.
- `last_load`: the last loaded value of your key column. Here it's a date surrogate key (`date_sk`), so `3` represents the last loaded key. (In the video the example key is `date_sk` because the table has a date key rather than a real date column.)

### Step 2: conditional WHERE clause
```sql
select *
from {{ ref('bronze_sales') }}

{% if incremental_flag == 1 %}
where date_sk > {{ last_load }}
{% endif %}
```
- If `incremental_flag == 1`, the `where date_sk > 3` clause is added, so only new data is selected.
- If not, no filter, so you get a full load.
- Compile it and you'll see `where date_sk > 3` (don't forget the `where` keyword. The video first forgot it).

### Step 3: dynamic column list (making it more professional)
Instead of `select *`, build the column list dynamically:

```sql
{% set columns_list = ['date_sk', 'sales_id', 'gross_amount'] %}

select
    {% for i in columns_list %}
        {{ i }}{% if not loop.last %},{% endif %}
    {% endfor %}
from {{ ref('bronze_sales') }}

{% if incremental_flag == 1 %}
where date_sk > {{ last_load }}
{% endif %}
```

**The comma problem:** if you print a comma after every column, the last column gets a trailing comma, which is invalid SQL. Solution: Jinja's built-in **`loop.last`**.
- `loop.last` is a **built-in Jinja loop variable** (not a DBT function). It's `True` when you're on the last element of the loop.
- So `{% if not loop.last %},{% endif %}` means "add a comma unless this is the last item."

Run it (it's real SQL now). If you get "column cannot be resolved", it's just a wrong column name (e.g. the video used `order_amount` first and then corrected to `gross_amount`), which is not a Jinja or DBT issue.

**Takeaway:** these building blocks (variables, loops, conditionals, `loop.last`) are what you use all the time with DBT. Practice them a few times.

(Extension tip: if the editor gets slow or unresponsive, use the command palette → **Reload Window**. It's one of the downsides of relying on extensions.)

---

## 5. Macros

### What is a macro?
A **macro is a function**. Macros in Jinja ≈ functions in Python. The purpose is **reuse**: write logic once, call it from many models.

### Where do macros live?
In the **`macros/`** folder. (You already have one: `generate_schema.sql` from Part 2. That's also a macro.)

### First macro: `multiply`
Create `macros/multiply.sql`. (Good practice: **make the macro name match the file name**.)

```sql
{% macro multiply(column_1, column_2) %}

    {{ column_1 }} * {{ column_2 }}

{% endmacro %}
```
- `{% macro name(params) %}` ... `{% endmacro %}`.
- Parameters are variables. To use them, wrap in `{{ }}`. Without the braces they'd be treated as literal text.

### Test it in `analyses/query_macro.sql`
```sql
select {{ multiply(10, 50) }} as test_column
```
- Compile, then run: the result should be **500**.
- **Common mistake:** putting the alias inside the braces. If you write `{{ multiply(10, 50) as test_column }}` you get the compile error *"expected token ... got as"* (end of print statement). **Keep `as test_column` outside the `{{ }}`.**
- You don't need to "register" macros with a command. DBT finds them in the `macros/` folder automatically.

---

## 6. Building the Silver Layer

### Goal
Create an **OBT (One Big Table)**-style model. This is a trend in modern data engineering, where instead of many tables you build **one big table per entity/requirement**. It works especially well as data models grow large.

### There is no fixed rule
> "There's no hard and set rule for data engineering."

What you build depends on **what your stakeholders want**. Bronze is raw, silver is "enriched/transformed", gold is typically dimensional (facts and dimensions). But if the stakeholder simply asks for one big combined table with certain columns, **that is what you deliver**. Dimensional modeling is the most common, but OBT and KPI-style tables are increasingly requested too. Know both.

### The requirement
Join **sales** with **products** and **customers**, and find **which category, per gender, performs best** by total sales.

### Use CTEs, not nested subqueries
DBT recommends **common table expressions (CTEs)** over nested subqueries because they are more readable and easier to maintain. You are expected to know SQL and CTEs.

**CTE syntax reminder:** only the first CTE starts with `WITH`. Subsequent CTEs are separated by commas and just have `name as (...)`. A CTE can also reference a previous CTE.

### Create `models/silver/silver_sales_info.sql`

**Step 1: CTE per source model**
```sql
with sales as (
    select
        sales_id,
        product_sk,
        customer_sk,
        gross_amount,
        unit_price,
        quantity,
        payment_method
    from {{ ref('bronze_sales') }}
),

products as (
    select
        product_sk,
        category
    from {{ ref('bronze_product') }}
),

customers as (
    select
        customer_sk,
        gender
    from {{ ref('bronze_customer') }}
),
```
(The video named them `bronze_sales`, `bronze_products`, etc. at first, then simplified to `sales`, `products`, `customers` to avoid confusion with the model names.)

**Step 2: join them in another CTE, using the macro**
```sql
joined_query as (
    select
        sales.sales_id,
        sales.gross_amount,
        sales.payment_method,
        products.category,
        customers.gender,
        {{ multiply('sales.unit_price', 'sales.quantity') }} as calculated_gross_amount
    from sales
    join products  on sales.product_sk  = products.product_sk
    join customers on sales.customer_sk = customers.customer_sk
)
```
- This **uses the `multiply` macro** you built earlier to create a calculated column. Compile it, and you'll see it replaced by `unit_price * quantity`.
- The video hit a "column cannot be resolved" error that turned out to be simply a **missing `from` clause**. Check the basics first when you get odd resolve errors.

**Step 3: final select (aggregation)**
```sql
select
    category,
    gender,
    sum(gross_amount) as total_sales
from joined_query
group by category, gender
order by total_sales desc
```
(Databricks also supports `group by all`.)

### Insights from the result
Running it shows total sales per category and gender. In the demo, for example, females lead in gaming, TV/home theater, computers and tablets, and beverages. Males lead in cleaning. Personal care is high for females. It's a quick demonstration that this is a **KPI-style table** (aggregated), not just a pure joined OBT.

### Homework
Build the **same kind of silver model for `returns`**: same structure, but with the returns tables instead of sales.

### Run only the silver models
```
cd dbt_youtube
dbt run --select models/silver
```
- Uses **node selection** (from Part 2) so you don't spend compute on rebuilding bronze.
- Check Databricks: **`silver_sales_info`** now exists in the **`silver`** schema (because of the `+schema: silver` config you set earlier).

Along the way, the video suggested also building **more macros** (transformation helpers) to use in your silver layer as practice.

---

## Part 4 Recap

- **Jinja** = templating language that adds programming (variables, loops, conditions) to SQL.
- `{{ }}` prints, `{% %}` is for statements. Use `-` inside delimiters to control whitespace.
- Loops: `{% for i in list %} ... {% endfor %}`. Conditions: `{% if %} ... {% else %} ... {% endif %}`.
- **`loop.last`** avoids trailing commas when generating column lists dynamically.
- Incremental logic: a flag + last-load variable + conditional `where`, all in one piece of code.
- **Macros** = reusable functions in `macros/` (`{% macro name(args) %} ... {% endmacro %}`). Call them with `{{ name(args) }}`. Keep the alias *outside* the braces.
- **Silver layer** = built with **CTEs**, `ref()` and macros, shaped by **what the stakeholder needs** (one big table / KPI table, not necessarily dimensional).
- Run just silver with `dbt run --select models/silver`.

**Next (Part 5, the final part):** snapshots and SCD Type 2, `dbt build`, deploying to a prod catalog using target variables and `profiles.yml`, and pushing the project to GitHub.

Tell me when you're ready for Part 5.
