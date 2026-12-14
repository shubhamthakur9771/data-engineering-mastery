# SQL Bootcamp – Revision Notes

## Part 4 (Final): Subqueries, CTEs, Real-Time Scenarios, Views, Stored Procedures, Functions and What's Next

> **What this part covers:** subqueries → CTEs (common table expressions) and the `IN` operator → three real-time scenarios (nth value, removing duplicates, `LAG`/`LEAD`) → views → stored procedures → user-defined functions → what to learn after SQL.
>
> **Previously:** Parts 1–3 (foundations & keys, querying/joins/DML, transformations/CASE/window functions).

---

## 1. Subqueries – a query inside a query

**Subqueries are queries written inside another query.** You use them when you need the result of one query inside another.

### 1.1 The motivating problem

*"Show all products whose price is greater than the **average** price."*

**Approach with two separate queries (works, but clumsy):**

```sql
SELECT AVG(unit_price) FROM dim_product;      -- returns ~495.79 -> note it down

SELECT * FROM dim_product
WHERE unit_price > 495;                        -- hard-coded value
```

The approach is right, but we want it in **one query**. The trick: replace the hard-coded number with the query that produced it.

```sql
SELECT *
FROM dim_product
WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product);
```

**Execution order:** the **inner query runs first** and produces a value (e.g., ~495.79); the outer query then compares `unit_price > thatValue`.

> **When to think "subquery":** when a requirement needs several queries, ask yourself whether you can fold them into one by nesting.

### 1.2 Subquery used as a *table* (in `FROM`)

A subquery can be used **anywhere** – including in the `FROM` clause, where its *result* is treated as a table (a kind of in-memory table).

Requirement: take the result above and further filter it to the product named *Figure Method*.

```sql
SELECT *
FROM
(
    SELECT *
    FROM dim_product
    WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product)
) AS subquery_table
WHERE product_name = 'Figure Method';
```

How to read it – **think from the inside out**:
1. Innermost: average price.
2. Middle: products above that average (a table-shaped result).
3. Outer: treat that result as a table (`subquery_table`) and filter it.

- **A derived table must have an alias** (here `subquery_table`) – otherwise MySQL says *"Every derived table must have its own alias."*
- To make it easy, once you wrap a query in `FROM ( … ) alias`, just **imagine it as a normal table** and forget its internals.

**Why use subqueries?** For **multi-step transformations**: one step, then the next, then the next. It also makes code more readable than doing everything at once. As a data engineer, you'll write these multi-step queries constantly.

---

## 2. CTEs – Common Table Expressions

CTEs are the "sibling" of subqueries – effectively a **temporary named table** for the duration of one query.

### 2.1 Subquery vs CTE – which to pick?

- They're alternatives; you can use either (even both in one query).
- When starting out, pick the one you find easier, then learn the other.
- Choose based on need: sometimes **performance**, sometimes **readability**, sometimes **multiple iterations**.
- A common habit: start with subqueries; once you have 2–3 nested ones, switch to CTEs for the hierarchy.
- **Important difference:** a subquery can sit anywhere (condition, table, …). A **CTE can only be used as a table** (you can't use a CTE in a `WHERE` comparison).

### 2.2 Syntax

Take the same product query from before and convert it:

```sql
WITH cte_table AS
(
    SELECT *
    FROM dim_product
    WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product)
)
SELECT *
FROM cte_table
WHERE product_name = 'Figure Method';
```

- `WITH <name> AS ( query )` defines the temporary table.
- Then you write a normal query on top of it – same result as the subquery version.

### 2.3 The `IN` operator (a very important operator)

Instead of chaining many `=` with `OR`, pass a **list** of values:

```sql
WHERE product_name IN ('Figure Method', 'Huge Change', 'Film Finally')
```

- The list uses **round brackets `( )`**, not square brackets (square brackets caused a syntax error in the demo).
- Means: the value can equal *any* one of these.

### 2.4 Chaining multiple CTEs (hierarchical)

Requirement: use the output of the first CTE as input for another.

```sql
WITH cte_table AS
(
    SELECT *
    FROM dim_product
    WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product)
),
cte_table_2 AS
(
    SELECT *
    FROM cte_table
    WHERE product_name IN ('Figure Method', 'Huge Change', 'Film Finally')
)
SELECT *
FROM cte_table_2
WHERE product_name = 'Figure Method';
```

Rules:
- **Write `WITH` only once.** Additional CTEs are separated by a **comma** (`,`), *not* a second `WITH`.
- The second CTE can select `FROM` the first one (treat it like any other table in the catalog).
- Mental trick: *forget the internals of the previous CTE; imagine it is just another table.*
- Final `SELECT` reads from the latest CTE.

> This is confusing at first – rewatch/re-run it a few times. For starters one level of CTE is enough; the rest comes with practice.

---

## 3. Real-time scenarios

These scenarios are your **building blocks** – they appear in interviews *and* daily work. Each scenario starts from a plain-English requirement, then breaks it into SQL pieces.

### Scenario 1 – Finding the nth value

> *"Get the **5th most expensive** product in our company."* (…or the 99th, or any n.)

- Don't answer with `ORDER BY … LIMIT 5` – that returns the top 5 rows, not the 5th. It gets awkward for n = 99. Use a ranking function.
- **Which ranking function?** `ROW_NUMBER`, `RANK`, `DENSE_RANK` → pick **`DENSE_RANK`**, because it doesn't skip rank numbers when there are ties.
- Plan: **rank → then filter on the rank**.

```sql
-- Step 1: rank everything
SELECT
    *,
    DENSE_RANK() OVER (ORDER BY unit_price) AS ranking
FROM dim_product;
```

You get rank 1, 2, 3 … on all rows. Now you need only rank 5. You can't filter a window-function result directly in `WHERE`, so **wrap the query in a subquery and filter outside** (this also shows how to combine SQL pieces; the subquery must have an alias):

```sql
SELECT subquery.*
FROM
(
    SELECT
        *,
        DENSE_RANK() OVER (ORDER BY unit_price DESC) AS ranking
    FROM dim_product
) subquery
WHERE ranking = 5;
```

**Level up – "the 5th product *in each category*":** add `PARTITION BY category`.

```sql
SELECT subquery.*
FROM
(
    SELECT
        *,
        DENSE_RANK() OVER (PARTITION BY category ORDER BY unit_price DESC) AS ranking
    FROM dim_product
) subquery
WHERE ranking = 5;
```

- You get the 5th row from every category.
- `n` can be anything (3rd, 10th …).
- **`DESC` vs default ascending:** without `DESC` you get the 5th **cheapest**; with `DESC` the 5th **most expensive**. Read the requirement carefully.

### Scenario 2 – Removing duplicates (deduplication)

Used constantly in data engineering. In big-data pipelines you *will* receive duplicates, and it's your responsibility to remove them. Interviewers often add: "do it using `ROW_NUMBER`".

Set up duplicates in the `customers` table (same `id`, same details inserted twice):

```sql
INSERT INTO customers VALUES (301, 'C', 'cc');   -- duplicate of an existing row
INSERT INTO customers VALUES (101, 'A', 'aa');   -- another repeat
```

**Idea:**
1. `ROW_NUMBER` ignores ties and always counts 1, 2, 3 … so by itself it can't detect duplicates.
2. **Add `PARTITION BY` on the key column** – the count **resets for every new key value**:
   - key 201 (appears once) → 1
   - key 301 (appears twice) → 1, 2
   - key 101 (appears twice) → 1, 2
3. Keep only rows where the number = 1 → **one row per key**, duplicates gone. (If a key had 10 copies you'd see 1…10 and keep just the 1.)

```sql
SELECT subquery.*
FROM
(
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS dedup
    FROM customers
) subquery
WHERE dedup = 1;
```

- `ORDER BY` inside `OVER` can be anything here – it only decides **which** copy gets number 1.
- Note this removes duplicates in the *result*; it doesn't delete rows from the table.
- Remember this pattern – "ddup/de-duplication with `ROW_NUMBER`" – you'll use it all the time.

### Scenario 3 – `LAG` and `LEAD`

Two window functions that go hand in hand:
- **`LAG`** – value from a **previous** row.
- **`LEAD`** – value from the **next (following)** row.

Create a small `weather` table (day id + temperature):

```sql
CREATE TABLE weather
(
    id INT,
    temp FLOAT
);

INSERT INTO weather VALUES
(1, 10),
(2, 12),
(3, 9),
(4, 15),
(5, 20),
(6, 15),
(7, 12);
```

(A missing comma between rows causes a syntax error – easy to do while typing.)

**Requirement:** for each day, show the temperature of the **previous day** and of the **next day** (useful in dashboards, trends, predictions).

```sql
SELECT
    *,
    LAG(temp)  OVER (ORDER BY id ASC) AS prev_day_temp,
    LEAD(temp) OVER (ORDER BY id ASC) AS next_day_temp
FROM weather;
```

- `LAG(column)` / `LEAD(column)` **must be followed by `OVER(...)`** – these are window functions (forgetting `OVER` was a "silly mistake" in the demo).
- **`ORDER BY` is essential** – "previous" and "next" only make sense if the rows are sorted (here by day `id`).
- Day 1 has no previous day → **NULL**; the last day has no next day → **NULL**.

**General signature:** `LAG(column, offset, default)`

```sql
SELECT
    *,
    LAG(temp, 1, 0)  OVER (ORDER BY id ASC) AS prev_day_temp,
    LAG(temp, 2, 0)  OVER (ORDER BY id ASC) AS prev_2days_temp,
    LEAD(temp, 1, 0) OVER (ORDER BY id ASC) AS next_day_temp
FROM weather;
```

- **offset** = how many rows to go back/forward (1 = one day; 2 = two days).
- **default** = value to show instead of NULL when there's no such row (here `0`).
- With offset 2: day 3's "2 days prior" value is day 1's temperature (10) – i.e., Wednesday looks back to Monday.

---

## 4. Views

### 4.1 The problem

Say you've written your de-duplication query (13 lines now; 100+ lines in the real world). Every time you want that result you must re-run/re-write the whole query, and keep that query safe somewhere.

### 4.2 The solution – a **view**

> **A view is a stored query.** It gives a name to a query so you can run it with one short statement.

```sql
CREATE VIEW dedup_view AS
SELECT subquery.*
FROM
(
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS dedup
    FROM customers
) subquery
WHERE dedup = 1;
```

Refresh the schema → the view appears. Later, in any query window:

```sql
SELECT * FROM dedup_view;
```

→ same result as the long query.

Key points:
- A view **holds no data**. It stores only the *query*; each time you query the view, the stored query runs and returns the current result.
- You can create a view on **any** select query – simple, multi-step, CTE, subquery, whatever.
- A view can only contain a SELECT; it can't run DDL/DML and can't take parameters (stored procedures can – next).

---

## 5. Stored procedures

### 5.1 What are they?

> A stored procedure is a **predefined set of SQL statements stored in the database and executed (called) whenever needed.** Think of it as a **function in a programming language** – write the logic once, reuse many times.

- If you're from a programming background (Python, C++, Java, JavaScript): **stored procedure in SQL ≈ function in programming.**
- If you're not: a function/procedure is a block of logic stored under a name that you can call whenever you want.
- (A good reminder: as a data professional you should know a programming language – Python is the recommended one.)

### 5.2 How is it different from a view?

| View | Stored procedure |
|------|------------------|
| Holds only a `SELECT` query | Can hold DDL, DML, multiple statements |
| No parameters | Can take **parameters** |
| Just returns query output | Can perform actions |

In practice, **~99% of the time stored procedures are used to run DML commands** (insert/update/delete), not to run SELECTs.

> Stored procedures are less fashionable in the modern big-data world, but with the latest advances in SQL/data engineering people are coming back to them. Understand the concept. Also: **syntax differs between SQL servers** – concept is the same; syntax you can look up.

### 5.3 Why `DELIMITER`?

Normally `;` ends a statement. A stored procedure contains *several* statements, each ending with `;`. SQL can't tell whether a `;` is the end of an inner statement or the end of the whole procedure. So:

1. Temporarily change the delimiter to something else (e.g., `//`).
2. Write the procedure (inner statements use `;`).
3. End the procedure with the new delimiter.
4. Change the delimiter back to `;`.

### 5.4 Syntax and example

```sql
DELIMITER //

CREATE PROCEDURE first_procedure(IN p_id INT, IN p_name CHAR(100), IN p_email CHAR(100))
BEGIN
    INSERT INTO customers
    VALUES
    (p_id, p_name, p_email);
END //

DELIMITER ;
```

Parts:
- `CREATE PROCEDURE name(parameters)`.
- **Parameters** have a mode, a name and a data type. `IN` = **input** parameter (the caller supplies the value). `OUT` = output parameter (returns something). In practice you'll use `IN` almost always.
- `BEGIN … END` wraps the actual statements.
- Parameter names are prefixed with `p_` here so they don't clash with column names (using plain `email` in the body caused an *unknown column* error in the demo – the body used a name that wasn't the parameter's).
- **To re-create** a procedure that exists, `DROP PROCEDURE first_procedure;` first, then create it again.

**Calling it:**

```sql
CALL ecom.first_procedure(10, 'blabla', 'ejccagcjg');
```

- `CALL database.procedure_name(values…)`.
- In Workbench you can also expand *Stored Procedures* and click the **lightning (thunderbolt) icon** to get a dialog with input boxes; clicking *Execute* generates the same `CALL` statement automatically.

Result: whenever you want to insert a row, you don't write the `INSERT` – you `CALL` the procedure with parameters.

---

## 6. Functions (user-defined functions)

### 6.1 Procedure vs function (clearing the naming confusion)

- In programming languages "function" ≈ SQL **stored procedure**.
- In SQL, **functions** are best thought of as **custom *transformation* functions** – like `UPPER(category)` but written by you.

> *If a function you want doesn't exist in SQL, create your own and use it exactly like a built-in.* Example: there's no built-in "square" (imagine!) → create `square_it`.

**Definition:** functions in MySQL are predefined or user-defined routines that perform operations on data and **return a single value**. Predefined = `UPPER`, `LOWER`, `CONCAT`…; user-defined = yours. They simplify queries, perform calculations (e.g., an organisation-specific KPI formula) and standardise logic. A function **cannot run DML commands** – it only returns a value.

### 6.2 Syntax and example

```sql
DELIMITER //

CREATE FUNCTION square_it(x INT)
RETURNS INT
DETERMINISTIC
BEGIN
    RETURN x * x;
END //

DELIMITER ;
```

- Parameters need only a **name and a type** – no `IN`/`OUT`.
- `RETURNS <type>` declares what type of value comes back.
- Same `DELIMITER` pattern as stored procedures.

**The "deterministic" error:** without a characteristic, MySQL complains that *this function has none of DETERMINISTIC, NO SQL, or READS SQL DATA in its declaration*. You must declare a characteristic. Options:

| Characteristic | Meaning |
|----------------|---------|
| `DETERMINISTIC` | Same input always gives same output (like squaring) |
| `NOT DETERMINISTIC` | Output can vary for the same input |
| `CONTAINS SQL` / `NO SQL` | Whether it contains SQL statements |
| `READS SQL DATA` | Reads (but doesn't change) data |
| `MODIFIES SQL DATA` | Changes data |

(Some servers set a default for you; MySQL here doesn't.)

**Using it like any other function:**

```sql
SELECT
    unit_price,
    square_it(unit_price)
FROM dim_product;
```

Output: each price squared. You can put **any logic** inside – e.g., an organisation-specific formula that computes a KPI/metric.

### 6.3 Stored procedure vs function – cheat sheet

| | **Stored procedure** | **Function** |
|--|---------------------|--------------|
| Invoked with | `CALL name(…)` | Used inside a query: `SELECT name(col)` |
| Returns | Nothing required (can use OUT params) | **A single value** |
| Can run DML (insert/update/delete) | **Yes** (main use) | **No** |
| Parameter modes | `IN`, `OUT` | Just name + type |
| Typical use | Run reusable actions/DML | Custom column transformations |
| Analogy | Function in a programming language | Custom `UPPER()`-style transformation |

Also don't forget: **View** = a stored query (no parameters, no DML).

---

## 7. Where to go from here

You've now gone from "what's a database?" to window functions, CTEs, views, stored procedures and custom functions. Suggested next steps:

1. **Practise.** Re-run every chapter script, build your own conditionals and requirements (the "think like a business manager, then like a developer" exercise), and solve problems on HackerRank (easy → medium) and then LeetCode. SQL is a never-ending subject; each new problem teaches a new function.
2. **Learn a programming language – Python.** It's required for data engineering (and where the "function" concept is natural).
3. **Learn data modelling.** For data engineering this means **dimensional data modelling** (facts and dimensions – exactly like the practice database). Don't confuse it with the **normalisation forms** that DBAs use; data engineering uses dimensional modelling.
4. **Then data warehousing.**

Keep the right attitude: you don't need to be a genius, just be curious and ask questions.

---

## 8. Quick recap of Part 4

- **Subquery** = query inside a query; inner runs first; can be used in `WHERE`, `FROM` (needs an alias) and more. Great for multi-step logic.
- **CTE** = `WITH name AS (query)`; can only be used as a table; write `WITH` once and chain extra CTEs with commas. Treat earlier CTEs as normal tables.
- **`IN (a, b, c)`** matches any value from a list (round brackets).
- **nth value:** `DENSE_RANK() OVER (PARTITION BY … ORDER BY … DESC)` in a subquery, then filter `ranking = n`.
- **De-duplication:** `ROW_NUMBER() OVER (PARTITION BY key ORDER BY key)` then keep `= 1`.
- **`LAG` / `LEAD`:** `LAG(col, offset, default) OVER (ORDER BY …)` for previous/next rows; need `OVER` and `ORDER BY`.
- **View** = saved query, no data stored. **Stored procedure** = reusable block (with `IN`/`OUT` params, mostly DML, called with `CALL`). **Function** = custom transformation returning one value (needs `DETERMINISTIC`/etc., used inside `SELECT`).
- Both procedures and functions need `DELIMITER` changes while being created.

### Scripts for this part (chapters 9–14)

```sql
-- ===== Chapter 9: SUBQUERIES =====
SELECT * FROM dim_product
WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product);

SELECT *
FROM
(
    SELECT * FROM dim_product
    WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product)
) AS subquery_table
WHERE product_name = 'Figure Method';

-- ===== Chapter 10: CTEs =====
WITH cte_table AS
(
    SELECT * FROM dim_product
    WHERE unit_price > (SELECT AVG(unit_price) FROM dim_product)
),
cte_table_2 AS
(
    SELECT * FROM cte_table
    WHERE product_name IN ('Figure Method','Huge Change','Film Finally')
)
SELECT * FROM cte_table_2
WHERE product_name = 'Figure Method';

-- ===== Chapter 11: REAL TIME SCENARIOS =====
-- Scenario 1 [nth value]
SELECT subquery.*
FROM
(
    SELECT *,
        DENSE_RANK() OVER (PARTITION BY category ORDER BY unit_price DESC) AS ranking
    FROM dim_product
) subquery
WHERE ranking = 5;

-- Scenario 2 [removing duplicates]
SELECT subquery.*
FROM
(
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS dedup
    FROM customers
) subquery
WHERE dedup = 1;

-- Scenario 3 [lag & lead]
SELECT *,
    LAG(temp,1,0)  OVER (ORDER BY id ASC) AS prev_day_temp,
    LAG(temp,2,0)  OVER (ORDER BY id ASC) AS prev_2days_temp,
    LEAD(temp,1,0) OVER (ORDER BY id ASC) AS next_day_temp
FROM weather;

-- ===== Chapter 12: VIEWS =====
CREATE VIEW dedup_view AS
SELECT subquery.*
FROM
(
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS dedup
    FROM customers
) subquery
WHERE dedup = 1;

-- ===== Chapter 13: STORED PROCEDURE =====
DELIMITER //
CREATE PROCEDURE first_procedure(IN p_id INT, IN p_name CHAR(100), IN p_email CHAR(100))
BEGIN
    INSERT INTO customers
    VALUES (p_id, p_name, p_email);
END //
DELIMITER ;

CALL ecom.first_procedure(10, 'blabla', 'ejccagcjg');

-- ===== Chapter 14: FUNCTIONS =====
DELIMITER //
CREATE FUNCTION square_it(x INT)
RETURNS INT
DETERMINISTIC
BEGIN
    RETURN x * x;
END //
DELIMITER ;

SELECT unit_price, square_it(unit_price)
FROM dim_product;
```

---

## Appendix: the whole course at a glance

| Chapter | Topic | Notes file |
|---------|-------|-----------|
| 1 | Database, SQL, setup, DDL, constraints, keys | Part 1 |
| 2 | Practice database (`ecom`) | Part 2 |
| 3 | SELECT, LIMIT, WHERE, LIKE, ORDER BY, alias, GROUP BY, HAVING, execution flow | Part 2 |
| 4 | Joins and UNION | Part 2 |
| 5 | DML (UPDATE, DELETE) | Part 2 |
| 6 | Numeric, date, casting, string transformations | Part 3 |
| 7 | Conditionals (CASE) | Part 3 |
| 8 | Window functions (aggregates, frames, ranking) | Part 3 |
| 9 | Subqueries | Part 4 |
| 10 | CTEs | Part 4 |
| 11 | Real-time scenarios (nth value, dedup, LAG/LEAD) | Part 4 |
| 12 | Views | Part 4 |
| 13 | Stored procedures | Part 4 |
| 14 | Functions | Part 4 |

---

*End of the series. All four parts together cover the full video.*
