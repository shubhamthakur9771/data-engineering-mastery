# SQL Bootcamp – Revision Notes

## Part 2: Practice Database, Querying (DQL), Execution Flow, Joins, UNION and DML

> **What this part covers:** setting up the practice database (`ecom`) → first `SELECT` → `LIMIT` → `WHERE` (AND / OR / dates) → `LIKE` → `ORDER BY` → aliases → `GROUP BY` and `HAVING` → order of execution → joins (inner, left, right, full) → `UNION` (and the full-join workaround) → DML (`UPDATE`, `DELETE`).
>
> **Previously:** Part 1 (foundations, setup, DDL, constraints, keys). **Next:** Part 3 (transformations, CASE, window functions).

---

## 1. Building the practice database

Now that the concepts are done, it's time to actually *query* data. For that we need a proper database with realistic data. Instead of the default Sakila sample (some people may not have it), we build our own so everybody has identical data.

### Steps

1. Create a database and select it:

```sql
CREATE DATABASE ecom;
```

   Refresh the schema panel, then **double-click `ecom`** so it turns bold (selected as default).

2. Open the setup script from the repository (`Source_Setup/source.sql`), copy **all** of it, paste into a new query tab and run it. It creates the tables and inserts a lot of rows, so it takes a minute or two.

> **Gotcha (happened in the demo):** if you forget to select `ecom` *before* running, everything lands in whichever database was selected earlier. Fix: double-click `ecom` so it's bold, then run the script again.

3. Refresh – you will see five tables. Save this script as **chapter 2**.

### Why this database is special

It is designed as a **dimensional data model** – **fact and dimension tables** – exactly how data is queried in real-world warehouses.

- `dim_...` = **dimension** tables (descriptive data: who, what, where, when)
- `fact_...` = **fact** table (the measurable events: sales)

(How to *design* such a model is a data-modelling / warehousing topic; here we only learn to *query* it.)

### The tables (from the setup script)

| Table | Columns |
|-------|---------|
| `dim_date` | `date_key` (PK), `date`, `day`, `month`, `month_name`, `quarter`, `year`, `is_weekend` |
| `dim_customer` | `customer_key` (PK), `customer_id`, `first_name`, `last_name`, `gender`, `email`, `phone`, `country`, `state`, `city`, `join_date` |
| `dim_product` | `product_key` (PK), `product_id`, `product_name`, `category`, `brand`, `unit_price`, `launch_date` |
| `dim_store` | `store_key` (PK), `store_id`, `store_name`, `region`, `country`, `city` |
| `fact_sales` | `sales_id` (PK), `date_key`, `customer_key`, `product_key`, `store_key` (all four are **foreign keys** to the dimensions), `quantity_sold`, `unit_price`, `discount`, `total_amount` |

Notice how the keys from Part 1 appear here: primary keys, foreign keys, and **surrogate keys** (`customer_key`, `product_key` …). Data volume: 500 customers, 500 products, 50 stores, a date table, and ~1000+ sales rows.

---

## 2. Your first SELECT (DQL)

`SELECT` belongs to **DQL – Data Query Language**, the backbone of SQL. Everything from here on builds on it.

```sql
-- Read all columns
SELECT * FROM dim_customer;
```

- `SELECT` → what to read, `*` means **all columns**, `FROM` → which table, `;` → end.
- Result: customer key, customer id, first/last name, gender, email, phone, country, state, city, join date (the phone numbers are fake – don't dial them!).

**Specific columns only:**

```sql
SELECT customer_id, email
FROM dim_customer;
```

### Indentation / formatting (a habit that makes you a better developer)

SQL doesn't force indentation, but writing everything in one line becomes unreadable once queries get to 50+ lines (and in SQL, 50 lines is small). Format like this:

```sql
SELECT
    customer_id,
    email
FROM
    dim_customer;
```

`SELECT` → enter → tab → one column per line → `FROM` back at the start. The columns and the table become visually distinct. (Python *forces* you to indent, which is why people coming from it find it natural.)

---

## 3. LIMIT

By default Workbench's dropdown limits the result to 100 rows (we have 500 customers; set it to "Don't limit" to see them all). Limiting is good practice – it saves compute resources.

But you can also do the same **in code**, which works in every tool (not every workbench has the dropdown):

```sql
SELECT
    customer_id,
    email
FROM
    dim_customer
LIMIT 15;
```

`LIMIT 10`, `LIMIT 20`, `LIMIT 15` … returns just that many rows.

---

## 4. WHERE – filtering rows ("pruning" the data)

`WHERE` = **condition**. "Pruning" is the data-world word for filtering – applying conditions to shrink the data. It's the code behind the filter button in Excel.

### Think like the requirement-reader

A business person won't say "use WHERE." They'll say "I want all customers in California / all female customers / customers in Bangalore". Each of those *is* a condition. The skill is to break the request into: **what's my data (SELECT/FROM), what's my condition (WHERE), what's my grouping (GROUP BY)**.

### 4.1 Single condition

```sql
SELECT *
FROM dim_customer
WHERE gender = 'F';
```

- Text values go inside quotes (single or double). Only female rows come back.

### 4.2 Multiple conditions – AND

You can write **only one `WHERE`** per query. For several conditions, join them with `AND` inside it:

```sql
SELECT *
FROM dim_customer
WHERE gender = 'F' AND country = 'France';
```

### 4.3 Best practice: always use brackets

When using multiple conditions, **enclose each condition in parentheses**. It prevents "silent bugs" – errors that are invisible in small queries but nearly impossible to trace in big ones.

```sql
WHERE (gender = 'F') AND (country = 'France')
```

### 4.4 Filtering on dates (and numbers) with operators

Operators: `=`, `>`, `<`, `>=`, `<=`. Same idea for dates and numbers:

```sql
SELECT *
FROM dim_customer
WHERE (gender = 'F')
  AND (country = 'France')
  AND (join_date > '2022-01-01');
```

- Dates are compared as strings in `'YYYY-MM-DD'` form.
- Works for numbers too, e.g. `customer_key > 100`.

> **SQL = English + visualisation.** Before running a filter, picture how the data will shrink. If you can't "see" the output in your head, SQL feels harder than it is.

### 4.5 OR – and why brackets matter so much

Requirement: *"Females for sure; and then either the country is France **or** they joined after 2022-01-01."*

```sql
SELECT *
FROM dim_customer
WHERE (gender = 'F')
  AND ((country = 'France') OR (join_date > '2022-01-01'));
```

- **With the extra pair of brackets around the OR part**: `gender = 'F'` is non-negotiable; the second group is "either-or".
- **Without them**, `AND`/`OR` get evaluated in an unintended way and **male rows appear** even though the syntax is perfectly valid. That is a *silent error* – no error message, wrong answer.

> In an interview, under pressure, you'll write correct syntax, get a wrong output, and panic. Bracket your conditions and you avoid that.

---

## 5. LIKE – pattern matching

Requirement: *"All customers whose first name starts with T."* You can't use `=`; use **`LIKE` with a pattern**.

| Wildcard | Meaning |
|----------|---------|
| `%` | **Any number** of characters (including none) |
| `_` | **Exactly one** character |

```sql
-- Starts with T
SELECT * FROM dim_customer WHERE first_name LIKE 'T%';

-- Starts with T and ends with y
SELECT * FROM dim_customer WHERE first_name LIKE 'T%y';

-- T, then exactly 2 any characters, then f, then anything, then y
SELECT * FROM dim_customer WHERE first_name LIKE 'T__f%y';
```

The last one returns e.g. *Tiffany*: `T` + `__` (the two characters `i` and `f`) + `f` (the 4th letter) + `%` (the rest, here `an`) + `y`. "Tiffany" has two F's, which is why it matches.

Read the pattern left to right and it explains itself.

---

## 6. ORDER BY – sorting

Use `dim_product` (numeric `unit_price` makes sorting meaningful).

```sql
SELECT *
FROM dim_product
ORDER BY unit_price;          -- default = ascending (cheapest first)
```

- Default is **ascending (ASC)**: the cheapest product comes first.
- Add `DESC` for descending (most expensive first). Writing `ASC` explicitly is good practice – more readable.

### Mini-scenario: "top 3 most expensive products"

```sql
SELECT *
FROM dim_product
ORDER BY unit_price DESC
LIMIT 3;
```

> **This works for top-N / bottom-N**, but it is *not* the best approach. If the interviewer asks "find the product at the **5th position** by price", this breaks down – that needs **window functions** (covered in Part 3 and Part 4). Treat this as a workaround for simple cases.

---

## 7. ALIAS – renaming columns

Default column names are ugly; in real work you give **business-friendly names**.

```sql
SELECT
    product_key,
    product_id,
    product_name AS 'product name',
    category
FROM dim_product;
```

- `column AS new_name`.
- If the new name has a **space**, wrap it in quotes (`'product name'`).
- You'll use aliases everywhere (computed columns, joins, subqueries …).

---

## 8. GROUP BY – the "squeezing" idea

Requirement: *"Find the average price per category."* A valid, realistic business question (e.g., average price of clothing).

### Visualise it

- Many rows share the same category (e.g., three rows for *clothing*).
- You don't want three rows for clothing – you want **one**.
- So you **squeeze** (collapse) all rows of a category into one row. Imagine pressing the rows like a sandwich.
- Other columns must also be squeezed – so you tell SQL *how*: average? total? minimum? maximum? These "how" functions are **aggregate functions** (`AVG`, `SUM`, `MIN`, `MAX`, `COUNT`).

```sql
SELECT
    category,
    AVG(unit_price) AS avg_price,
    SUM(unit_price) AS total_price
FROM dim_product
GROUP BY category;
```

- `category` is the **origin of the squeezing** (the `GROUP BY` column), so it can be selected safely.
- Each other column needs an aggregate function.
- You can compute several aggregates in the same query (average *and* total).

---

## 9. HAVING – filtering *after* grouping

Requirement: *"Show only the categories whose average price is greater than 500."*

You'd think "filter → WHERE". But:

> **`WHERE` only works on columns that already exist in the table.** `avg_price` doesn't exist in the table – you *calculated* it. For conditions on **calculated / aggregated columns**, use **`HAVING`** (think of it as the "pro version" of WHERE).

```sql
SELECT
    category,
    AVG(unit_price) AS avg_price,
    SUM(unit_price) AS total_price
FROM dim_product
GROUP BY category
HAVING avg_price > 500;
```

| | WHERE | HAVING |
|--|-------|--------|
| Filters | individual rows | grouped / aggregated results |
| Works on | columns that exist in the table | calculated (aggregate) columns |
| Position | before GROUP BY | after GROUP BY |

> This is tricky for most people. Revisit and practise it ~10 times. Nobody understands everything in one go.

---

## 10. Order of execution of an SQL query

**The order you *write* a query is not the order SQL *runs* it.** Understanding the flow makes you write better, faster queries and debug better. It's a favourite interview question.

Take this query:

```sql
SELECT category, AVG(unit_price) AS avg_price
FROM dim_product
WHERE country = '...'          -- (imagine a country column)
GROUP BY category
HAVING avg_price > 500;
```

A wrong answer is "SELECT, FROM, WHERE, GROUP BY, HAVING". The real flow:

| Step | Clause | What happens |
|------|--------|--------------|
| 1 | **FROM** | Go to the table (like first opening the Excel file) |
| 2 | **WHERE** | Prune/filter rows early – smaller data = less computation = faster query |
| 3 | **GROUP BY** | Squeeze/aggregate |
| 4 | **HAVING** | Filter on the calculated columns |
| 5 | **SELECT** | Pick the final columns |
| 6 | **ORDER BY** | Sort |
| 7 | **LIMIT** | Cut down to N rows |

### The tricky follow-up

"HAVING (step 4) uses `avg_price`, but that alias is created in SELECT (step 5), which hasn't run yet. How does it work?"

- **MySQL is lenient** – it can resolve the alias, so `HAVING avg_price > 500` works.
- **Other SQL servers (e.g., MS SQL Server)** won't allow it. There you must repeat the logic: `HAVING AVG(unit_price) > 500`.
- Every SQL server behaves a bit differently at runtime – if code works in one and fails in another, this is a common reason.

---

## 11. JOINS

Joins are the most feared topic and, once understood, the most loved.

### 11.1 What is a join?

Combining **two (or more) tables** into one result. You need **at least two tables**, and you can join more than two. Like `VLOOKUP/XLOOKUP` in Excel, you need a **joining key (a joining column)**.

### 11.2 The demo tables

**orders**

| order_id | customer_id | price |
|----------|-------------|-------|
| 1 | 101 | 1000 |
| 2 | 201 | 1100 |
| 3 | 501 | 1200 |

**customers**

| id | name | email |
|----|------|-------|
| 101 | A | aa |
| 201 | B | bb |
| 301 | C | cc |

Joining key: `orders.customer_id = customers.id`.

Notice: 101 and 201 exist in both; 501 exists only in orders; 301 only in customers.

### 11.3 INNER JOIN (the "intersection")

Only records present in **both** tables.

| order_id | customer_id | price | id | name | email |
|----------|-------------|-------|----|------|-------|
| 1 | 101 | 1000 | 101 | A | aa |
| 2 | 201 | 1100 | 201 | B | bb |

501 and 301 are dropped.

### 11.4 LEFT JOIN

**All records from the left table**, whether or not there is a match in the right table. For rows with no match, the right-table columns are **NULL**.

| order_id | customer_id | price | id | name | email |
|----------|-------------|-------|----|------|-------|
| 1 | 101 | 1000 | 101 | A | aa |
| 2 | 201 | 1100 | 201 | B | bb |
| 3 | 501 | 1200 | NULL | NULL | NULL |

> **You will use LEFT JOIN most of the time.**

**Which is the left table?** Whatever you write in `FROM`. The table written after the `JOIN` keyword is the right table. With multiple joins, the result so far becomes the "left" for the next join.

### 11.5 RIGHT JOIN

Exact opposite of left join: all records from the right table; NULLs for unmatched left-side columns (here 301 appears with NULL order columns; 501 does not).

> In practice **nobody uses RIGHT JOIN**: if you want the other table to be the "full" side, just write it first in `FROM` and use LEFT JOIN. You'll hardly find `RIGHT JOIN` in any code repository – it's practically a meme. But know it.

### 11.6 FULL JOIN

All data from **both** tables – matching rows combined, non-matching rows kept with NULLs on the missing side.

| order_id | customer_id | price | id | name | email |
|----------|-------------|-------|----|------|-------|
| 1 | 101 | 1000 | 101 | A | aa |
| 2 | 201 | 1100 | 201 | B | bb |
| 3 | 501 | 1200 | NULL | NULL | NULL |
| NULL | NULL | NULL | 301 | C | cc |

### 11.7 Joins in code

First prepare demo data (live-coded in the video):

```sql
CREATE TABLE orders
(
    order_id INT,
    customer_id INT,
    price INT
);
-- (note: ORDER is a reserved word, so you cannot name a table "order" -> use orders)

INSERT INTO orders VALUES
(1, 101, 1000),
(2, 201, 1100),
(3, 501, 1200);

CREATE TABLE customers
(
    id INT,
    name VARCHAR(100),
    email VARCHAR(100)
);

INSERT INTO customers VALUES
(101, 'A', 'aa'),
(201, 'B', 'bb'),
(301, 'C', 'cc');
```

**Inner join**

```sql
SELECT *
FROM orders o
INNER JOIN customers c
    ON o.customer_id = c.id;
```

- `o` and `c` are **table aliases** – shorter than repeating table names, and used in the `ON` condition.
- You can pick columns from one table only (`SELECT o.*`) or specific ones (`o.order_id, c.id`).
- **A bare `JOIN` (no keyword) = INNER JOIN by default.**

**Left join** – same code, replace `INNER` with `LEFT`:

```sql
SELECT *
FROM orders o
LEFT JOIN customers c
    ON o.customer_id = c.id;
```

**Right join** – replace with `RIGHT`.

**Full join – NOT supported in MySQL:**

```sql
SELECT *
FROM orders o
FULL JOIN customers c        -- error in MySQL
    ON o.customer_id = c.id;
```

Writing `FULL OUTER JOIN` doesn't help either: MySQL doesn't support it (most other SQL servers do; `OUTER` is an optional word in some servers: `LEFT OUTER JOIN`, `RIGHT OUTER JOIN`, `FULL OUTER JOIN`).

---

## 12. UNION – and the full-join workaround

**UNION combines the results of two (or more) independent queries** into one result. Each query is independent; UNION just stacks the outputs.

A FULL JOIN = (LEFT JOIN result) + (RIGHT JOIN result). So in MySQL:

```sql
SELECT *
FROM orders o
LEFT JOIN customers c
    ON o.customer_id = c.id

UNION

SELECT *
FROM orders o
RIGHT JOIN customers c
    ON o.customer_id = c.id;
```

- Remove the semicolon from the first query – the whole thing is *one* statement.
- You can union any number of queries.
- Result = exactly the full-join table shown in the slides.

> **Extra detail worth knowing:** `UNION` removes duplicate rows (that's what stitches the matched rows back into one copy). `UNION ALL` keeps duplicates. The columns of all queries must line up in number and compatible types.

Save this as **chapter 4** – and remember it is a guide: the full join isn't supported, and `UNION` is the workaround.

---

## 13. DML commands – INSERT, UPDATE, DELETE

**DML = Data Manipulation Language** – commands that change the **data** (not the structure). You already used `INSERT`. As a developer you mainly need `INSERT`, `UPDATE`, and sometimes `DELETE`. (Some people count `SELECT` under DML too, but properly it's DQL.)

### 13.1 UPDATE

```sql
UPDATE customers
SET name = 'Sam'
WHERE id = 101;
```

- `UPDATE table SET column = value WHERE condition`.
- **Without `WHERE`, every row is updated!** Always include the filter.

**Safe update mode error:**

MySQL Workbench blocks updates/deletes that don't use a key column in the `WHERE`:

> *You are using safe update mode and you tried to update a table without a WHERE that uses a KEY column.*

To turn it off:

1. `Edit` → `Preferences` → `SQL Editor`
2. Scroll down and **untick "Safe Updates"**
3. Click OK, **close and reconnect** the connection.

Then (for example, updating by a non-key column like email) it works:

```sql
UPDATE customers
SET name = 'sam'
WHERE email = 'aa';
```

Verify with `SELECT * FROM customers;`.

### 13.2 DELETE

```sql
DELETE FROM customers
WHERE email = 'aa';
```

- Deletes **only the matching rows**.
- `DELETE FROM customers;` (no WHERE) would delete **all** rows – be careful.
- Remember the difference from Part 1: `DELETE` = removes chosen rows (DML); `TRUNCATE` = removes all rows (DDL); `DROP` = removes the table.

Save as **chapter 5**.

---

## 14. Quick recap of Part 2

- Practice DB = `ecom` (dimensional model: 4 dimensions + 1 fact). Always **select the DB** before running scripts.
- `SELECT cols FROM table` · `*` for all · `LIMIT n` for top rows.
- `WHERE` = row filter. One per query; chain with `AND`/`OR`; **always bracket conditions** (silent errors!).
- `LIKE` patterns: `%` = any chars, `_` = exactly one.
- `ORDER BY col [ASC|DESC]`; top-N via `ORDER BY … DESC LIMIT N` (simple case only; real nth-value needs window functions).
- `AS` creates aliases (quote names with spaces).
- `GROUP BY` squeezes rows; aggregates define *how*. `HAVING` filters grouped/aggregated results; `WHERE` filters raw rows.
- **Execution order:** FROM → WHERE → GROUP BY → HAVING → SELECT → ORDER BY → LIMIT. (MySQL lets HAVING use SELECT aliases; other servers may not.)
- **Joins:** inner (common), left (all from left – most used), right (rarely used), full (all from both; **not in MySQL → use LEFT UNION RIGHT**). Plain `JOIN` = inner.
- **DML:** `INSERT`, `UPDATE … SET … WHERE`, `DELETE FROM … WHERE`. Safe-update mode can be switched off in Preferences.

### Scripts for this part (chapters 3, 4, 5)

```sql
-- ===== Chapter 3 =====
-- FIRST SELECT
SELECT * FROM dim_customer;

-- LIMIT
SELECT customer_id, email
FROM dim_customer
LIMIT 15;

-- WHERE
SELECT * FROM dim_customer WHERE gender = 'F';

-- AND / OR
SELECT *
FROM dim_customer
WHERE (gender = 'F') AND ((country = 'France') OR (join_date > '2022-01-01'));

-- LIKE
SELECT * FROM dim_customer WHERE first_name LIKE 'T%';
SELECT * FROM dim_customer WHERE first_name LIKE 'T__f%y';

-- Sorting
SELECT * FROM dim_product
ORDER BY unit_price DESC
LIMIT 3;

-- ALIAS
SELECT product_key, product_id, product_name AS 'product name', category
FROM dim_product;

-- GROUPING
SELECT category, AVG(unit_price) AS avg_price, SUM(unit_price) AS total_price
FROM dim_product
GROUP BY category;

SELECT category, AVG(unit_price) AS avg_price, SUM(unit_price) AS total_price
FROM dim_product
GROUP BY category
HAVING avg_price > 500;

-- ===== Chapter 4 =====
-- INNER JOIN
SELECT * FROM orders o INNER JOIN customers c ON o.customer_id = c.id;
-- LEFT JOIN
SELECT * FROM orders o LEFT JOIN customers c ON o.customer_id = c.id;
-- RIGHT JOIN
SELECT * FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id;
-- FULL JOIN (not supported in MySQL) -> workaround with UNION
SELECT * FROM orders o LEFT JOIN customers c ON o.customer_id = c.id
UNION
SELECT * FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id;

-- ===== Chapter 5 =====
UPDATE customers SET name = 'sam' WHERE email = 'aa';
DELETE FROM customers WHERE email = 'aa';
SELECT * FROM customers;
```

---

*End of Part 2. Part 3 (transformations, CASE, window functions) is next.*
