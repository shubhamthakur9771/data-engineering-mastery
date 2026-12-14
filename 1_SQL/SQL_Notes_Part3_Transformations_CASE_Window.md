# SQL Bootcamp – Revision Notes

## Part 3: Column Transformations, Conditionals (CASE) and Window Functions

> **What this part covers:** numeric transformations → date functions → type casting → date formatting → string functions → `CASE WHEN` → window functions (what they are, running totals, moving averages, frames, `ROW_NUMBER` / `RANK` / `DENSE_RANK`, `PARTITION BY`).
>
> **Previously:** Part 1 (foundations, DDL, keys) and Part 2 (querying, joins, DML). **Next:** Part 4 (subqueries, CTEs, real-time scenarios, views, stored procedures, functions).

---

## 1. Column-level transformations (the area where you "flex")

So far we only *read* columns. Now we **transform** them. This is where you grow as a SQL developer, so don't compromise on it. We group transformations into:

1. Numeric transformations
2. Date transformations
3. Type casting
4. String transformations

> **A promise to make:** you cannot cover *all* functions – there are endless numbers of them, and each SQL server has its own. Make a "pinky promise" to keep discovering new functions by solving more problems. After learning these basics, practise on platforms like HackerRank (easy questions first), look at solutions, and add functions to your knowledge base. LeetCode is the next step up.

---

## 2. Numeric transformations

Anything you can write as a mathematical formula you can apply directly on a column.

Scenario: *"We're running a sale – give 10% off all unit prices."* 10% off means multiply by `0.90`.

```sql
SELECT
    unit_price * 0.90        AS discounted_price,
    unit_price + 10          AS taxed_price,          -- flat $10 tax
    unit_price / 10          AS fractioned_price,
    ROUND(unit_price, 1)     AS rounded_price,        -- round to 1 decimal place
    unit_price * unit_price  AS multiply_price
FROM dim_product;
```

- Add, subtract, multiply, divide – whatever your formula needs.
- You can even combine **two columns** (here we multiply a column with itself just for the demo; if you had another numeric column you'd multiply the two).
- `ROUND(column, n)` – round to `n` decimal places.
- Each expression gets an **alias** so the output column names are meaningful.

---

## 3. Date transformations

As a data engineer you will play with dates **a lot** – they're the backbone of analysis. Use the `dim_date` table (or any date column) for practice.

> **Important:** date functions are *not* standardised across SQL servers. Almost every SQL server handles them differently, so it's impossible to know all of them – expect to explore and debug. If something fails, check the server's documentation.

### 3.1 Getting the current date/time

```sql
SELECT
    date,
    NOW()            AS 'current_timestamp',
    UTC_DATE(),
    UTC_TIME(),
    UTC_TIMESTAMP()
FROM dim_date;
```

- `NOW()` → current **timestamp** (date + time) in **your local time zone**.
- `UTC_DATE()` → today's date in UTC. `UTC_TIME()` → time only. `UTC_TIMESTAMP()` → date + time in UTC.
- If your alias is a reserved word (like `current_timestamp`), wrap it in quotes – otherwise a syntax error.
- In the demo the local time differed from UTC by 3 hours, which is exactly what you'd see.

> **Why prefer UTC in the real world?** UTC is a generic, standardised time that doesn't change depending on where the query is run. If one person runs queries from India and another from the US, UTC keeps results consistent.

### 3.2 Extracting parts of a date

```sql
SELECT
    date,
    YEAR(date),
    MONTH(date),
    DAY(date),
    WEEKDAY(date),
    DAYNAME(date)
FROM dim_date;
```

- Also available: hour, minute, second, etc.
- `DAYNAME()` gives the weekday name (e.g., Saturday).
- **Weekday numbering varies by technology and region** (some start the week on Sunday = 1, some on Monday = 0 or 1). In MySQL, `WEEKDAY()` counts Monday = 0 … Sunday = 6, while `DAYOFWEEK()` counts Sunday = 1. Always test what your server returns.

**Extract only the date from a timestamp:**

```sql
SELECT DATE(UTC_TIMESTAMP());
```

### 3.3 Adding / subtracting days

```sql
SELECT
    date,
    ADDDATE(date, 2),     -- add 2 days
    SUBDATE(date, 2)      -- subtract 2 days
FROM dim_date;
```

(In the demo, `DATE_ADD(date, 2)` was tried first and failed – in MySQL `DATE_ADD` needs an `INTERVAL` syntax, whereas `ADDDATE(date, 2)` takes a plain number of days. Another example of "every server is different".)

### 3.4 Date difference – and a real use case

```sql
SELECT
    date,
    DATEDIFF(DATE(UTC_TIMESTAMP()), date) AS total_days
FROM dim_date;
```

`DATEDIFF(later_date, earlier_date)` → number of days between two dates (e.g., 14 Oct 2023 to mid-Oct 2025 ≈ 733 days).

**Why does this matter? A typical request:**

> "I want all orders that are more than **30 days old**."

You dynamically create a column with the number of days between the order date and *now*, then filter on it. The function and its application complement each other – knowing the function without the use case is only half the skill.

### 3.5 Converting text to a date – `CAST`

Sometimes a value isn't in date format but you need it as a date.

```sql
SELECT CAST('2025-01-01' AS DATETIME);
```

- `'2025-01-01'` is a **string** (it's in quotes). Casting makes it a datetime.
- Notice a time (`00:00:00`) is added automatically because it's now a datetime.
- This is called **type casting** (more below).

### 3.6 Formatting dates – `DATE_FORMAT`

```sql
SELECT
    date,
    DATE_FORMAT(date, "%W %M %e %Y") AS converted_date
FROM dim_date;
```

Result looks like `Saturday October 14 2023`.

- Pattern specifiers (`%W` weekday name, `%M` month name, `%e` day of month, `%Y` 4-digit year, …) come from the **official documentation** – you don't need to memorise them. Search the server's docs for "date format patterns" and pick what you need.
- In today's world there's no need to memorise every pattern; knowing *where to look* is the skill. (Every server uses different patterns anyway.)

---

## 4. Type casting

`CAST` converts a column from one data type to another (string → integer, integer → string, string → date …).

```sql
SELECT
    customer_key,
    CAST(customer_key AS CHAR(100))
FROM dim_customer;
```

### Why would you cast an integer to a string?

The most common reason is **joins**:

> To join table 1 and table 2, the **data types of the joining columns must match**. If `customer_key` is an integer in one table and a string in the other, the join won't work. You cast one side so both match.

You'll type-cast join columns very often.

### Gotchas from the demo

- In MySQL you cast to **`CHAR(n)`**, not `VARCHAR(n)` – using `VARCHAR` in `CAST` threw a syntax error.
- You can reverse it (string → `INT`) and even **nest** casts (`CAST(CAST(x AS CHAR) AS SIGNED)`), though a nested attempt in the demo didn't work as typed because the column was already an integer – always check the actual column type first (Workbench: expand the table → *Columns*).

---

## 5. String transformations

There are endless string functions. These are the major ones – your "bread and butter" – most used in **data cleaning** and **slicing and dicing** text.

```sql
SELECT
    *,
    CONCAT(first_name, ' ', last_name)         AS full_name,
    CONCAT_WS(' ', first_name, last_name, country),
    LENGTH(country)                            AS country_size,
    LOWER(city),
    SUBSTRING(email, 1, 6),
    REPLACE(email, '@', '%'),
    LEFT(country, 3),
    RIGHT(country, 3),
    REVERSE(country),
    REPEAT(first_name, 2)
FROM dim_customer;
```

| Function | What it does |
|----------|--------------|
| `CONCAT(a, b, …)` | Joins values into one string. For readable output you need a **separator** – add `' '` (space), `'-'`, `'_'` etc. between columns, like Excel's concat but easier. Gives a nice `full_name`. |
| `CONCAT_WS(sep, a, b, c …)` | "Concat **with separator**" – give the separator **once** and list all columns; no manual separators between each. Handy when you have many columns. |
| `LENGTH(col)` | Size (number of characters) of the value. |
| `LOWER(col)` / `UPPER(col)` | Standardise case. Data arrives in lower, upper or mixed case; you often need one standard. |
| `SUBSTRING(col, start, n)` | Extracts `n` characters starting at position `start` (starts at 1). `SUBSTRING(email, 1, 4)` = first 4 characters. |
| `REPLACE(col, old, new)` | Replaces characters – your **friend in data cleaning** for removing undesired/special characters. |
| `LEFT(col, n)` / `RIGHT(col, n)` | Take `n` characters from the left / right end. |
| `REVERSE(col)` | Reverses the string. |
| `REPEAT(col, n)` | Repeats the string `n` times. |

> **There is no `PROPER()` (title-case) function in MySQL** (nor in MS SQL). You'd build it with a combination of `UPPER`, `LOWER` and `SUBSTRING`. Not everything exists out of the box – you'll often tweak and explore.

---

## 6. Conditionals – `CASE WHEN` (SQL's "IF")

Similar to the **IF** condition in Excel. Used when you want to create a **new column whose value depends on conditions**.

### Business scenario

You work in retail. The manager says: *"Let's categorise products by price tag:"*

- price ≤ 100 → **affordable**
- price between 100 and 200 → **normal**
- price above 200 → **expensive** (add a fun marketing tagline)

```sql
SELECT
    *,
    CASE
        WHEN unit_price <= 100 THEN 'affordable'
        WHEN unit_price <= 200 THEN 'normal'
        ELSE 'expensive (but not for you!)'
    END AS price_category
FROM dim_product;
```

How to read it:
- `CASE` starts the block.
- Each `WHEN condition THEN value` is checked **top to bottom**; the first true one wins.
- `ELSE` handles everything that didn't match any condition (here: > 200, since the first two caught everything ≤ 200).
- **`END`** always closes the block. Give the new column an alias (`AS price_category`), otherwise the column name is ugly.

### Level-2 challenge

> "Apply these price tags **only for the clothing category**. For any other category, show 'Not for <category>' in that column."

```sql
SELECT
    *,
    CASE
        WHEN unit_price <= 100 AND category = 'clothing' THEN 'affordable'
        WHEN unit_price <= 200 AND category = 'clothing' THEN 'normal'
        WHEN unit_price > 200  AND category = 'clothing' THEN 'expensive (but not for you!)'
        ELSE CONCAT('Not for ', category)
    END AS price_category
FROM dim_product;
```

- Each `WHEN` now has **two conditions** (`AND`).
- `ELSE` returns a combination using `CONCAT` – you can return text, a column, or both.
- Output: clothing rows get the price tags; others show "Not for Home & Kitchen", "Not for Sports", etc.

> **Note:** the data stores the category as `Clothing` (capital C). The query still matches because MySQL's default string comparison is **case-insensitive**. Other servers/collations may be case-sensitive – use `LOWER(category) = 'clothing'` to be safe.

### Homework

Create **at least three** conditional requirements of your own. First behave like a *business manager* ("I want to see this/that…") without thinking about SQL; then switch roles and, as the *developer*, write the queries. This trains the requirement → query conversion that this course is built around.

---

## 7. Window functions – the "scary" topic made simple

> Window functions are considered the most hyped and most feared topic, and the most important for both interviews and real development. Stay serious (while having fun).

### 7.1 What are they?

**Window functions** are special functions that perform calculations **across a set of rows – *without collapsing* them into a single output row** (unlike aggregate functions).

- With `GROUP BY` + `SUM/AVG/MAX/MIN`, rows are **squeezed/collapsed**.
- With window functions, you get the same kind of result **row by row**, keeping *all* the rows.

They allow:
- **Ranking**
- **Running totals**
- **Moving averages**
- **Comparisons between rows** (previous/next row – LAG/LEAD in Part 4)

They are the bread and butter of financial organisations and of KPI calculations.

### 7.2 The motivation

Query: average unit price.

```sql
SELECT AVG(unit_price) FROM dim_product;   -- one row, e.g. ~495
```

New requirement: *"Show the same table, but with a new column showing the average price **in front of every row**."* If aggregation squeezes rows, how can you have the average beside each row? → **Window function.**

### 7.3 Syntax: `function() OVER (...)`

```sql
SELECT
    *,
    SUM(unit_price) OVER (ORDER BY launch_date)
FROM dim_product;
```

- `OVER(...)` is what makes it a window function.
- `ORDER BY` inside `OVER` defines the order in which rows are processed.

### 7.4 Running total (running sum)

With `ORDER BY unit_price` (and then, more meaningfully, `ORDER BY launch_date`), look at the new column: it **accumulates**:

- Row 1: 11.82
- Row 2: 11.82 + 12.15 = 23.97
- Row 3: 23.97 + next = 36.xx … and so on.

This is a **running sum / running total**. Ordering by date makes it meaningful: day 1 earned X, by day 2 the total is X + Y, etc. (571 on day 2 does *not* mean only 571 was earned on that date – it's cumulative.)

Swap `SUM` for `AVG` and you get a **running average (moving average)**.

### 7.5 Frames – controlling which rows are included

When you write a window function without defining a frame, SQL picks a **default frame**: from the first row **up to the current row**. You can state it explicitly:

```sql
SUM(unit_price) OVER (
    ORDER BY launch_date
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
```

- `ROWS BETWEEN … AND …` = the **frame** (the window of rows).
- `UNBOUNDED PRECEDING` = *all* previous rows (from the very start).
- `CURRENT ROW` = stop at the row you're on.
- Output is identical to the default (running total).

> **Technical footnote:** MySQL's real default is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. It behaves like the `ROWS` version except when several rows have equal values in the `ORDER BY` column (ties). For most practice it looks the same.

**Now answer the original requirement (same value on every row):** don't stop at the current row – keep going to the end:

```sql
SUM(unit_price) OVER (
    ORDER BY launch_date
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
```

- `UNBOUNDED FOLLOWING` = all rows after the current one.
- Now every row sees **the whole table's total**, so the same value is repeated on every row. With `AVG` you'd get the overall average beside each row.
- (A window function with an empty `OVER()` and no `ORDER BY` also covers the entire table.)

**Frame cheat-sheet**

| Frame | Meaning |
|-------|---------|
| `UNBOUNDED PRECEDING` → `CURRENT ROW` | Running total (default behaviour) |
| `UNBOUNDED PRECEDING` → `UNBOUNDED FOLLOWING` | Grand total on every row |

> Frame manipulation is a **pro-level** concept. If you understood it, you're doing well. It needs practice – and that's fine.

---

## 8. Ranking functions

Three very popular ranking functions: **`ROW_NUMBER`**, **`RANK`**, **`DENSE_RANK`**. They differ in how they treat **ties** (equal values).

### 8.1 The difference with a tiny example

Imagine `unit_price` values sorted: **90, 90, 100**.

| unit_price | ROW_NUMBER | RANK | DENSE_RANK |
|-----------|------------|------|------------|
| 90 | 1 | 1 | 1 |
| 90 | 2 | 1 | 1 |
| 100 | 3 | **3** | **2** |

- **`ROW_NUMBER`** – ignores ties; always gives a new, unique number (1, 2, 3 …) even for equal values.
- **`RANK`** – equal values get the **same rank**, but the next rank **skips** numbers (1, 1, **3**). It counts how many rows shared the rank before continuing.
- **`DENSE_RANK`** – equal values get the same rank and the next rank is the **very next number** (1, 1, **2**) – no gaps.

### 8.2 In code

```sql
SELECT
    unit_price,
    ROW_NUMBER() OVER (ORDER BY unit_price) AS 'row_number',
    RANK()       OVER (ORDER BY unit_price) AS 'rank',
    DENSE_RANK() OVER (ORDER BY unit_price) AS 'dense_rank'
FROM dim_product;
```

- Names like `rank` are reserved words, so alias with quotes.
- Scroll the output to a place where two products share the same price: you'll see `ROW_NUMBER` keep increasing (e.g., 455, 456), while `RANK` and `DENSE_RANK` repeat the same number for both rows. After the tie, `RANK` jumps ahead (skipping a number) but `DENSE_RANK` continues right after the previous one.

### 8.3 `PARTITION BY` – reset the counting per group

Add `PARTITION BY` **before** `ORDER BY` to restart the ranking for each group:

```sql
SELECT
    unit_price,
    category,
    ROW_NUMBER() OVER (PARTITION BY category ORDER BY unit_price) AS 'row_number',
    RANK()       OVER (PARTITION BY category ORDER BY unit_price) AS 'rank',
    DENSE_RANK() OVER (PARTITION BY category ORDER BY unit_price) AS 'dense_rank'
FROM dim_product;
```

- The ranking starts at 1 for the first category (e.g., *Books*), runs through all its products, then **resets to 1** when the category changes (e.g., *Clothing*).
- `PARTITION BY` is like `GROUP BY` for window functions – but **it doesn't collapse rows**; it only defines the groups inside which the calculation restarts.

> **Why this matters:** these are the building blocks for the interview scenarios in Part 4 – nth highest value, removing duplicates, and previous/next row comparisons.

---

## 9. Quick recap of Part 3

- **Numeric:** any formula on columns; `ROUND(col, n)`.
- **Dates:** `NOW()` (local) vs `UTC_*()` (standard, preferred in real work); `YEAR/MONTH/DAY/WEEKDAY/DAYNAME`; `ADDDATE/SUBDATE`; `DATEDIFF`; `DATE_FORMAT` with documented patterns. Date functions differ across servers – explore and debug.
- **`CAST(x AS type)`** – needed e.g. for matching data types in joins (MySQL: `CHAR`, not `VARCHAR`).
- **Strings:** `CONCAT`, `CONCAT_WS`, `LENGTH`, `LOWER/UPPER`, `SUBSTRING`, `REPLACE`, `LEFT/RIGHT`, `REVERSE`, `REPEAT`. No `PROPER` in MySQL.
- **`CASE WHEN … THEN … ELSE … END`** – conditional new columns; conditions are tested top to bottom.
- **Window functions** do aggregate-like work **without collapsing rows**: `function() OVER (PARTITION BY … ORDER BY … frame)`.
  - Running total = default frame; grand total on each row = `UNBOUNDED PRECEDING … UNBOUNDED FOLLOWING`.
  - `ROW_NUMBER` (always unique) vs `RANK` (ties share, then gaps) vs `DENSE_RANK` (ties share, no gaps).
  - `PARTITION BY` resets the counting per group.

### Scripts for this part (chapters 6, 7, 8)

```sql
-- ===== Chapter 6: TRANSFORMATIONS =====
-- Numeric
SELECT
    unit_price * 0.90 AS discounted_price,
    unit_price + 10 AS taxed_price,
    unit_price / 10 AS fractioned_price,
    ROUND(unit_price,1) AS rounded_price,
    unit_price * unit_price AS multiply_price
FROM dim_product;

-- Date 1
SELECT date, NOW() AS 'current_timestamp', UTC_DATE(), UTC_TIME(), UTC_TIMESTAMP()
FROM dim_date;

-- Date 2
SELECT
    date, YEAR(date), MONTH(date), DAY(date), WEEKDAY(date), DAYNAME(date),
    DATEDIFF(DATE(UTC_TIMESTAMP()), date) AS total_days,
    ADDDATE(date,2), SUBDATE(date,2),
    CAST('2025-01-01' AS DATETIME)
FROM dim_date;

-- Date 3
SELECT date, DATE_FORMAT(date, "%W %M %e %Y") AS converted_date
FROM dim_date;

-- Type casting
SELECT customer_key, CAST(customer_key AS CHAR(100))
FROM dim_customer;

-- String functions
SELECT
    *,
    CONCAT(first_name,' ',last_name) AS full_name,
    CONCAT_WS(' ',first_name,last_name,country),
    LENGTH(country) AS country_size,
    LOWER(city),
    SUBSTRING(email,1,6),
    REPLACE(email,'@','%'),
    LEFT(country,3),
    RIGHT(country,3),
    REVERSE(country),
    REPEAT(first_name,2)
FROM dim_customer;

-- ===== Chapter 7: CONDITIONALS =====
SELECT *,
    CASE
        WHEN unit_price <= 100 THEN 'affordable'
        WHEN unit_price <= 200 THEN 'normal'
        ELSE 'expensive (but not for you!)'
    END AS price_category
FROM dim_product;

SELECT *,
    CASE
        WHEN unit_price <= 100 AND category = 'clothing' THEN 'affordable'
        WHEN unit_price <= 200 AND category = 'clothing' THEN 'normal'
        WHEN unit_price > 200 AND category = 'clothing' THEN 'expensive (but not for you!)'
        ELSE CONCAT('Not for ',category)
    END AS price_category
FROM dim_product;

-- ===== Chapter 8: WINDOW FUNCTIONS =====
SELECT *, SUM(unit_price) OVER (ORDER BY launch_date)
FROM dim_product;

-- Frames
SELECT *, SUM(unit_price) OVER (ORDER BY launch_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM dim_product;

SELECT *, SUM(unit_price) OVER (ORDER BY launch_date ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM dim_product;

-- Ranking
SELECT
    unit_price,
    ROW_NUMBER() OVER (ORDER BY unit_price) AS 'row_number',
    RANK()       OVER (ORDER BY unit_price) AS 'rank',
    DENSE_RANK() OVER (ORDER BY unit_price) AS 'dense_rank'
FROM dim_product;

SELECT
    unit_price, category,
    ROW_NUMBER() OVER (PARTITION BY category ORDER BY unit_price) AS 'row_number',
    RANK()       OVER (PARTITION BY category ORDER BY unit_price) AS 'rank',
    DENSE_RANK() OVER (PARTITION BY category ORDER BY unit_price) AS 'dense_rank'
FROM dim_product;
```

---

*End of Part 3. Part 4 (subqueries, CTEs, real-time scenarios, views, stored procedures, functions, and what to learn next) is the final part.*
