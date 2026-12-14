# SQL Bootcamp – Revision Notes

## Part 1: Foundations, Environment Setup, DDL, Constraints and Keys

> **What this part covers:** why this course exists → what a database is → what SQL is and why we need it → installing MySQL + Workbench → DDL commands (CREATE / ALTER / DROP / TRUNCATE) → constraints → all the keys (unique, primary, foreign, candidate, composite, surrogate/natural).
>
> **Coming next:** Part 2 (SELECT, WHERE, LIKE, ORDER BY, GROUP BY/HAVING, execution flow, JOINS, UNION, DML), Part 3 (transformations, CASE, window functions), Part 4 (subqueries, CTEs, real-time scenarios, views, stored procedures, functions, what to learn next).

---

## 0. Why this course is different (the big picture)

Think of this as the "why" before the "how".

**Three reasons to learn SQL this way:**

1. **It covers every area of SQL that matters for a data engineer.** SQL is used by many roles (web developers, app developers, software engineers, analysts, scientists, engineers), and everyone uses it differently. A data engineer needs to look at SQL from a different angle: some topics deserve more focus, some less.
2. **You learn to convert business requirements into SQL.** Stakeholders (business managers, business analysts) will never say *"apply a WHERE clause and a GROUP BY here."* They will say something like:
   > "Find the sales that happened in October over the past 3 years and show me the moving average."
   
   *Your* job is to break that sentence into pieces: *what is my condition? what is my data? what is the grouping? what is the calculation?* — and then assemble the SQL. That skill (requirement → query) is what most tutorials skip, and it is what this course keeps practising.
3. **You tackle real-time scenarios** – the bread and butter of data-engineering interviews and day-to-day work.

**You are a data professional, not a DBA.** A database administrator creates and maintains databases. You *consume* them and serve stakeholders. So: DDL is mostly "somebody else's job / your source", while **DQL and DML (querying and manipulating data) are your main focus**. Still, you must *know* DDL, because it is the backbone of everything.

**Topics the full course covers:** database basics, MySQL Workbench setup, DDL, DML, DQL, joins, aggregations, window functions, ranking functions, LAG/LEAD, views, stored procedures, custom functions, interview questions, real-time scenarios — organised in ~14 chapters (a SQL script per chapter + slides as notes).

**How to use the material:** each chapter script works like a cheat sheet. The slides are the theory notes. The source-setup script builds the practice database.

> **Learning attitude (stated repeatedly):** you don't need to be a genius, just be curious and ask questions. SQL is a never-ending subject — nobody knows all of it. The right attitude is "I love working with SQL", not "I have mastered SQL".

---

## 1. What is a database?

**A database is an organised (structured) collection of data stored electronically.**

Easiest mental model: **an Excel file with superpowers** – tables, rows and columns, but with far more power and efficiency.

### Why not just use Excel? (The story that justifies databases)

- A class teacher storing 100–200 students' marks (roll number, name, marks) → Excel is fine.
- All classes 1–12 of a school (a few thousand students) → still manageable.
- All students of a city (say 100k+), or 1 million+ students in a country → you *can* store it in Excel, but it becomes a mess.

And remember: so far we only talked about **storing**. We never talked about **retrieving**.

- Pressing `Ctrl + F` to find one student is *not* what real work looks like. You need to **talk to the data** – ask questions, filter, aggregate.
- To talk to data you need **a language**. (Just like I use English to talk to you.) That language is **SQL**.
- Also, **updating** is painful in Excel at scale. Example: a student's last name changes after marriage – changing it safely across millions of records is a mess.

So we use a database that looks like Excel but gives powerful features such as **indexing, primary keys, NULL handling, constraints** (all explained later).

> **One-line summary:** a database is the repository where you put your data in a structured format.

---

## 2. What is SQL?

**SQL = Structured Query Language.** It is the language used to talk to data stored in a structured format. It helps us **store, retrieve and manipulate** data effectively.

- Example: the last-name change → one simple `UPDATE`.
- Example: fetch records for a specific criterion → one `SELECT … WHERE …`.
- It is highly performant.
- It reads very much like English (you'll see this in the syntax).
- It is the backbone of every data role (engineer, analyst, scientist). With AI, it became even more important, because the data that needs to be persisted for better search results (even vector databases) ultimately lives in databases.

### Why do we need SQL?

If you and I both understand English, English is our common language. **SQL is the common language that both you and the database understand.** It is the bridge between humans and data.

> SQL isn't "a language you're bilingual in" like English — but it *is* a technical language, just like Python. Knowing Python + SQL + more = being "bilingual" in the technical domain.

---

## 3. Setting up the environment

We use **MySQL** because:
- It is **open source** and the most popular SQL server (Microsoft SQL Server is also popular, but when *learning*, MySQL is a great start).
- Easy to set up, nice UI, and relevant in the world of AI too.

### 3.1 Two things you always need

| Part | Role |
|------|------|
| **SQL Server (back end)** | Where the databases actually live. You communicate *to* it. |
| **SQL Workbench (front end)** | The UI where you write queries, browse tables/columns, view results. |

### 3.2 Installation steps (Windows installer flow)

1. Search **"download MySQL"** → open **MySQL Community Downloads**.
2. Download the **MySQL Installer for Windows** (choose the **second, larger option**, which contains all components) → "No thanks, just start my download".
3. Open the installer. If it offers an upgrade, accept.
4. In the catalog, use **Add** and select:
   - **MySQL Server 8.0** (the back end) – move it to the right (the "to install" list).
   - Under *Applications*: **MySQL Workbench** (the front end).
   - **Samples and Examples** (important – gives you ready tables to practise on).
   - You **don't** need Shell or Router.
5. Click **Next → Execute**. The installer downloads/installs Server, Workbench, then samples.
6. Configuration screens: keep defaults (don't touch anything). Use the *recommended* option (strong password).
7. **Root password:**
   - First-time install → you will get a window to *create* a root password. **Remember it!**
   - If you installed MySQL before, it may ask for the *current* root password (old config remains on the machine) – then type the old one.
8. "Start MySQL Server at system startup" → fine to say yes.
9. Click **Execute** to apply configuration → **Finish**.
10. Configure *Samples and Examples* (enter your password → Check → Next → Execute → Finish).
11. Choose "Start MySQL Workbench after setup" → **Finish**.

### 3.3 First look at MySQL Workbench

- The home page shows **connections**. You can add more using the **+** button (host, port, etc.). The Workbench is just a UI – it can connect to many back ends.
- The local server connection uses **host name** (localhost) and **port 3306** (same in almost all cases). Click it, enter your password.
- On the left you'll see **schemas**. In MySQL, **schema = database** (just a different name; different SQL servers use different terminology – some say schema, some say database, some use both).
- With a fresh install you'll see system schemas plus **Sakila** (a sample database). Expand *Sakila → Tables* to see sample tables. (The course doesn't depend on Sakila; we create our own database later so that everybody has the same data.)
- To test the connection, run any test query.

### 3.4 Workbench UI tour

| Part | What it does |
|------|--------------|
| **Query tab / canvas** | The main area where you write queries (create table, select, etc.). |
| **Execute (lightning) button** | Runs the query/script. |
| **Save button** | Save your query files. Tip: save per chapter (chapter-1, chapter-2 …) for future revision – they act as notes. |
| **Limit to N rows** (dropdown) | By default you can limit the result to e.g. 100 rows. Good practice – saves compute resources and keeps the screen light. |
| **Result grid / output panel** | Shows the output of your query. You can close side panels to get a bigger screen. |
| **Zoom** | `Ctrl` + mouse scroll to zoom in/out in the editor. |

### 3.5 Bonus: command-line (CLI) access

Not required here, but good to know: the server is installed under `Program Files → MySQL → MySQL Server → bin`. Inside `bin` is the executable (`.exe`) – the engine. Open a command prompt there and you can run queries from the CLI. The Workbench UI is connected to the same server, which listens on port 3306.

---

## 4. DDL – Data Definition Language

### 4.1 The big categories of SQL commands

Strictly three groups:

1. **DDL** – Data Definition Language
2. **DML** – Data Manipulation Language
3. **DQL** – Data Query Language

In day-to-day talk people mention only DDL and DML and quietly count **DQL (SELECT)** inside DML. That is technically not exact, but common.

### 4.2 What is DDL?

**DDL = Data Definition Language** – SQL commands used to **define, modify or delete the *structure*** of the database and database objects (tables, indexes, schemas).

> **Key word: structure.** DDL changes the *blueprint*, not the data inside.

Examples of "blueprint" decisions:
- "I want a table with 10 columns" → DDL
- "3 string columns, 5 integer columns, 2 datetime columns" → DDL

**Common DDL commands:** `CREATE`, `ALTER`, `DROP`, `TRUNCATE`.

As a data engineer you rarely use DDL (mostly `CREATE`), but awareness matters.

> **Simple formula to remember:**
> - **DDL → changes the structure**
> - **DML → changes the data**

### 4.3 CREATE DATABASE

```sql
-- Create Database
CREATE DATABASE sales;
```

- `CREATE` + `DATABASE` + name + `;` (semicolon ends the statement). It reads like English: "create database sales".
- Click **Refresh** in the schema panel to see the new database.
- **Comments** in SQL start with a double hyphen: `-- this is a comment`.

**Running only part of a script:** if you click *Execute* it runs the whole file, which would fail for statements already executed (e.g., database already exists). To run only a section, **select it with the mouse and click Execute** – only the selection runs.

### 4.4 Telling SQL which database to use

If you try `CREATE TABLE stores;` straight away it fails – SQL doesn't know *which database* the table belongs to. Two ways:

1. **`USE sales;`** written in the script.
2. **Double-click the schema** in the left panel – its name becomes **bold**, meaning it is now the *default selected database* for your queries. (Better than writing `USE` again and again.)

### 4.5 CREATE TABLE

A table needs **columns** (like Excel columns). Also, unlike Excel, every column needs a **data type** (the kind of values it can hold). SQL then validates inserts for you: if `store_id` is `INT` and you try to insert text, it fails.

```sql
-- Create Table
CREATE TABLE stores
(
    store_id INT,
    store_name VARCHAR(200)
);
```

(Without any column list you get an error: *a table must have at least one column*.)

**Refresh → Tables → expand dropdown → Columns** to see the two columns.

**CHAR vs VARCHAR**
- `CHAR(200)` – fixed size: reserves memory for all 200 characters.
- `VARCHAR(200)` – flexible: if the store name is only 10–20 characters, it doesn't lock memory for 200. 200 is the *maximum*; going beyond throws an error. You can set higher limits (e.g., 2000).

### 4.6 INSERT (a DML command we use early)

In Excel you type values straight into cells. In SQL there is a specific syntax:

```sql
INSERT INTO stores
VALUES
(1, 'store_xyz'),
(2, 'store_abc');
```

- Values go **in the order of the table's columns**, so 1 → `store_id`, `'store_xyz'` → `store_name`.
- If the count doesn't match, you'll get: *column count doesn't match value count in row 1*.
- **Selective insert** – name only the columns you want to fill:

```sql
-- Insert Some Records
INSERT INTO stores(store_id)
VALUES
(3);
```

  This works; `store_name` becomes **NULL** (no value). It's allowed *only because we haven't defined any constraints*.

---

## 5. Constraints

**Constraints are the fancy name for *rules*.** Constraints in SQL are rules applied to table columns to enforce **data integrity and accuracy** – they ensure data entered is valid, consistent and follows the rules you define.

**Why needed?** You won't be the only one inserting data, and even you make mistakes. Choosing `INT` or `VARCHAR` is a basic rule (data type), but constraints go much further.

Examples of rules:
- "`store_id` should never repeat." → **UNIQUE**
- "`store_name` must never be NULL; there must always be data." → **NOT NULL**

### The popular constraints

| Constraint | Meaning |
|-----------|---------|
| **NOT NULL** | Column can never be empty/NULL. |
| **UNIQUE** | All values in the column must be unique (no duplicates). |
| **PRIMARY KEY** | Combination of NOT NULL + UNIQUE (explained in the Keys section). |
| **CHECK** | A custom rule. Example: `age` must be greater than some value (e.g., 18). |
| **DEFAULT** | Gives the column a default value when none is supplied (e.g., default store name `'store_xyz'`, default id `0`). |

### Demo: constraints in action

First prove the problem – with no constraints, nulls and duplicates both go through (the `stores` table accepts `(3, NULL)` and could accept the same id twice).

Now create a table *with* constraints:

```sql
-- Create Table
CREATE TABLE stores_new
(
    store_id INT UNIQUE,
    store_name VARCHAR(200) NOT NULL
);

-- Insert Some Data
INSERT INTO stores_new
VALUES
(1,"store_xyz");
```

- Inserting only `store_id` (leaving `store_name` empty) now **fails** with *field store_name doesn't have a default value* – because we said "not null" and a null is being inserted.
- Inserting a duplicate `store_id` also fails because of `UNIQUE`.
- A normal row such as `(1, 'store_xyz')` works.

> **Level of knowledge needed:** only a high-level understanding. DBAs usually define these. But as a data engineer you are a *consumer* of the database. When a pipeline fails with something like "duplicates found" or some error code, you must understand the concept to troubleshoot. When you build a data warehouse you'll also use constraints (not heavily, but sometimes). That's why "SQL is the backbone of every data role".

---

## 6. DROP vs TRUNCATE (and ALTER)

These two are very similar and often confused.

| | **DROP TABLE** | **TRUNCATE TABLE** |
|--|----------------|--------------------|
| What goes | The **whole table** – data **and** structure (the DDL) | Only the **data** inside the table |
| What stays | Nothing – the table doesn't exist any more | Table, column names, structure (you can insert again) |

```sql
DROP TABLE stores_new;       -- table vanishes from the schema
TRUNCATE TABLE stores;       -- table remains, 0 rows
```

After `TRUNCATE`, the output says "0 rows affected" and the table is still listed with its columns.

### ALTER – change the structure (not the data)

Remember the formula: DDL = structure. `ALTER` is used when you want to **change the structure of an object**.

Scenario: you created `stores_new` and inserted a row, then realise you forgot a column. You **can't** just type a new column name into an insert – you must `ALTER`.

```sql
-- Add a column
ALTER TABLE stores_new
ADD COLUMN store_city VARCHAR(100);

-- Rename a column
ALTER TABLE stores_new
RENAME COLUMN store_city TO store_location;
```

- Refresh and expand columns to see the new column / new name.
- Similarly you can **drop a column** (`ALTER TABLE … DROP COLUMN …`).
- It works for the structure of any object, not only tables.

That's the end of DDL: **CREATE, ALTER, DROP, TRUNCATE**.

---

## 7. Keys in SQL

Keys are very important – and they are common interview questions. You don't have to *master* every key, but you must *know* all of them.

> **Tip:** draw these small tables by hand while learning. You'll remember them far better than if you just read.

### 7.1 Unique key

> *Unique means unique.*

A column (or combination of columns) where **all values are unique**. 

Example table `products`:

| id | name | price | category |
|----|------|-------|----------|
| 1 | aa | 10 | x |
| 2 | bb | 10 | y |
| 3 | cc | 20 | x |

- `id` – all unique ✔ → unique key
- `name` – all unique ✔ → unique key
- `price` – duplicates (10, 10) ✘
- `category` – duplicates ✘

So a table can have **multiple unique keys** (here: `id` and `name`).

**NULL rule:** a unique key can have a NULL. If one row has `name = NULL`, the column is still treated as unique (NULL is "unique" in this context). The slide says: *can have one NULL (in most databases) per column.*

> **Gotcha worth remembering:** the "one NULL only" rule is how some databases (e.g., SQL Server) behave. In MySQL, a UNIQUE column actually allows several NULLs. Always test on your own server.

### 7.2 Primary key

> **Primary key is the "pro version" of unique key.**

Definition: **the key that can uniquely identify a record.** Extra rules:

1. **Cannot contain NULL** (this is *the* difference from a unique key).
2. **Only ONE primary key per table** (unique keys can be many).

Example: same table with a NULL in the `name` column:

| id | name | price | category |
|----|------|-------|----------|
| 1 | A | 10 | y |
| 2 | B | 10 | y |
| 3 | C | 20 | y |
| 4 | NULL | 10 | y |

- `id` → primary key ✔ (unique, no nulls)
- `name` → still a *unique key*, but **not** a primary key because it contains NULL.

> **Interview question, almost guaranteed:** *What is the difference between a unique key and a primary key?* → Primary key = unique + not null, and only one per table. Unique key can allow NULL and a table can have several.
>
> (If you're asked "What is a primary key?" in an interview – just answer confidently and calmly; the interviewer already knows, they're checking your clarity.)

### 7.3 Foreign key

"Foreign" = somewhere outside. A foreign key is a column that is **also the primary key of a *different* table**.

Example:

**products** (primary key = `id`)

| id | name | price | category_id |
|----|------|-------|-------------|
| 1 | AA | 10 | Z |
| 2 | BB | 20 | Z |
| 3 | CC | … | Z |

**category** (primary key = `category_id`)

| category_id | category_name | category_group |
|-------------|---------------|----------------|
| X | food | grocery |
| Y | shoes | merchandise |
| Z | clothes | merchandise |

In the `products` table, **`category_id` is a foreign key** because:
1. It is the **primary key of another table** (category), **and**
2. It is the **joining condition** between the two tables – so you can connect them (`Z` in products → "clothes" in category).

> **Smart interview move:** if somebody asks "What is a foreign key?" or "which is the foreign key?", ask back: **"In which table's context?"** A column is only foreign *with respect to a particular table*. In the `category` table there is no foreign key at all, because none of its columns is another table's primary key.

Slide summary: *creates a link between two tables; ensures that values in a column exist in another table's primary key.*

In a table definition this looks like (example from the practice schema, used later):

```sql
FOREIGN KEY (product_key) REFERENCES dim_product(product_key)
```

### 7.4 Candidate key

**Candidate keys = all columns (or sets of columns) that are candidates to become the primary key** – i.e., any column that can uniquely identify a record.

Example `customers` table:

| customer_id | name | email | phone | gender |
|-------------|------|-------|-------|--------|
| 1 | Rahul | … | … | M |
| 2 | Priya | … | … | F |
| 3 | … | … | … | … |

- `customer_id` – unique ✔
- `name` – can repeat (two Rahuls, two Priyas) ✘
- `email` – unique ✔
- `phone` – unique ✔
- `gender` – clearly repeats ✘

→ **3 candidate keys:** `customer_id`, `email`, `phone`.

Think of an interview: several candidates, but only one gets selected. We must pick **one primary key per table**. You may pick `customer_id`; someone else may pick `email`. No pick is "wrong".

> **Remember:** *The primary key is chosen from the candidate keys.*

### 7.5 Composite key

Real-world problem: a table where **no single column is unique**.

`orders` table:

| order_id | product_id | amount | size | delivery_location |
|----------|------------|--------|------|-------------------|
| 1 | 101 | 1000 | XL | California |
| 1 | 201 | 2000 | S | Bangalore |
| 2 | 101 | 1000 | XL | Tamil Nadu |

- One order can contain multiple products (e.g., an iPhone *and* AirPods), so `order_id` repeats.
- `product_id` repeats (many people buy the same phone).
- `location` could repeat later.

Every table should have a primary key. Here the answer is **`(order_id, product_id)` together**:
- (1, 101), (1, 201), (2, 101) → every *combination* is unique.

> **When two or more columns are combined to form the primary key, it is called a composite key.**

### 7.6 Natural key vs Surrogate key (very relevant in data engineering)

Take an Amazon-style orders table:

| order_id | order_name | price | size | cancellation_flag |
|----------|-----------|-------|------|-------------------|
| (long business order id) | iPhone | 2100 | small | No |
| (long business order id) | Samsung | … | … | No |
| (long business order id) | headset | 200 | x-small | Yes |

- `order_id` here is a **natural key** (also called a **business key**): it has a *natural business meaning*. It is not an officially separate "type of key" in the standard sense, but the term is widely used as jargon.
- Problem: natural keys are often **very long**, inefficient for joins, updates and upserts.

**Solution → surrogate key:** an **artificial key**, with *no business meaning*, usually an **auto-increment number** (1, 2, 3 …) that is incremented for every new row. It replaces the long natural key for joins/updates and is easy to manage.

> Slide definition: *An artificial key, usually an auto-increment number, used when natural keys are inconvenient or too long.*

This is heavily used on the data-engineering/data-warehouse side (you'll see `*_key` columns such as `customer_key`, `product_key` in the practice database).

### 7.7 Keys at a glance

| Key | Unique? | NULL allowed? | How many per table? | One-liner |
|-----|---------|---------------|---------------------|-----------|
| Unique key | Yes | Yes (see gotcha) | Many | Column with only unique values |
| Primary key | Yes | **No** | **One** | Uniquely identifies a record |
| Foreign key | – | – | Many | Primary key of *another* table, used to join |
| Candidate key | Yes | – | Many | Any column that *could* be the primary key |
| Composite key | Yes (as a combo) | No | One (it *is* the PK) | PK made from 2+ columns |
| Surrogate key | Yes | No | Usually one | Artificial, auto-increment, no business meaning |
| Natural/business key | Yes | – | – | Key with real business meaning (e.g., order id) |

> **Interview reminder:** you'll definitely face complex SQL queries (coming in later parts), but you'll *also* get plain "what is …key?" questions. Master these.

---

## 8. Quick recap of Part 1

- **Database** = structured, electronic collection of data; Excel with superpowers (indexes, constraints, keys …).
- **SQL** = language to store, retrieve and manipulate data in a database; the bridge between humans and data.
- **MySQL Server = back end**, **MySQL Workbench = front end**; schema = database in MySQL; default port 3306.
- **DDL** = structure (CREATE, ALTER, DROP, TRUNCATE). **DML** = data (INSERT, UPDATE, DELETE). **DQL** = SELECT.
- **DROP** removes table + data; **TRUNCATE** removes only the data; **ALTER** changes the structure.
- **Constraints** = rules: NOT NULL, UNIQUE, PRIMARY KEY, CHECK, DEFAULT.
- **Keys:** unique, primary, foreign, candidate, composite, natural (business) vs surrogate.
- Mindset: the real skill is converting a business requirement into SQL pieces – that is what the next parts practise.

### Script for this part (from the chapter-1 script)

```sql
-- Create Database
CREATE DATABASE sales;

-- Create Table
CREATE TABLE stores
(
    store_id INT,
    store_name VARCHAR(200)
);

-- Insert Some Records
INSERT INTO stores(store_id)
VALUES
(3);

-- Create Table
CREATE TABLE stores_new
(
    store_id INT UNIQUE,
    store_name VARCHAR(200) NOT NULL
);

-- Insert Some Data
INSERT INTO stores_new
VALUES
(1,"store_xyz");

-- ALTER COMMAND
ALTER TABLE stores_new
RENAME COLUMN store_city to store_location;
```

---

*End of Part 1. Ready for Part 2 whenever you are.*
