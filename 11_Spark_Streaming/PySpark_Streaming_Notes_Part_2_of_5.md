# PySpark Structured Streaming — Revision Notes

## Part 2 of 5 — Databricks Free Edition Setup and Working with Complex JSON

> **Where we are:** Part 1 gave us the theory (unbounded table, state, output modes). Now we get hands-on. Before we can stream anything, we need a place to run Spark and a messy, realistic JSON dataset we know how to flatten. **Streaming code is just batch code plus a reader/writer change, so we first perfect the transformation logic in batch.**

---

## 1. Why Databricks Free Edition (and not a local install)

- We do **not** install Spark locally. Many laptops don't have enough RAM (8 GB is already tight), and nobody should stop learning because of hardware.
- **Databricks Free Edition** is brand new and **different from the old Community Edition**:
  - Community Edition was restricted: you couldn't use most of what the paid workspace offers, and it is being deprecated.
  - Free Edition lets you use nearly everything the paid workspace has: **Unity Catalog, Delta Live Tables, data ingestion**, etc.
  - **No card, no special authentication** — just a personal email (Gmail, Outlook, or create a new one).
- Do **not** confuse it with the **"Express setup"** option, which is pay-as-you-go. We use the pure free one.

**How to get it:** search "Databricks Free Edition" (the words *free edition*, not community edition) → open the announcement → *Try Databricks* → pick the **free** option (not Express setup) → sign up. Next time, use the **login** link on the same page.

> **Mac M4 note:** since compute runs in Databricks' cloud, nothing here depends on your laptop's ARM architecture.

### The data files

Three JSON files — `day1.json`, `day2.json`, `day3.json` — each is **one e-commerce order** with deliberately messy, hierarchical structure. Each file has the same six top-level fields:

| Field | Shape | Needs flattening? |
|---|---|---|
| `order_id` | string | No |
| `timestamp` | string | No |
| `customer` | **struct** (dictionary) containing `customer_id`, `name`, `email` and a nested **struct** `address` (`city`, `postal_code`, `country`) | Yes — dot notation |
| `items` | **array of structs** (`item_id`, `product_name`, `quantity`, `price`) | Yes — `explode` |
| `payment` | **struct** (`method`, `transaction_id`) | Yes — dot notation |
| `metadata` | **array of structs** (`key`, `value`) | Yes — `explode` |

Example (day 1) in words: order `ORD1001`, customer John Doe from Toronto, two items (Wireless Mouse ×2, USB-C Adapter ×1), a credit-card payment, metadata with campaign/channel key–value pairs. Day 2 has one item (Bluetooth Keyboard) and PayPal; day 3 has three items (headphones, laptop stand, HDMI cable ×2) and a debit card.

The aim: **build a structured table on top of this semi-structured, messy, nested data.**

> **Why JSON matters so much in data engineering:** APIs return JSON, AI tools work in JSON, and semi-structured data is the backbone of big data. There is **no general recipe** for JSON — every file has its own structure; unlike Parquet there is no schema stored in a footer. You must look at the file and design the pipeline. If you get comfortable with JSON, you have a real edge.

---

## 2. Tour of the workspace (just what we need)

We are *using* Spark through Databricks, not learning Databricks itself here. (Your existing Databricks knowledge applies directly; Free Edition just has fewer knobs.)

### 2.1 Catalog, schema, volume

1. **Catalog** — the place where schemas and tables are managed. Free Edition gives you **one default catalog called `workspace`**, which is all you need.
2. Inside the catalog there are two schemas by default (`default`, `information_schema`). **Create your own schema** → name used here: **`stream`**.
3. Inside a schema you can create tables, views, and **volumes**.
4. **Volume** = Databricks' way to work with **files** directly and govern them through Unity Catalog. For now **treat a volume as a normal folder (like a DBFS folder)** — root directory, nothing complex.
   - Create a **managed volume** (not external — we don't want data outside Databricks). Name used: **`streaming`**.
   - The volume name is the *root* folder; inside it you can create any hierarchy of sub-folders (you are not limited to one).
5. Inside the volume create a folder **`jsonsource`**, and upload **only `day1.json`** for now (we want to test the streaming query incrementally later).

**Path format for a volume** (memorise this):

```
/Volumes/<catalog>/<schema>/<volume>/<folder>
/Volumes/workspace/stream/streaming/jsonsource
```

You don't need to type it from memory: in the catalog explorer click the file/folder → **Copy path**.

> **Comparison:** ADF → you would point a dataset at a blob/ADLS path; Databricks volumes are the Unity-Catalog-governed equivalent of that folder path.

### 2.2 Workspace folder and notebook

- Create a workspace folder (e.g. *Apache Spark Streaming*) and inside it a notebook. Notebooks are the best interface for data engineers: write and run one cell at a time.
- The first notebook is later renamed to **stream tutorial**; a separate one is used for output modes.

### 2.3 Compute: serverless

- Click **Connect** → you get **serverless** compute (the most recent compute type from Databricks, and the only one in Free Edition).
- No VM management; it scales from zero as needed. (In the real world your organization is billed, not you.)
- **Startup behaviour:**
  - Serverless attaches in ~1–15 seconds, versus **all-purpose clusters which take ~2–3 minutes up to 10–15**.
  - **However**, the **first cell** you run on a freshly attached serverless compute can take **3–4 minutes** in Free Edition (everyone is using it, and it is new). Don't panic — later cells are fast.
  - Compute **shuts off after only a couple of minutes of inactivity**. When that happens, variables like `df` vanish and you get *"df is not defined"*. Fix: **just re-run the earlier cells** (imports, schema, DataFrame definitions).

> **Gotcha (you will hit this):** *"name 'df' is not defined"* or *"explode_outer is not defined"* after a break = the session was restarted. Re-run from the top (Run all).

---

## 3. Golden rule: start JSON work in batch

> **Always begin with batch processing while developing, even if the final pipeline is streaming.**

Why: you must *see the data and the schema* to know how to process it. If you aren't familiar with the data you cannot process it. Once batch code works, convert it to streaming. (In production you don't do this; it is purely a development workflow.)

---

## 4. Reading the JSON in batch

```python
df = (spark.read.format("json")
        .option("inferSchema", True)      # let Spark figure out the schema (batch only!)
        .option("multiLine", True)        # our JSON is multi-line, not single-line
        .load("/Volumes/workspace/stream/streaming/jsonsource"))

display(df)
```

Key points:

- **`inferSchema = True`** – in batch, the easy way. Otherwise you'd have to define the whole JSON schema manually (slow). *(We will see that streaming can't do this the same way — Part 3.)*
- **`multiLine = True`** – by default Spark treats each **line** of a JSON file as one JSON record. Our files are pretty-printed across many lines, so we must say it is multi-line. (This option is also needed in the streaming version.)
- The path points to the **folder** — Spark reads all the files in it.

### Inspecting the schema

```python
df.printSchema()
```

This is the best way to interpret a JSON structure. You'll see the tree:

```
root
 |-- customer: struct
 |    |-- address: struct
 |    |    |-- city, country, postal_code
 |    |-- customer_id, email, name
 |-- items: array
 |    |-- element: struct (item_id, price, product_name, quantity)
 |-- metadata: array
 |    |-- element: struct (key, value)
 |-- order_id, payment: struct (method, transaction_id), timestamp
```

### A practical trick: look at the raw JSON visually

A personal workflow: open the JSON file in the volume, copy a sample, paste it into any **online JSON formatter**, and expand the tree. This makes it very easy to see which fields are plain, which are dictionaries, which are arrays. Then write the code accordingly.

### Classification of the six columns

- **Plain (easy):** `order_id`, `timestamp` → just `select`.
- **Messy (need flattening):** `customer` (nested struct), `items` (array), `payment` (struct), `metadata` (array).

---

## 5. Flattening a struct (dictionary) column

A **struct/dictionary** is just key–value pairs. Selecting the whole column gives you the whole dictionary; selecting a *key* inside it uses **dot notation**.

```python
df.select("customer")                 # whole dictionary
df.select("customer.customer_id")     # one key inside it
df.select("customer.address")         # another dictionary (nested)
df.select("customer.address.city")    # go deeper: keep adding dots
```

> **Rule:** use `.` to go as deep as you need, no matter how many levels, **as long as every level is a dictionary (struct) and not an array.**

Flattening `customer` fully:

```python
df.select(
    "order_id", "timestamp",
    "customer.customer_id",
    "customer.name",
    "customer.email",
    "customer.address.city",
    "customer.address.postal_code",
    "customer.address.country"
).display()
```

The resulting columns are named by the last key (`customer_id`, `name`, `email`, `city`, `postal_code`, `country`). Done — this column was the easiest because there were no arrays.

The `payment` column works the same way: `payment.method`, `payment.transaction_id`.

---

## 6. Arrays: `explode` and `explode_outer`

### 6.1 What an array column looks like

`items` is an **array**, i.e. a **list**. In one row it is one list; each element of the list is (in our case) a dictionary:

```
items (one row):  [ {item_id, product_name, quantity, price},   ← dictionary 1
                    {item_id, product_name, quantity, price} ]  ← dictionary 2
```

The list could hold anything — numbers `[1,2,3]`, strings `["a","b"]`, or structs as here. **You can't use dot notation to reach into a list directly; first you must explode it.**

### 6.2 What explode does

> **Explode converts every element of the list into its own row.**

Before: 1 row with a list of 2 dictionaries. After: 2 rows, each with one dictionary (other columns repeated).

### 6.3 `explode` vs `explode_outer` (important, often asked)

| | `explode` | `explode_outer` |
|---|---|---|
| Null / empty array | **Drops the row** | **Keeps the row** (produces null) |
| Risk | Silent data loss | Safe |

JSON is semi-structured, so a column may be missing or null in some records. You don't want to lose an entire order just because one array was empty.

> **Practical rule: in real projects, prefer `explode_outer`.** Few people know the difference; use it by default so a null never silently drops a row.

### 6.4 Exploding `items`

```python
from pyspark.sql.functions import *
from pyspark.sql.types import *

df = df.withColumn("items", explode_outer("items"))
```

- `withColumn` is the transformation used to modify an existing column or create a new one. Here we modify `items` in place (same name), so no `alias` is needed.
- After this, each dictionary sits in its own row. Now `items` is a **struct**, so dot notation works:

```python
df = df.select(
    "items.item_id", "items.price", "items.product_name", "items.quantity",
    "order_id", "timestamp", "customer_id", "name", "email",
    "city", "country", "postal_code", "payment", "metadata"
)
```

#### Gotcha from the live debugging (very common!)

While building this, repeated errors like *"column `items.price` cannot be resolved"* appeared. Causes and lessons:

1. **After you flatten columns, the old nested names no longer exist.** After flattening `customer`, the DataFrame has `city`, not `customer.address.city`. When you later select, use the **new, flat names** (`city`, `customer_id`, …). Remove the old dotted names.
2. **Cells run out of order** (or edited but not re-run/saved) leave `df` in an unexpected state. If the errors look impossible, **rebuild `df` from the read cell** and run the cells top-to-bottom.
3. Errors are normal — "errors make you a pro".

### 6.5 Flattening `payment` and `metadata`

`payment` is a dictionary → dot notation. `metadata` is another array of `{key, value}` dictionaries → explode, then dot notation:

```python
df = df.withColumn("metadata", explode_outer("metadata"))
df = df.select("*", "metadata.key", "metadata.value").drop("metadata")
```

Notes:
- `"*"` keeps all other columns; we add `key` and `value`, then **drop** the leftover struct column `metadata` because it's already flattened.
- **Why do you see duplicate-looking rows?** Because an order with 2 items and 2 metadata entries produces 2 × 2 = 4 rows. These are **not duplicates** — they come from the two array explosions (each item row gets repeated for each metadata key such as `campaign` and `channel`). In the output you see e.g. keys `campaign`/`channel` with values like *back to school*/*email*. This is a property of the data, not a bug.
- If you explode the same column twice, or re-run cells out of order, you may get odd results — re-run everything top to bottom ("Run all").

### 6.6 Final consolidated batch code

```python
# BATCH version (development)
df = (spark.read.format("json")
        .option("inferSchema", True)
        .option("multiLine", True)
        .load("/Volumes/workspace/stream/streaming/jsonsource"))

df = df.select("items", "order_id", "timestamp",
               "customer.customer_id", "customer.name", "customer.email",
               "customer.address.city", "customer.address.country",
               "customer.address.postal_code",
               "payment", "metadata")

df = df.withColumn("items", explode_outer("items"))

df = df.select("items.item_id", "items.price", "items.product_name", "items.quantity",
               "order_id", "timestamp", "customer_id", "name", "email",
               "city", "country", "postal_code",
               "payment.method", "payment.transaction_id", "metadata")

df = df.withColumn("metadata", explode_outer("metadata"))
df = df.select("*", "metadata.key", "metadata.value").drop("metadata")
```

**Final columns:** `item_id, price, product_name, quantity, order_id, timestamp, customer_id, name, email, city, country, postal_code, method, transaction_id, key, value`.

---

## 7. Cheat-sheet: JSON flattening rules

| Situation | Tool |
|---|---|
| Struct / dictionary column | Dot notation: `col.key`, `col.a.b.c` |
| Array column | `explode_outer(col)` → then dot notation if elements are structs |
| Keep all other columns while adding new ones | `select("*", "col.key")` |
| Remove the original nested column afterwards | `.drop("col")` |
| Don't want to lose rows with nulls/empty arrays | `explode_outer`, not `explode` |
| Need to see structure | `df.printSchema()` |
| Don't know the shape yet | Develop in **batch** first |

> **Comparison with what you know:** in ADF Mapping Data Flow the same job is done with the *Flatten* transformation (unroll by array) and with column pickers for nested structs; in Databricks SQL you'd use `LATERAL VIEW explode(...)`. PySpark's `explode_outer` ≈ ADF flatten with "unroll root" that doesn't drop empty arrays.

---

## 8. Quick revision box (Part 2)

- Free Edition ≠ Community Edition: full Unity Catalog, serverless only, no card needed.
- Path: `/Volumes/<catalog>/<schema>/<volume>/<folder>`; catalog `workspace`, schema `stream`, volume `streaming`.
- Serverless: fast to attach, first cell slow (3–4 min), auto-stops quickly → re-run earlier cells when you see "not defined".
- Develop JSON logic in **batch**, then convert.
- Read JSON: `format("json")`, `multiLine=True`; `inferSchema` fine in batch.
- Struct → dot notation. Array → `explode_outer`. Row multiplication after exploding is expected.
- After flattening, refer to the **new** column names.

## 9. Interview / client questions

**Q1. How do you flatten a nested JSON with both dictionaries and arrays in PySpark?**
Use dot notation for struct fields (any depth), and `explode`/`explode_outer` for array columns to turn each element into a row; then select the struct fields of the exploded element. Drop the leftover nested column.

**Q2. `explode` vs `explode_outer`?**
`explode` drops rows where the array is null/empty; `explode_outer` keeps them with null values. For semi-structured data, `explode_outer` avoids silent data loss.

**Q3. Why develop with batch first for a streaming job?**
You need to see actual data and schema to design transformations; batch lets you `display`/`printSchema` interactively. Transformations are identical in streaming, so you just swap the reader/writer afterwards.

---

*Next: Part 3 — convert this to a streaming query: schema definition, `readStream`/`writeStream`, checkpoint (idempotency and internals), triggers, and archiving.*
