# Databricks notebook source
# MAGIC %md
# MAGIC # D10 — Data Modeling, Sharing & Federation: Exercises + Exam Prep
# MAGIC
# MAGIC **Covers:** D10.1 (Dimensional Modeling & SCD), D10.2 (Delta Sharing), D10.3 (Lakehouse Federation, External Tables, Marketplace)
# MAGIC
# MAGIC **Tag legend:**
# MAGIC
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | 🟢 `RUNNABLE - LOCAL OR DATABRICKS` | Pure Python/PySpark, runs identically here and in a Databricks notebook |
# MAGIC | 🟡 `LOCAL-SPECIFIC / NETWORK-DEPENDENT` | Runs locally, but needs something environment-specific (internet access, a local DB, an optional package) — noted per cell |
# MAGIC | 🔵 `MANUAL / REFERENCE SQL (not notebook-runnable)` | SQL/DDL that belongs against a real Unity Catalog metastore — shown as a reference/fill-in string, not executed here |
# MAGIC | 🔴 `FREE EDITION NOTE` | Free Edition behaves differently here |
# MAGIC | 🟣 `PAID / FULL-WORKSPACE CONCEPT ONLY` | Cannot be practiced hands-on on Free Edition — shown as MCQ instead of runnable code |
# MAGIC
# MAGIC Part A = 12 modeling/sharing/federation exercises (practice target). Part B = 10 exam questions.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Dataset
# MAGIC
# MAGIC A small "online retail" business process, used across Part A and Part B.
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC

# COMMAND ----------

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType, DateType

spark = SparkSession.builder.master("local[2]").appName("d10-exercises").getOrCreate()

# --- dim_customer: initial snapshot (before any change) ---
customers_v1 = [
    (101, "CUST-001", "Alice",  "Pune",      "2023-01-01"),
    (102, "CUST-002", "Bob",    "Mumbai",    "2023-01-01"),
    (103, "CUST-003", "Carol",  "Bengaluru", "2023-01-01"),
]
customers_v1_cols = ["customer_key", "customer_id", "name", "city", "effective_start_date"]

# --- incoming change: Alice moves from Pune to Hyderabad on 2024-06-01 ---
customer_changes = [
    ("CUST-001", "Hyderabad", "2024-06-01"),
]
customer_changes_cols = ["customer_id", "new_city", "change_date"]

# --- dim_product ---
products = [
    (901, "PROD-A", "Laptop",    "Electronics"),
    (902, "PROD-B", "Desk Lamp", "Home"),
]
products_cols = ["product_key", "product_id", "product_name", "category"]

# --- fact: order lines (some BEFORE Alice's move, some AFTER) ---
order_lines_raw = [
    ("ORD-1", "CUST-001", "PROD-A", "2024-01-15", 1, 800.00),  # before move -> should show Pune
    ("ORD-2", "CUST-001", "PROD-B", "2024-08-01", 2,  25.00),  # after move  -> should show Hyderabad
    ("ORD-3", "CUST-002", "PROD-A", "2024-03-10", 1, 750.00),
    ("ORD-4", "CUST-003", "PROD-B", "2024-05-05", 3,  20.00),
]
order_lines_cols = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price"]

customers_v1


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part A — 12 Modeling, Sharing & Federation Exercises
# MAGIC
# MAGIC Practice target: *"Design a simple star schema for a business process; explain SCD1 vs SCD2 trade-offs; set up a Delta Share; query an external system via Lakehouse Federation conceptually."*
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### E1 (Code) — Define the star schema
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Build `df_order_lines`, `df_customers`, `df_products` from the raw Python lists above (DataFrames), and state the **grain** of the fact table in a comment.
# MAGIC
# MAGIC **Hint:** `spark.createDataFrame(data, columns)`; grain = "one row per ___ per ___".
# MAGIC
# MAGIC **Expected output:** Three DataFrames printed with `.show()`; a one-line grain comment.
# MAGIC

# COMMAND ----------

# TODO: grain of fact_order_lines = "one row per ??? per ???"

df_customers = spark.createDataFrame(customers_v1, customers_v1_cols)
df_products = spark.createDataFrame(products, products_cols)
df_order_lines = spark.createDataFrame(order_lines_raw, order_lines_cols)

df_order_lines.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E2 (Code) — Identify the degenerate dimension
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** `order_id` lives directly on the fact table with no dedicated dimension table (D10.1 §1.4). Write a function `is_degenerate_dimension(column_name, has_own_dim_table)` that returns `True` when a column is a degenerate dimension (present on the fact, but no separate dimension table backs it).
# MAGIC
# MAGIC **Hint:** simple boolean logic — degenerate = present on fact AND `has_own_dim_table is False`.
# MAGIC
# MAGIC **Expected output:**
# MAGIC ```
# MAGIC is_degenerate_dimension("order_id", False)     -> True
# MAGIC is_degenerate_dimension("customer_id", True)    -> False
# MAGIC ```
# MAGIC

# COMMAND ----------

def is_degenerate_dimension(column_name: str, has_own_dim_table: bool) -> bool:
    # TODO: implement
    pass

print(is_degenerate_dimension("order_id", False))
print(is_degenerate_dimension("customer_id", True))


# COMMAND ----------

# MAGIC %md
# MAGIC ### E3 (MCQ) — Classify the fact type
# MAGIC
# MAGIC A `fact_account_snapshot` table stores `account_balance` for every account, every day. Which fact type is `account_balance`?
# MAGIC
# MAGIC A. Additive
# MAGIC B. Semi-additive
# MAGIC C. Non-additive
# MAGIC D. Factless
# MAGIC
# MAGIC **Answer: B — Semi-additive.**
# MAGIC **Explanation:** `account_balance` can be summed across *accounts* on a given day (total balance across all accounts), but summing it across *time* (days) produces a meaningless number — you'd take a period-end snapshot or average instead (D10.1 §1.1).
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### E4 (Code) — Implement SCD Type 1 (overwrite)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Write `apply_scd1(dim_df, changes_df)` that overwrites `city` in `dim_df` wherever `customer_id` matches a row in `changes_df` (no history kept — this simulates the SQL `MERGE ... WHEN MATCHED THEN UPDATE` from D10.1 §2.1 using plain DataFrame joins).
# MAGIC
# MAGIC **Hint:** left join `dim_df` to `changes_df` on `customer_id`; use `F.coalesce(changes.new_city, dim.city)` to pick the new value when present.
# MAGIC
# MAGIC **Expected output:** Alice's row shows `city = "Hyderabad"`; Bob and Carol unchanged. Only 3 rows total (no history).
# MAGIC

# COMMAND ----------

df_changes = spark.createDataFrame(customer_changes, customer_changes_cols)

def apply_scd1(dim_df: DataFrame, changes_df: DataFrame) -> DataFrame:
    # TODO: left-join on customer_id, coalesce new_city over city, drop helper columns
    pass

result_scd1 = apply_scd1(df_customers, df_changes)
result_scd1.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E5 (Code) — Implement SCD Type 2 (versioned history)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Write `apply_scd2(dim_df, changes_df)` that, for each matched change: (1) closes the old row by setting `effective_end_date = change_date` and `is_current = False`, and (2) inserts a **new row** with a **new surrogate key** (max existing key + 1, + row offset), `city = new_city`, `effective_start_date = change_date`, `effective_end_date = "9999-12-31"`, `is_current = True`. Unaffected customers keep a single current row with `effective_end_date = "9999-12-31"`.
# MAGIC
# MAGIC **Hint:** this mirrors D10.1 §2.2's "union of close-row + insert-row" pattern. First add `effective_end_date`/`is_current` columns to `dim_df` (default `"9999-12-31"` / `True`), then union the closed-old-row DataFrame with the new-inserted-row DataFrame with the unaffected rows.
# MAGIC
# MAGIC **Expected output:** 4 total rows — Bob (1 row, current), Carol (1 row, current), Alice-Pune (`is_current=False`, `effective_end_date="2024-06-01"`), Alice-Hyderabad (`is_current=True`, `effective_start_date="2024-06-01"`).
# MAGIC

# COMMAND ----------

def apply_scd2(dim_df: DataFrame, changes_df: DataFrame) -> DataFrame:
    # TODO: implement the close-old-row + insert-new-row union pattern described above
    pass

result_scd2 = apply_scd2(df_customers, df_changes)
result_scd2.orderBy("customer_id", "effective_start_date").show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E6 (Code) — Point-in-time fact-to-dimension join (avoid the classic SCD2 bug)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Join `df_order_lines` to your `result_scd2` output **correctly** — each order line must resolve to the dimension version that was current **on `order_date`**, not simply the `is_current = True` row (D10.1 §2.2 and edge case #2). Confirm `ORD-1` (2024-01-15) resolves to Alice's **Pune** version, and `ORD-2` (2024-08-01) resolves to Alice's **Hyderabad** version.
# MAGIC
# MAGIC **Hint:** join on `customer_id` AND `order_date BETWEEN effective_start_date AND effective_end_date`.
# MAGIC
# MAGIC **Expected output:** A DataFrame where `ORD-1.city == "Pune"` and `ORD-2.city == "Hyderabad"` — proving the date-range join, not an `is_current`-only join, was used.
# MAGIC

# COMMAND ----------

# TODO: implement the point-in-time join described above
point_in_time_join = None

point_in_time_join.select("order_id", "customer_id", "order_date", "city").orderBy("order_id").show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E7 (MCQ) — Normalization vs denormalization trade-off
# MAGIC
# MAGIC Your gold-layer `fact_order_line` + dimension tables are heavily denormalized (star schema) compared to the source Postgres OLTP schema. What is the **main reason** for this, per D10.1 §3?
# MAGIC
# MAGIC A. Denormalization reduces total storage used
# MAGIC B. Denormalization reduces the number of joins needed for BI queries, optimizing for read speed over write efficiency
# MAGIC C. Denormalization is required by Delta Lake's file format
# MAGIC D. Denormalization eliminates the need for a `dim_date` table
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** Gold-layer denormalization trades some storage redundancy (cheap on object storage) for far simpler, faster BI queries — the gold layer is written by controlled ETL, not thousands of concurrent OLTP users, so update-anomaly risk is a non-issue there. A/C/D are all incorrect statements.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### E8 (Code) — Build a One Big Table (OBT) and compare to the star schema
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC **Task:** Join `df_order_lines` with `df_customers` (use the SCD1 result for simplicity) and `df_products` into a single wide `df_obt`. Print its column count vs. the star schema's total column count across all 3 separate tables, to see the duplication trade-off from D10.1 §4 first-hand.
# MAGIC
# MAGIC **Hint:** two simple joins; `len(df.columns)`.
# MAGIC
# MAGIC **Expected output:** `df_obt` has fewer *tables* but the same or more total *columns visible per row* than any single star-schema table — illustrating "simpler query, more redundancy."
# MAGIC

# COMMAND ----------

# TODO: join df_order_lines -> df_customers (result_scd1) -> df_products into df_obt
df_obt = None

print("OBT columns:", len(df_obt.columns))
df_obt.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E9 (Code) — 🔵 Delta Sharing provider-side SQL (reference, fill-in-the-blanks)
# MAGIC
# MAGIC 🔵 `MANUAL / REFERENCE SQL (not notebook-runnable)` — 🔴 `FREE EDITION NOTE`: full provider workflow (creating a Recipient + granting) is not available on Free Edition (D10.2 §5); this is a syntax/recall exercise.
# MAGIC
# MAGIC **Task:** Fill in the two `___` blanks: the SQL keyword that adds a table to a share, and the clause that shares only the `APAC` partition.
# MAGIC
# MAGIC **Hint:** D10.2 §4.1 — `ALTER SHARE ... ADD TABLE`, `PARTITION (...)`.
# MAGIC
# MAGIC **Expected output:** Syntactically complete SQL matching the pattern in D10.2.
# MAGIC

# COMMAND ----------

share_sql = """
CREATE SHARE IF NOT EXISTS customer_sales_share;

ALTER SHARE customer_sales_share
___ TABLE main.gold.fact_order_line;

ALTER SHARE customer_sales_share
ADD TABLE main.gold.dim_product
  ___ (region = 'APAC');

CREATE RECIPIENT acme_corp;

GRANT SELECT ON SHARE customer_sales_share TO RECIPIENT acme_corp;
"""
print(share_sql)


# COMMAND ----------

# MAGIC %md
# MAGIC ### E10 (Code) — 🟡 Consume an open Delta Share with the `delta-sharing` client
# MAGIC
# MAGIC 🟡 `LOCAL-SPECIFIC / NETWORK-DEPENDENT` — needs `pip install delta-sharing` and outbound internet access to Databricks's public open-sharing endpoint. This is the one federation/sharing exercise you **can** fully complete hands-on on Free Edition or purely locally, per D10.2 §5.
# MAGIC
# MAGIC **Task:** Load Databricks's public open sample share (the well-known `delta-sharing` "open, no-signup" tutorial profile — search Databricks's official `delta-sharing` GitHub repo for the current `open-datasets.share` config file URL if the one below is stale) and list its tables.
# MAGIC
# MAGIC **Hint:** `delta_sharing.SharingClient(profile_path_or_url).list_all_tables()`.
# MAGIC
# MAGIC **Expected output:** A list of `Table(name=..., share=..., schema=...)` objects — proves the open protocol client works with zero Databricks account.
# MAGIC

# COMMAND ----------

# pip install delta-sharing
import delta_sharing

# Databricks' public open sample profile (verify current URL in the delta-sharing GitHub repo if this 404s)
profile_url = "https://github.com/delta-io/delta-sharing/raw/main/examples/open-datasets.share"

client = delta_sharing.SharingClient(profile_url)
tables = client.list_all_tables()
for t in tables:
    print(t)


# COMMAND ----------

# MAGIC %md
# MAGIC ### E11 (Code) — Simulate an external system for federation (local, no Docker/Postgres required)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` (uses only Python's built-in `sqlite3` — no external DB server needed). This **simulates** the concept behind Lakehouse Federation (D10.3 §6's recommended Free Edition substitute); it is not literally `CREATE FOREIGN CATALOG`, which needs a real Unity Catalog metastore + network-reachable external DB.
# MAGIC
# MAGIC **Task:** Create a tiny SQLite "external" `inventory` table, read it via `sqlite3` into a pandas DataFrame, convert to a Spark DataFrame, and join it with `df_products` — mimicking what a federated query would return in one statement.
# MAGIC
# MAGIC **Hint:** `sqlite3.connect(":memory:")`, `pd.read_sql`, `spark.createDataFrame(pandas_df)`.
# MAGIC
# MAGIC **Expected output:** A joined DataFrame showing `product_name` alongside a live-queried `stock_count` from the "external system."
# MAGIC

# COMMAND ----------

import sqlite3
import pandas as pd

conn = sqlite3.connect(":memory:")
conn.execute("CREATE TABLE inventory (product_id TEXT, stock_count INTEGER)")
conn.executemany("INSERT INTO inventory VALUES (?, ?)", [("PROD-A", 12), ("PROD-B", 340)])
conn.commit()

inventory_pd = pd.read_sql("SELECT * FROM inventory", conn)

# TODO: convert inventory_pd to a Spark DataFrame and join with df_products on product_id
df_inventory = None
federated_result = None

federated_result.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### E12 (MCQ) — External table vs federated query
# MAGIC
# MAGIC You have Parquet files sitting in an S3 path you manage, written by a legacy pipeline outside Databricks. You register them as a Unity Catalog table pointing at that S3 location via an External Location + Storage Credential. Is this an **external table** or a **federated query**?
# MAGIC
# MAGIC A. External table — Databricks's own engine reads the Parquet files directly; no external database system is involved
# MAGIC B. Federated query — because the data lives outside Databricks-managed storage
# MAGIC C. Neither — this requires Lakehouse Federation
# MAGIC D. Both terms are interchangeable
# MAGIC
# MAGIC **Answer: A.**
# MAGIC **Explanation:** Per D10.3 §4, the deciding factor is **which engine executes the read**, not merely "is the storage location outside Databricks-managed storage." Databricks's own Spark/Photon engine reads the Parquet files directly here — that's the definition of an external table. Federation applies specifically when a *different database system's own engine* executes (part of) the query, e.g., Postgres/Snowflake.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC **Part A done when:** you can explain your star schema's grain out loud, your SCD1 and SCD2 functions produce the expected row counts above, your point-in-time join in E6 resolves both order lines to the correct historical city, and you've run the open Delta Sharing client in E10 at least once with real network access.
# MAGIC
# MAGIC ---
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B — 10 Exam Questions
# MAGIC
# MAGIC Mix of runnable code exercises and MCQs. MCQ answers + explanations are included directly below each question.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1 (MCQ) — Surrogate keys
# MAGIC
# MAGIC Why does SCD Type 2 require a **surrogate key**, rather than just using the natural/business key as the dimension's primary key?
# MAGIC
# MAGIC A. Surrogate keys are faster to join on than string keys
# MAGIC B. The natural key must repeat across multiple rows (one per historical version), so it cannot be a unique primary key — only the surrogate key can uniquely identify a specific version
# MAGIC C. Surrogate keys are required by Unity Catalog governance
# MAGIC D. Natural keys are always non-numeric
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** In SCD2, the same `customer_id` (natural key) appears in multiple dimension rows — one per historical version. Only a per-row-unique surrogate key can serve as the actual primary key / fact-table foreign key target (D10.1 §1.2).
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2 (Code) — Surrogate key generation with a watermark (incremental-load edge case)
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC D10.1 edge case #5 warns that naive `monotonically_increasing_id()` restarts on every incremental batch, colliding with existing keys. Write `generate_surrogate_keys(new_rows_df, existing_max_key)` that adds a `customer_key` column starting at `existing_max_key + 1`, incrementing per row, **continuing** the sequence rather than restarting it.
# MAGIC
# MAGIC **Hint:** `F.row_number().over(Window.orderBy(F.lit(1)))` gives a 1-based rank; add `existing_max_key` to it.
# MAGIC
# MAGIC **Expected output:** Given `existing_max_key = 103` and 2 new rows, the new rows get `customer_key` 104 and 105 — not 1 and 2.
# MAGIC

# COMMAND ----------

new_customers = spark.createDataFrame(
    [("CUST-004", "Dev"), ("CUST-005", "Eve")], ["customer_id", "name"]
)

def generate_surrogate_keys(new_rows_df: DataFrame, existing_max_key: int) -> DataFrame:
    # TODO: implement using row_number() + existing_max_key offset
    pass

generate_surrogate_keys(new_customers, 103).show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3 (MCQ) — Open sharing vs Databricks-to-Databricks recipient
# MAGIC
# MAGIC A partner organization has **no Databricks account at all** and wants to read one of your gold tables using pandas. Which Delta Sharing recipient type should you create?
# MAGIC
# MAGIC A. Databricks-to-Databricks recipient, using `CREATE RECIPIENT ... USING ID '<metastore-id>'`
# MAGIC B. Open sharing recipient, using plain `CREATE RECIPIENT acme_corp`, distributing a credential file
# MAGIC C. Neither — Delta Sharing requires both parties to be on Databricks
# MAGIC D. A Lakehouse Federation connection instead
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** Open sharing (D10.2 §3–§4.2) is specifically for recipients without a Databricks account or UC metastore — they authenticate with a bearer-token credential file using any Delta Sharing client (like the `delta-sharing` Python package), no Databricks account needed at all.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4 (Code) — Validate an SCD2 dimension has no duplicate "current" rows per entity
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS` (uses your `result_scd2` from E5 — run that cell first)
# MAGIC
# MAGIC A correct SCD2 dimension must have **at most one** `is_current = True` row per `customer_id`. Write `assert_single_current_row(scd2_df)` that raises an `AssertionError` if any `customer_id` has more than one current row.
# MAGIC
# MAGIC **Hint:** filter `is_current == True`, `groupBy("customer_id").count()`, assert max count == 1.
# MAGIC
# MAGIC **Expected output:** No error raised against `result_scd2`; prints `"SCD2 integrity OK"`.
# MAGIC

# COMMAND ----------

def assert_single_current_row(scd2_df: DataFrame):
    # TODO: implement the check described above
    pass

assert_single_current_row(result_scd2)
print("SCD2 integrity OK")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5 (MCQ) — 🔴 Free Edition Delta Sharing capability
# MAGIC
# MAGIC Which of the following is **true** about Delta Sharing on Databricks Free Edition, per D10.2 §5?
# MAGIC
# MAGIC A. Both provider (creating shares/recipients) and consumer (reading a share) workflows are fully available
# MAGIC B. Neither provider nor consumer workflows are available
# MAGIC C. The provider workflow (creating Recipients, granting `SELECT ON SHARE`) is restricted, but consuming an open share via the `delta-sharing` Python client works fine
# MAGIC D. Provider workflow works fully, but consuming requires a paid workspace
# MAGIC
# MAGIC **Answer: C.**
# MAGIC **Explanation:** Free Edition disables the full provider-side governance workflow (creating Recipients, `Use Recipient` permission) to prevent commercial data-sharing use of the free tier, but consuming an already-existing open share as a client is unaffected — it uses the open protocol, not a Free-Edition-gated feature.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6 (Code) — Conformed dimension check
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC D10.1 §4 describes **conformed dimensions**: the same `dim_customer`/`dim_date` reused across multiple fact tables rather than each fact table owning its own copy. Write `is_conformed(fact_table_dim_refs)` — given a dict mapping fact-table names to the *set* of dimension-table names each one joins to, return `True` if every fact table shares at least one common dimension (a simple proxy check for "these facts are analyzable together via a shared dimension").
# MAGIC
# MAGIC **Hint:** set intersection across all values in the dict.
# MAGIC
# MAGIC **Expected output:**
# MAGIC ```
# MAGIC is_conformed({"fact_orders": {"dim_customer","dim_date"}, "fact_support_tickets": {"dim_customer","dim_agent"}}) -> True   # dim_customer shared
# MAGIC is_conformed({"fact_orders": {"dim_customer"}, "fact_web_events": {"dim_session"}}) -> False   # no overlap
# MAGIC ```
# MAGIC

# COMMAND ----------

def is_conformed(fact_table_dim_refs: dict) -> bool:
    # TODO: implement using set intersection across all dict values
    pass

print(is_conformed({"fact_orders": {"dim_customer", "dim_date"}, "fact_support_tickets": {"dim_customer", "dim_agent"}}))
print(is_conformed({"fact_orders": {"dim_customer"}, "fact_web_events": {"dim_session"}}))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7 (MCQ) — 🔴 Free Edition Lakehouse Federation trap
# MAGIC
# MAGIC You try to set up Lakehouse Federation on Free Edition to query your own self-hosted Postgres instance at a public IP. The connection times out. What is the **most likely** cause, per D10.3 §6?
# MAGIC
# MAGIC A. Lakehouse Federation syntax (`CREATE CONNECTION`/`CREATE FOREIGN CATALOG`) is invalid on Free Edition
# MAGIC B. Free Edition's outbound network access is restricted to a limited allow-list of trusted domains, and your self-hosted Postgres host is very unlikely to be on it
# MAGIC C. Postgres is not a supported connection type for Lakehouse Federation
# MAGIC D. Federation requires a paid Azure/AWS subscription tied to a credit card, unrelated to networking
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** Federation requires *live network connectivity* from Databricks compute to the external host — Free Edition's serverless compute restricts outbound access to a small, undocumented allow-list of trusted domains, so an arbitrary self-hosted database's public IP will typically be unreachable regardless of correct syntax (which works fine — Postgres is a fully supported connection type).
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8 (Code) — 🔵 Lakehouse Federation SQL recall (reference, fill-in-the-blanks)
# MAGIC
# MAGIC 🔵 `MANUAL / REFERENCE SQL (not notebook-runnable)`
# MAGIC
# MAGIC **Task:** Fill in the two `___` blanks: the connection type keyword for Postgres, and the clause used to avoid hardcoding a literal password.
# MAGIC
# MAGIC **Hint:** D10.3 §5 — `TYPE postgresql`, `secret('scope','key')`.
# MAGIC
# MAGIC **Expected output:** Syntactically complete `CREATE CONNECTION` + `CREATE FOREIGN CATALOG` SQL.
# MAGIC

# COMMAND ----------

federation_sql = """
CREATE CONNECTION postgres_prod_conn ___ postgresql
OPTIONS (
  host 'db.example.com',
  port '5432',
  user 'analyst',
  password ___('my_scope', 'postgres_password')
);

CREATE FOREIGN CATALOG postgres_orders
USING CONNECTION postgres_prod_conn
OPTIONS (database 'orders_db');
"""
print(federation_sql)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9 (MCQ) — Federation vs. Sharing, the master distinction
# MAGIC
# MAGIC Which single sentence correctly distinguishes Lakehouse Federation from Delta Sharing, per D10.3 §9 point 6?
# MAGIC
# MAGIC A. Federation is for internal use only; Sharing is for external partners only
# MAGIC B. Federation reaches *out* to a foreign system on your behalf; Sharing reaches *in* to your own Delta tables on someone else's behalf
# MAGIC C. Federation is read-only; Sharing supports read-write
# MAGIC D. They are two names for the same underlying protocol
# MAGIC
# MAGIC **Answer: B.**
# MAGIC **Explanation:** This is the master mental model from D10.3 §9: Federation = *you* querying *their* system (Postgres, Snowflake, etc.) from Databricks. Sharing = *someone else* querying *your* Delta tables, potentially without Databricks at all. A is too narrow (federation can query another Databricks workspace too); C is backwards-ish (federation write support is connector-dependent, sharing is always read-only for the recipient); D is false — they are distinct protocols/features.
# MAGIC

# COMMAND ----------

# No code required for this question — MCQ answered above.


# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10 (Code) — Grain mismatch / fan-out check
# MAGIC
# MAGIC 🟢 `RUNNABLE - LOCAL OR DATABRICKS`
# MAGIC
# MAGIC D10.1 edge case #4 warns that joining a fact table to something at a different grain can **duplicate rows and inflate sums**. Simulate this: join `df_order_lines` to a (deliberately coarser-grain) `promotions` table that has **two** overlapping promotion rows for the same product, and observe the row count inflate. Then write `detect_fanout(before_count, after_count)` returning `True` if the join caused fan-out.
# MAGIC
# MAGIC **Hint:** a plain join on `product_id` where the right side has duplicate `product_id` rows multiplies matching left-side rows.
# MAGIC
# MAGIC **Expected output:** `after_count > before_count` for the faulty join; `detect_fanout(4, 6)` -> `True`; `detect_fanout(4, 4)` -> `False`.
# MAGIC

# COMMAND ----------

promotions = spark.createDataFrame(
    [("PROD-A", "PROMO-SPRING"), ("PROD-A", "PROMO-CLEARANCE")],  # two rows for the same product -> fan-out risk
    ["product_id", "promo_name"]
)

before_count = df_order_lines.count()

# TODO: join df_order_lines to promotions on product_id and count the result to observe fan-out
after_count = None

def detect_fanout(before_count: int, after_count: int) -> bool:
    # TODO: implement
    pass

print("before:", before_count, "after:", after_count)
print(detect_fanout(before_count, after_count))


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Answer key summary (MCQs)
# MAGIC
# MAGIC | Q | Answer |
# MAGIC |---|---|
# MAGIC | E3 | B |
# MAGIC | E7 | B |
# MAGIC | E12 | A |
# MAGIC | Q1 | B |
# MAGIC | Q3 | B |
# MAGIC | Q5 | C |
# MAGIC | Q7 | B |
# MAGIC | Q9 | B |
# MAGIC
# MAGIC Code questions (E1, E2, E4–E6, E8–E11, Q2, Q4, Q6, Q10) are self-checked against each question's **Expected output**.
# MAGIC