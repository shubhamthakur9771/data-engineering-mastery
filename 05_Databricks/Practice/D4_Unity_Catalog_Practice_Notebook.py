# Databricks notebook source
# MAGIC %md
# MAGIC # D4 - Unity Catalog Governance & Security
# MAGIC ## Practice Notebook: 20 Governance Scenarios + 10 Exam-Style Questions
# MAGIC
# MAGIC **How to use this notebook**
# MAGIC
# MAGIC - Each **Scenario** cell (Markdown) states the task, a hint, and the expected output. An **empty code cell** follows immediately below it - write and run your solution there.
# MAGIC - Tags on every scenario tell you where it can be executed:
# MAGIC   - `[FREE EDITION]` - runnable as-is on Databricks Free Edition (attach this notebook to a Free Edition workspace, UC-enabled cluster/SQL warehouse).
# MAGIC   - `[FREE EDITION - LIMITED]` - runnable, but a real multi-user/multi-group org would show more - noted inline.
# MAGIC   - `[LOCAL PYSPARK - CONCEPTUAL SIMULATION]` - Unity Catalog does not exist locally; the cell simulates the *idea* using plain PySpark/pandas so you can still practice the logic. Explicitly NOT equivalent to real governance.
# MAGIC   - `[PAID / ACCOUNT-ADMIN - THEORETICAL]` - requires a paid multi-workspace account, account-console access, or real cloud IAM (storage credentials, SCIM groups, diagnostic log export) that Free Edition does not expose. These are converted into **MCQs with answer + explanation** instead of runnable code.
# MAGIC - Where a scenario is a **Catalog Explorer UI task** (not code), it's marked and you're asked to record your findings in the cell below instead of writing runnable code.
# MAGIC - Run the **Setup** cells first - later scenarios depend on the catalog/schema/tables created there.
# MAGIC
# MAGIC **Assumed environment:** Databricks Free Edition notebook (Python/SQL), Unity Catalog auto-provisioned. A parallel local PySpark + Jupyter setup is assumed for the `[LOCAL PYSPARK]`-tagged cells only.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # SETUP - Run these cells first
# MAGIC
# MAGIC **Tag:** `[FREE EDITION]`
# MAGIC
# MAGIC Creates a small practice catalog, three medallion schemas, and seed data (customers, orders) used throughout the scenarios below. Safe to re-run (uses `IF NOT EXISTS` / `CREATE OR REPLACE`).
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS practice;
# MAGIC CREATE SCHEMA IF NOT EXISTS practice.bronze COMMENT 'Raw landing zone';
# MAGIC CREATE SCHEMA IF NOT EXISTS practice.silver COMMENT 'Cleaned/conformed data';
# MAGIC CREATE SCHEMA IF NOT EXISTS practice.gold COMMENT 'Curated, BI-ready marts';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS practice.gold.customers (
# MAGIC   customer_id   INT,
# MAGIC   customer_name STRING,
# MAGIC   email         STRING,
# MAGIC   ssn           STRING,
# MAGIC   region        STRING
# MAGIC );
# MAGIC
# MAGIC INSERT OVERWRITE practice.gold.customers VALUES
# MAGIC   (1, 'Asha Rao',      'asha.rao@example.com',      '123-45-6789', 'south'),
# MAGIC   (2, 'Ben Carter',    'ben.carter@example.com',    '234-56-7890', 'north'),
# MAGIC   (3, 'Chen Wei',      'chen.wei@example.com',      '345-67-8901', 'east'),
# MAGIC   (4, 'Divya Nair',    'divya.nair@example.com',    '456-78-9012', 'south'),
# MAGIC   (5, 'Evan Kim',      'evan.kim@example.com',      '567-89-0123', 'west');
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS practice.gold.orders (
# MAGIC   order_id    INT,
# MAGIC   customer_id INT,
# MAGIC   region      STRING,
# MAGIC   order_date  DATE,
# MAGIC   amount      DECIMAL(10,2)
# MAGIC );
# MAGIC
# MAGIC INSERT OVERWRITE practice.gold.orders VALUES
# MAGIC   (101, 1, 'south', DATE'2026-01-05', 250.00),
# MAGIC   (102, 2, 'north', DATE'2026-01-06', 130.50),
# MAGIC   (103, 3, 'east',  DATE'2026-01-07', 999.99),
# MAGIC   (104, 4, 'south', DATE'2026-01-08', 75.25),
# MAGIC   (105, 5, 'west',  DATE'2026-01-09', 410.00);
# MAGIC
# MAGIC SELECT * FROM practice.gold.orders;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **[LOCAL PYSPARK - CONCEPTUAL SIMULATION]** - local equivalent (no Unity Catalog, no grants, no lineage - for practicing plain PySpark transformation logic only, run this in your local Jupyter + PySpark setup, NOT in Databricks):
# MAGIC

# COMMAND ----------

# LOCAL PYSPARK ONLY - run in your local Jupyter/PySpark environment, not on Databricks
from pyspark.sql import SparkSession
import pandas as pd

spark = SparkSession.builder.appName("uc_local_sim").getOrCreate()

customers_pd = pd.DataFrame([
    (1, 'Asha Rao', 'asha.rao@example.com', '123-45-6789', 'south'),
    (2, 'Ben Carter', 'ben.carter@example.com', '234-56-7890', 'north'),
    (3, 'Chen Wei', 'chen.wei@example.com', '345-67-8901', 'east'),
], columns=['customer_id', 'customer_name', 'email', 'ssn', 'region'])

customers_df = spark.createDataFrame(customers_pd)
customers_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # PART 1 - 20 Governance Scenarios
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 1: Create a medallion catalog/schema structure
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** None (DDL only)
# MAGIC
# MAGIC **Task:** Create a catalog named `retail`, with three schemas `bronze`, `silver`, `gold`, each with a descriptive COMMENT.
# MAGIC
# MAGIC **Hint:** Use `CREATE CATALOG IF NOT EXISTS` and `CREATE SCHEMA ... COMMENT '...'`.
# MAGIC
# MAGIC **Expected Output:** `SHOW SCHEMAS IN retail;` returns exactly `bronze`, `silver`, `gold` (plus the default `information_schema`).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 2: Create a managed table
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** None (DDL only)
# MAGIC
# MAGIC **Task:** Create a MANAGED Delta table `practice.silver.orders_clean` with columns `order_id INT, region STRING, amount DECIMAL(10,2)` (no LOCATION clause).
# MAGIC
# MAGIC **Hint:** Omitting `LOCATION` makes it managed by definition.
# MAGIC
# MAGIC **Expected Output:** `DESCRIBE DETAIL practice.silver.orders_clean` shows `isManaged = true` (or location under the metastore-managed root, not a path you specified).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 3: Prove DROP TABLE deletes data for a managed table
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** A throwaway managed table
# MAGIC
# MAGIC **Task:** Create a small managed table, insert 2 rows, note its `DESCRIBE DETAIL` location, `DROP TABLE` it, then try to reference the same location directly and observe the data is gone (or attempt `DESCRIBE DETAIL` again and observe the table no longer exists).
# MAGIC
# MAGIC **Hint:** Managed table storage is deleted on DROP - this is the #1 tested managed-table fact.
# MAGIC
# MAGIC **Expected Output:** Querying the dropped table raises `TABLE_OR_VIEW_NOT_FOUND`; the underlying files are gone/inaccessible.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 4: Create an external table with a Storage Credential
# MAGIC
# MAGIC **Tag:** [PAID / ACCOUNT-ADMIN - THEORETICAL]
# MAGIC
# MAGIC **Note:** Creating a real external table requires a Storage Credential (wrapping a cloud service principal/managed identity) and an External Location bound to a real ADLS/S3 path with cloud IAM rights - typically unavailable in a Free Edition sandbox without your own cloud storage account.
# MAGIC
# MAGIC **Question (MCQ - theoretical, not runnable in this environment):**
# MAGIC
# MAGIC You run `CREATE TABLE sales.gold.orders_ext (...) USING DELTA LOCATION 'abfss://data@acct.dfs.core.windows.net/orders/'` and then `DROP TABLE sales.gold.orders_ext`. What happens to the underlying Parquet/Delta files at that ADLS path?
# MAGIC
# MAGIC - **A.** They are permanently deleted immediately.
# MAGIC - **B.** They are moved to a metastore-level trash/recycle bin for a retention window, then deleted.
# MAGIC - **C.** They remain untouched at the external location; only the UC metadata registration is removed.
# MAGIC - **D.** The DROP TABLE statement fails because external tables cannot be dropped.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** C. They remain untouched at the external location; only the UC metadata registration is removed.
# MAGIC
# MAGIC **Explanation:** External tables register only metadata in UC; the data lives independently in cloud storage you control. DROP TABLE removes the catalog registration only - files are never touched. This is the mirror image of managed tables, where DROP TABLE deletes both metadata and data (with a temporary trash/retention window, not immediate).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 5: Create a managed Volume
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** None
# MAGIC
# MAGIC **Task:** Create a managed Volume `practice.bronze.raw_files` and reference its path.
# MAGIC
# MAGIC **Hint:** `CREATE VOLUME IF NOT EXISTS practice.bronze.raw_files;` then the path is `/Volumes/practice/bronze/raw_files/`.
# MAGIC
# MAGIC **Expected Output:** `LIST '/Volumes/practice/bronze/raw_files/'` runs without error (empty result is fine).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 6: Grant least-privilege read access (USAGE + SELECT)
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders (from Setup)
# MAGIC
# MAGIC **Task:** Grant a hypothetical group `sales_analysts` USAGE on catalog `practice`, USAGE on schema `practice.gold`, and SELECT on `practice.gold.orders`. (On Free Edition you likely only have your own single-user account - you can still run the GRANT syntax against your own user or a group if one exists, to confirm no syntax errors, even if there's no second person to test as.)
# MAGIC
# MAGIC **Hint:** All three grants are required - SELECT alone is not enough because USAGE is not implied.
# MAGIC
# MAGIC **Expected Output:** `SHOW GRANTS TO \`sales_analysts\`;` lists all three privileges (USAGE on catalog, USAGE on schema, SELECT on table).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 7: Reproduce the classic USAGE-missing bug
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders
# MAGIC
# MAGIC **Task:** Grant ONLY `SELECT` on `practice.gold.orders` to a test group/principal WITHOUT granting `USAGE` on the catalog or schema. Reason about (or, if you have a second test identity, actually verify) what error the grantee would see when running `SELECT * FROM practice.gold.orders`.
# MAGIC
# MAGIC **Hint:** Without USAGE on catalog+schema, the object can't even be resolved/traversed.
# MAGIC
# MAGIC **Expected Output:** The grantee's query fails to resolve the table (effectively cannot see/reach it), even though a SELECT grant technically exists on the table.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 8: Demonstrate schema-level SELECT auto-applies to future tables
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** practice.gold schema
# MAGIC
# MAGIC **Task:** Grant `SELECT` on the whole schema `practice.gold` to a group, THEN create a brand-new table in that schema, then check via `SHOW GRANTS` whether the new table inherited the access without a new explicit grant.
# MAGIC
# MAGIC **Hint:** Schema-level SELECT is 'live' - it auto-applies to tables created after the grant, unlike a table-level grant which only ever applies to that one object.
# MAGIC
# MAGIC **Expected Output:** `SHOW GRANTS ON TABLE practice.gold.<new_table>` shows the group has SELECT, even though you never explicitly granted it on that specific table.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 9: Audit grants at every level before declaring 'access removed'
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders
# MAGIC
# MAGIC **Task:** Grant SELECT on `practice.gold.orders` directly to a test principal AND separately grant SELECT on the schema `practice.gold` to the same principal. REVOKE only the schema-level grant. Confirm the principal still has access via the leftover table-level grant.
# MAGIC
# MAGIC **Hint:** Revoking one level does not touch grants made independently at another level - always `SHOW GRANTS` at every level when auditing.
# MAGIC
# MAGIC **Expected Output:** After revoking the schema-level grant, `SHOW GRANTS ON TABLE practice.gold.orders` still lists the principal (from the direct table-level grant) - access was NOT fully removed.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 10: Transfer table/schema ownership
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders
# MAGIC
# MAGIC **Task:** Change the owner of `practice.gold.orders` using `ALTER TABLE ... OWNER TO`. On Free Edition (single-user), transfer it to yourself explicitly (or to a group if you've created one) to confirm the syntax works.
# MAGIC
# MAGIC **Hint:** Best practice is to own production objects via a GROUP, not an individual user, so access management survives someone leaving.
# MAGIC
# MAGIC **Expected Output:** `SHOW GRANTS ON TABLE practice.gold.orders` or Catalog Explorer's object detail page reflects the new owner.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 11: Grant access to a service principal for an ADF-triggered job
# MAGIC
# MAGIC **Tag:** [PAID / ACCOUNT-ADMIN - THEORETICAL]
# MAGIC
# MAGIC **Note:** Creating a real service principal requires account-console access (paid multi-workspace tier) and, in an Azure context, a Microsoft Entra ID app registration - not available as a self-serve action on Free Edition.
# MAGIC
# MAGIC **Question (MCQ - theoretical, not runnable in this environment):**
# MAGIC
# MAGIC An ADF pipeline triggers a Databricks job nightly to write into `prod.silver.orders`. What is the industry-standard-correct identity to run that job as, and why?
# MAGIC
# MAGIC - **A.** The personal Databricks account of the engineer who built the pipeline, since it's simplest.
# MAGIC - **B.** A shared 'admin' user account used by the whole team for all automation.
# MAGIC - **C.** A dedicated service principal scoped only to the privileges the job needs.
# MAGIC - **D.** The metastore admin account, since it has access to everything by default.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** C. A dedicated service principal scoped only to the privileges the job needs.
# MAGIC
# MAGIC **Explanation:** Automated/production workloads should run under a non-human service principal with least-privilege grants, mirroring the same principle as using a managed identity for an ADF Linked Service instead of hardcoded/personal credentials. This decouples the job from any individual's account lifecycle and gives a clean audit trail ('the pipeline did X'), and avoids the massive over-privilege risk of using an admin account for routine automation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 12: Build a dynamic view for column masking
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.customers
# MAGIC
# MAGIC **Task:** Create a view `practice.gold.customers_secure` that shows `ssn` in full only `WHEN is_account_group_member('finance_admins')`, otherwise `'REDACTED'`. Query it as yourself and observe the result (you likely are NOT in `finance_admins`, so you should see REDACTED).
# MAGIC
# MAGIC **Hint:** Remember: for this to be real security, end users must NOT also have direct SELECT on the base `customers` table.
# MAGIC
# MAGIC **Expected Output:** `SELECT customer_id, ssn FROM practice.gold.customers_secure;` shows `REDACTED` for every row (assuming you're not in `finance_admins`).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 13: Build a dynamic view for row-level filtering
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders
# MAGIC
# MAGIC **Task:** Create a view `practice.gold.orders_south_only` that filters `WHERE region = 'south'` for everyone except members of `is_account_group_member('global_sales_admins')`.
# MAGIC
# MAGIC **Hint:** This simulates region-based row security using a hardcoded region for practice; in production you'd join a user-to-region mapping table instead.
# MAGIC
# MAGIC **Expected Output:** `SELECT * FROM practice.gold.orders_south_only;` returns only the 2 rows where region = 'south' (order_id 101 and 104).
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 14: Attach a native row filter to a table
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders (requires a UC runtime that supports row filters - verify first)
# MAGIC
# MAGIC **Task:** Create a SQL function `practice.gold.region_filter(region STRING) RETURN region = 'south' OR is_account_group_member('global_sales_admins')`, then `ALTER TABLE practice.gold.orders SET ROW FILTER practice.gold.region_filter ON (region);`. Then run a plain `SELECT * FROM practice.gold.orders`.
# MAGIC
# MAGIC **Hint:** If this errors as unsupported on your Free Edition runtime, note that and fall back to Scenario 13's dynamic view - the exam still expects you to know this syntax.
# MAGIC
# MAGIC **Expected Output:** Querying the BASE TABLE directly (no separate view needed) already returns only 'south' rows for a non-admin caller - proving the filter is enforced at the table level, not just via a view.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 15: Attach a native column mask to a table
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.customers (requires a UC runtime that supports column masks - verify first)
# MAGIC
# MAGIC **Task:** Create a masking function `practice.gold.mask_email(email STRING) RETURN regexp_replace(email, '^(.).*(@.*)$', '$1***$2')` and attach it via `ALTER TABLE practice.gold.customers ALTER COLUMN email SET MASK practice.gold.mask_email;`. Query the base table directly afterward.
# MAGIC
# MAGIC **Hint:** Remember output type must match the column's original type (STRING to STRING here, so no cast issues).
# MAGIC
# MAGIC **Expected Output:** `SELECT email FROM practice.gold.customers;` shows masked emails like `a***@example.com` directly from the base table.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 16: Remove a row filter / column mask
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.orders / practice.gold.customers (from Scenarios 14-15)
# MAGIC
# MAGIC **Task:** Run `ALTER TABLE practice.gold.orders DROP ROW FILTER;` and `ALTER TABLE practice.gold.customers ALTER COLUMN email DROP MASK;` and confirm full data is visible again.
# MAGIC
# MAGIC **Hint:** This is the cleanup/undo operation - useful to know for both practice hygiene and exam syntax recall.
# MAGIC
# MAGIC **Expected Output:** Post-drop, `SELECT * FROM practice.gold.orders` returns all 5 rows, and `SELECT email FROM practice.gold.customers` shows unmasked emails.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 17: Classify PII using tags
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.customers
# MAGIC
# MAGIC **Task:** Tag the table with `pii = 'true'`, `data_owner = 'finance_team'`, and tag the `ssn` column with `pii_category = 'direct_identifier'` and the `email` column with `pii_category = 'quasi_identifier'`.
# MAGIC
# MAGIC **Hint:** Tags are metadata/discovery only - they do NOT enforce anything by themselves (that's the mask/filter's job from Scenarios 14-15).
# MAGIC
# MAGIC **Expected Output:** Querying tag metadata (via Catalog Explorer's Tags panel, or `information_schema` if tag-querying views are exposed on your runtime) shows all four tags attached.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 18: Add documentation via COMMENT
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice.gold.customers
# MAGIC
# MAGIC **Task:** Add a table-level COMMENT describing the table's purpose and refresh cadence, and a column-level COMMENT on `ssn` noting it's a direct identifier.
# MAGIC
# MAGIC **Hint:** Comments are pure free-text documentation - contrast with tags (Scenario 17), which are structured key-value pairs meant to be queried programmatically.
# MAGIC
# MAGIC **Expected Output:** `DESCRIBE TABLE EXTENDED practice.gold.customers;` shows your comment text for the table and for the `ssn` column.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 19: Query information_schema for object/privilege metadata
# MAGIC
# MAGIC **Tag:** [FREE EDITION]
# MAGIC
# MAGIC **Dataset needed:** practice catalog (from Setup)
# MAGIC
# MAGIC **Task:** Query `practice.information_schema.tables` to list every table in the `gold` schema, and query `practice.information_schema.columns` to list every column of `practice.gold.customers` with its data type.
# MAGIC
# MAGIC **Hint:** information_schema is per-catalog, ANSI-standard, and reflects CURRENT structure only (not history).
# MAGIC
# MAGIC **Expected Output:** First query returns rows for `customers`, `orders`, and any views/tables you created (e.g., `customers_secure`, `orders_south_only`). Second query lists `customer_id, customer_name, email, ssn, region` with their types.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario 20: Query system.access.audit for grant history
# MAGIC
# MAGIC **Tag:** [FREE EDITION - LIMITED]
# MAGIC
# MAGIC **Dataset needed:** None (relies on prior scenarios' GRANT statements)
# MAGIC
# MAGIC **Task:** Attempt `SELECT event_time, action_name, request_params FROM system.access.audit WHERE action_name = 'grantPermissions' ORDER BY event_time DESC LIMIT 10;`. If it errors ('schema not enabled' or similar), run `SHOW SCHEMAS IN system;` to see which system schemas are available to you.
# MAGIC
# MAGIC **Hint:** system.access.audit may not be enabled by default on every Free Edition account - this is exactly the kind of admin-toggle behavior that's often paid-tier/account-console-gated in real orgs.
# MAGIC
# MAGIC **Expected Output:** Either: rows showing your earlier GRANT statements with timestamps and identities, OR a clear 'schema not enabled' error that you can explain is expected/documented behavior rather than a bug in your query.
# MAGIC

# COMMAND ----------

# Write your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Scenario 20b (bonus, not counted in the 20): Trace lineage in Catalog Explorer
# MAGIC
# MAGIC **Tag:** `[FREE EDITION]` - UI task, not code.
# MAGIC
# MAGIC This is included as a bonus because lineage tracing is central to D4 but is a UI action rather than a runnable cell. It does not count toward your "20 governance scenarios" target (Scenarios 1-20 above already total 20) - treat it as a hands-on extra.
# MAGIC
# MAGIC **Task:** After running Scenario 12/13's views, open Catalog Explorer â†’ navigate to `practice.gold.customers_secure` (or `orders_south_only`) â†’ open the **Lineage** tab and identify its upstream table.
# MAGIC
# MAGIC **Hint:** Lineage populates only after the view/table has actually been queried at least once on UC-enabled compute.
# MAGIC
# MAGIC **Expected Output:** The Lineage graph shows `practice.gold.customers` (or `practice.gold.orders`) as the direct upstream parent of the view.
# MAGIC

# COMMAND ----------

# Record your lineage observations here as comments
# Upstream: ...
# Downstream (if any): ...


# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario (context): Bind a catalog to a specific workspace only
# MAGIC
# MAGIC **Tag:** [PAID / ACCOUNT-ADMIN - THEORETICAL]
# MAGIC
# MAGIC **Note:** Workspace-catalog binding is configured in the account console across multiple workspaces - Free Edition is single-workspace, so this cannot be exercised hands-on.
# MAGIC
# MAGIC **Question (MCQ - theoretical, not runnable in this environment):**
# MAGIC
# MAGIC An org has `dev`, `staging`, and `prod` catalogs on one shared metastore, and three workspaces (dev-ws, staging-ws, prod-ws). What should be configured so that `prod` data is never visible from the `dev` workspace, even though all three workspaces share the same metastore?
# MAGIC
# MAGIC - **A.** Nothing extra is needed - separate catalogs are automatically invisible across workspaces.
# MAGIC - **B.** Workspace-catalog bindings, restricting each workspace to see only its intended catalog(s).
# MAGIC - **C.** A separate metastore per environment.
# MAGIC - **D.** Row filters on every table in the prod catalog.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. Workspace-catalog bindings, restricting each workspace to see only its intended catalog(s).
# MAGIC
# MAGIC **Explanation:** A single metastore can serve many workspaces, and by default a catalog CAN be visible everywhere the metastore is attached unless explicitly restricted. Workspace-catalog binding is the UC feature that scopes which catalogs a given workspace can see/use, enforcing environment isolation at the same boundary as compute isolation - without needing a separate metastore per environment (which is also technically possible but heavier-handed and not the standard recommended pattern).
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scenario (context): Secrets & Secret Scopes for credential management
# MAGIC
# MAGIC **Tag:** [PAID / ACCOUNT-ADMIN - THEORETICAL, WORKSPACE FEATURE]
# MAGIC
# MAGIC **Note:** Secret scopes are a workspace-level feature (not a pure Unity Catalog object) and creating/using them typically requires either Databricks CLI access with a personal access token, or an Azure Key Vault-backed scope - setup steps that go beyond a quick Free Edition notebook cell, so this is presented as a concept check.
# MAGIC
# MAGIC **Question (MCQ - theoretical, not runnable in this environment):**
# MAGIC
# MAGIC A notebook needs to call an external API using an API key. What is the correct, governance-safe way to make that key available to the notebook code?
# MAGIC
# MAGIC - **A.** Hardcode the API key as a plain string directly in the notebook cell.
# MAGIC - **B.** Store the key in a Secret Scope (native Databricks-backed or Azure Key Vault-backed) and retrieve it at runtime with `dbutils.secrets.get(scope, key)`, so the raw value is never displayed or stored in notebook source/version control.
# MAGIC - **C.** Email the key to whoever needs to run the notebook and have them paste it in each time.
# MAGIC - **D.** Store it as a Delta table column so it can be queried with SQL.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. Store the key in a Secret Scope (native Databricks-backed or Azure Key Vault-backed) and retrieve it at runtime with `dbutils.secrets.get(scope, key)`, so the raw value is never displayed or stored in notebook source/version control.
# MAGIC
# MAGIC **Explanation:** Secrets & secret scopes exist precisely so credentials never appear in plaintext in notebook source, job configs, or version control. `dbutils.secrets.get()` retrieves the value at runtime and Databricks redacts it from notebook output (printing a secret shows `[REDACTED]`). This is directly analogous to using Azure Key Vault-backed Linked Services in ADF instead of hardcoding connection strings/keys in pipeline JSON.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # PART 2 - 10 Exam-Style Questions (Professional-level, all theoretical MCQs)
# MAGIC
# MAGIC **Tag:** `[THEORETICAL - NOT RUNNABLE]` for all of Part 2. These mirror the style and depth of Databricks Certified Data Engineer Professional exam questions on governance/security.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 1
# MAGIC
# MAGIC A table `finance.gold.transactions` is MANAGED. A data engineer runs `DROP TABLE finance.gold.transactions;`. What happens to the underlying data files?
# MAGIC
# MAGIC - **A.** They remain in cloud storage indefinitely with no change.
# MAGIC - **B.** They are deleted (moved to a temporary trash/retention window, then permanently removed).
# MAGIC - **C.** They are automatically converted to an external table's files.
# MAGIC - **D.** The DROP statement is blocked unless `CASCADE` is specified.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. They are deleted (moved to a temporary trash/retention window, then permanently removed).
# MAGIC
# MAGIC **Explanation:** Managed tables' data lifecycle is fully owned by Unity Catalog. DROP TABLE removes both metadata and the underlying files (with a short soft-delete/trash retention window, similar to Delta VACUUM behavior), unlike external tables where only the metadata registration is removed.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 2
# MAGIC
# MAGIC A user has been granted `SELECT` on `sales.gold.orders` but has NOT been granted `USAGE` on the `sales` catalog or the `gold` schema. What happens when they run `SELECT * FROM sales.gold.orders`?
# MAGIC
# MAGIC - **A.** The query succeeds normally since SELECT is the only privilege that matters for reads.
# MAGIC - **B.** The query fails - the object cannot be resolved/traversed without USAGE at the catalog and schema levels.
# MAGIC - **C.** The query succeeds but returns zero rows.
# MAGIC - **D.** USAGE is only required for CREATE operations, not SELECT.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. The query fails - the object cannot be resolved/traversed without USAGE at the catalog and schema levels.
# MAGIC
# MAGIC **Explanation:** USAGE is a prerequisite 'can traverse this container' privilege at the catalog and schema levels, and it is NOT implied by SELECT. Without it, the querying principal cannot even resolve the path to the table, regardless of table-level grants.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 3
# MAGIC
# MAGIC You grant `SELECT` on schema `prod.gold` to group `analysts`. A week later, a new table `prod.gold.new_metric` is created. Does `analysts` automatically have SELECT on `new_metric`?
# MAGIC
# MAGIC - **A.** No - schema-level grants only apply to tables that existed at grant time.
# MAGIC - **B.** Yes - schema-level SELECT is 'live' and automatically applies to tables created afterward too.
# MAGIC - **C.** Only if the table is explicitly re-granted.
# MAGIC - **D.** Only if the group owns the schema.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. Yes - schema-level SELECT is 'live' and automatically applies to tables created afterward too.
# MAGIC
# MAGIC **Explanation:** Schema-level (and catalog-level) grants in Unity Catalog are inherited by objects created after the grant, not just objects that existed at grant time. This 'future-proofing' behavior is a key differentiator from older table-only ACL models and a common exam trap.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 4
# MAGIC
# MAGIC Which of the following BEST distinguishes a native UC row filter/column mask from a dynamic view achieving the same masking logic?
# MAGIC
# MAGIC - **A.** Row filters/masks only work in Databricks SQL, while dynamic views work everywhere.
# MAGIC - **B.** Row filters/masks attach directly to the base table, enforcing protection through ANY query path (notebook, JDBC, BI tool); dynamic views only protect access via the view itself, so a user with direct SELECT on the base table can bypass them.
# MAGIC - **C.** Dynamic views are faster because they use native Spark filter pushdown, while row filters/masks always require a full table scan.
# MAGIC - **D.** There is no meaningful difference; they are interchangeable in every respect.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. Row filters/masks attach directly to the base table, enforcing protection through ANY query path (notebook, JDBC, BI tool); dynamic views only protect access via the view itself, so a user with direct SELECT on the base table can bypass them.
# MAGIC
# MAGIC **Explanation:** The core weakness of dynamic views is that the base table must remain inaccessible (no direct SELECT) for the security to hold - anyone with base-table access bypasses the view entirely. Native row filters/column masks attach to the table object itself, so protection is enforced no matter what tool or path is used to query it.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 5
# MAGIC
# MAGIC A data engineer wants to know WHO removed a specific GRANT last month. Which is the correct source?
# MAGIC
# MAGIC - **A.** `SHOW GRANTS` on the affected object, since it shows full grant history.
# MAGIC - **B.** `information_schema.table_privileges`, since it tracks all historical privilege changes.
# MAGIC - **C.** `system.access.audit` (or exported diagnostic logs), since it records historical governance events including who performed grant/revoke actions and when.
# MAGIC - **D.** Catalog Explorer's Lineage tab.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** C. `system.access.audit` (or exported diagnostic logs), since it records historical governance events including who performed grant/revoke actions and when.
# MAGIC
# MAGIC **Explanation:** `SHOW GRANTS` and `information_schema.table_privileges` both reflect CURRENT state only, not history. Historical 'who did what, when' governance events are captured in `system.access.audit` (or cloud-native exported diagnostic logs in production), which is the correct tool for this kind of investigation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 6
# MAGIC
# MAGIC Lineage is missing for a table that you know was written by a nightly job. What is the MOST likely explanation?
# MAGIC
# MAGIC - **A.** Lineage is a manual process and must be entered by hand.
# MAGIC - **B.** The job ran on a non-UC-enabled cluster (or wrote via a path that bypassed table registration), so the operation wasn't captured.
# MAGIC - **C.** Lineage only works for tables in the `hive_metastore` catalog.
# MAGIC - **D.** Lineage requires the table to be external, not managed.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. The job ran on a non-UC-enabled cluster (or wrote via a path that bypassed table registration), so the operation wasn't captured.
# MAGIC
# MAGIC **Explanation:** Lineage capture (and audit logging) requires the read/write operation to run on Unity-Catalog-enabled compute. Jobs on legacy/non-UC clusters, or raw file operations that bypass UC table registration, are simply not observed, producing lineage gaps that start mid-chain rather than at the true origin.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 7
# MAGIC
# MAGIC What is the key difference in SCOPE between `information_schema` and the `system` catalog's tables?
# MAGIC
# MAGIC - **A.** information_schema is per-catalog (object structure within one catalog); system tables are metastore/account-wide (operational events across all workspaces).
# MAGIC - **B.** information_schema is account-wide; system tables are per-catalog.
# MAGIC - **C.** They have identical scope and are fully interchangeable.
# MAGIC - **D.** information_schema only exists in the `hive_metastore` catalog.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** A. information_schema is per-catalog (object structure within one catalog); system tables are metastore/account-wide (operational events across all workspaces).
# MAGIC
# MAGIC **Explanation:** `information_schema` is an ANSI-standard metadata schema present inside every catalog, scoped to that catalog's own objects. The `system` catalog is a single Databricks-managed catalog spanning the entire metastore/account, exposing operational telemetry (audit, billing, lineage, query history) across every attached workspace.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 8
# MAGIC
# MAGIC A table has a column tagged `pii_category = 'direct_identifier'`. Is this column now protected from unauthorized access?
# MAGIC
# MAGIC - **A.** Yes - tagging a column as PII automatically applies a column mask.
# MAGIC - **B.** No - tags are metadata/discovery only; enforcement requires a separate mechanism (column mask, row filter, or restrictive GRANTs).
# MAGIC - **C.** Yes, but only for users outside the `pii_admins` group.
# MAGIC - **D.** Tags can only be applied to tables, not columns, so the premise is invalid.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. No - tags are metadata/discovery only; enforcement requires a separate mechanism (column mask, row filter, or restrictive GRANTs).
# MAGIC
# MAGIC **Explanation:** Tags are structured key-value metadata used for classification and discovery (e.g., finding all PII columns via a query), but they carry no enforcement on their own. Actual protection requires attaching a column mask, row filter, and/or tightly scoped GRANTs - a classic exam trap is conflating 'tagged as sensitive' with 'protected'.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 9
# MAGIC
# MAGIC Who should typically OWN a production schema, according to Unity Catalog best practice, and why?
# MAGIC
# MAGIC - **A.** The individual engineer who created it, because ownership should reflect authorship.
# MAGIC - **B.** A group, because ownership tied to an individual user can become orphaned if that user is deactivated/deleted, disrupting delegated administration.
# MAGIC - **C.** The metastore admin, because only admins should ever own anything.
# MAGIC - **D.** Ownership doesn't matter since GRANT/REVOKE works independently of ownership.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. A group, because ownership tied to an individual user can become orphaned if that user is deactivated/deleted, disrupting delegated administration.
# MAGIC
# MAGIC **Explanation:** Ownership grants implicit full control including the ability to grant/revoke others' access without needing explicit GRANTs. Tying this to an individual creates a single point of failure if that person leaves; best practice is to assign ownership to a group so delegated administration survives personnel changes.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam Question 10
# MAGIC
# MAGIC A workspace admin for the `dev` workspace wants to grant a colleague SELECT access to a table in the `prod` catalog, which they do not own and for which they are not a metastore admin. Can they do this purely via their workspace admin role?
# MAGIC
# MAGIC - **A.** Yes - workspace admins have implicit access to grant on any catalog visible to their workspace.
# MAGIC - **B.** No - workspace administration (compute/workspace settings) is decoupled from data governance administration (catalog/schema/table grants); they would need to be the object's owner, hold MANAGE on it, or be a metastore admin.
# MAGIC - **C.** Yes, but only if the prod catalog is bound to the dev workspace.
# MAGIC - **D.** No, because workspace admins can never grant any privilege under any circumstance.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Correct Answer:** B. No - workspace administration (compute/workspace settings) is decoupled from data governance administration (catalog/schema/table grants); they would need to be the object's owner, hold MANAGE on it, or be a metastore admin.
# MAGIC
# MAGIC **Explanation:** Unity Catalog deliberately decouples workspace administration from data governance administration. A workspace admin manages workspace-level settings (clusters, workspace-local entitlements, which catalogs are bound/visible) but has no inherent right to grant privileges on catalogs/schemas/tables they don't own or administer - that requires ownership, delegated MANAGE privilege, or metastore-admin status.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Completion Checklist
# MAGIC
# MAGIC - [ ] Ran all Setup cells successfully
# MAGIC - [ ] Completed Scenarios 1-20 (wrote and ran code in every empty cell, or recorded the MCQ answer/reasoning for theoretical ones)
# MAGIC - [ ] Completed the bonus lineage UI task (20b)
# MAGIC - [ ] Answered all 10 Exam Questions before revealing the provided answers, then compared
# MAGIC - [ ] Noted which scenarios required Free Edition limitations/workarounds vs. true paid-tier gaps, for your own exam-prep reference
# MAGIC
# MAGIC **Nothing from the D4 checklist has been left out**: 3-level namespace, metastore, managed/external tables & volumes, GRANT/REVOKE/SHOW GRANTS, privilege model (SELECT/MODIFY/CREATE/USAGE), ownership, dynamic views, row filters, column masks, lineage, audit logs, tags/comments, information_schema/system tables, PII handling, secrets/service principals/users/groups, workspace vs. account admin - each has at least one hands-on or MCQ scenario above.
# MAGIC