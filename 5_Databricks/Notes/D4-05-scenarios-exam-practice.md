# D4.5 — Worked Scenarios (Exam-Style Practice)

These five tasks map directly to the D4 objective line: *"Design a catalog/schema structure; grant least-privilege access; build a row-filter/column-mask view; trace lineage for a table; explain a PII-handling approach."* Work through each — they're written to be **doable hands-on in Databricks Free Edition** unless flagged otherwise.

---

## Task 1 — Design a Catalog/Schema Structure

**Scenario:** A retail company has three environments (dev/staging/prod) and follows the medallion architecture (bronze/silver/gold) for a `sales` domain and a `marketing` domain.

**Design:**
```
Metastore (1, account-wide)
├── dev
│   ├── sales   (bronze, silver, gold schemas)
│   └── marketing (bronze, silver, gold schemas)
├── staging
│   ├── sales
│   └── marketing
└── prod
    ├── sales
    └── marketing
```

**Naming convention applied:**
- Catalog = environment (`dev`, `staging`, `prod`) — this is the **environment-first** pattern, one of two valid industry patterns.
- Alternative valid pattern: catalog = domain (`sales`, `marketing`), schema = `env_layer` (e.g., `prod_gold`) — the **domain-first** pattern, used when environments per domain need independent lifecycle/ownership. Know both; state your assumption if the exam scenario doesn't specify which the org prefers.
- Schema = medallion layer (`bronze`, `silver`, `gold`) inside each domain, `snake_case`.
- Tables inside: `snake_case`, prefixed by convention where useful: `dim_` for dimensions, `fct_` for facts, `stg_` for staging/bronze-adjacent, `raw_` for landing-zone bronze tables.

**Why environment-first wins for most orgs:** it makes **workspace-catalog binding** trivial — bind the `dev` catalog only to the dev workspace, `prod` catalog only to the prod workspace — enforcing environment isolation at the exact same boundary as your compute isolation, mirroring how you'd separate ADF environments via separate Data Factory instances/resource groups per env.

**Hands-on (Free Edition):**
```sql
CREATE CATALOG IF NOT EXISTS dev;
CREATE SCHEMA IF NOT EXISTS dev.sales_bronze COMMENT 'Raw landing zone for sales domain';
CREATE SCHEMA IF NOT EXISTS dev.sales_silver COMMENT 'Cleaned/conformed sales data';
CREATE SCHEMA IF NOT EXISTS dev.sales_gold COMMENT 'Curated, BI-ready sales marts';
```
(Free Edition typically gives you one workspace/metastore, so you're simulating multiple "environments" as catalogs within the same sandbox — fully fine for practicing the DDL and mental model.)

---

## Task 2 — Grant Least-Privilege Access

**Scenario:** `sales_analysts` group needs read-only access to `dev.sales_gold`. `sales_etl_sp` (a service principal) needs full read/write across all three sales layers. Nobody outside these two principals should see anything in the sales domain by default.

```sql
-- Analysts: read-only, gold only
GRANT USAGE ON CATALOG dev TO `sales_analysts`;
GRANT USAGE ON SCHEMA dev.sales_gold TO `sales_analysts`;
GRANT SELECT ON SCHEMA dev.sales_gold TO `sales_analysts`;

-- ETL service principal: full lifecycle, all layers
GRANT USAGE ON CATALOG dev TO `sales_etl_sp`;
GRANT USAGE ON SCHEMA dev.sales_bronze TO `sales_etl_sp`;
GRANT USAGE ON SCHEMA dev.sales_silver TO `sales_etl_sp`;
GRANT USAGE ON SCHEMA dev.sales_gold TO `sales_etl_sp`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA dev.sales_bronze TO `sales_etl_sp`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA dev.sales_silver TO `sales_etl_sp`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA dev.sales_gold TO `sales_etl_sp`;

-- Verify
SHOW GRANTS ON SCHEMA dev.sales_gold;
SHOW GRANTS TO `sales_analysts`;
```

**Verification discipline (this is the exam-tested habit):** after granting, always `SHOW GRANTS` at **every level** (catalog, schema, table) for the principal in question — because a stray earlier grant at a different level (e.g., someone previously ran `GRANT SELECT ON TABLE dev.sales_bronze.raw_orders TO sales_analysts`) would silently violate your "gold only" intent, and neither `SHOW GRANTS ON SCHEMA dev.sales_gold` nor a mental review of *your own* statements would reveal it — you have to check the object that might be over-exposed directly.

---

## Task 3 — Build a Row-Filter / Column-Mask View

**Scenario:** `dev.sales_gold.orders` has a `region` column and a `customer_email` column. Sales reps should only see orders from their own region, and should see emails masked unless they're in `sales_managers`.

**Approach A — Native row filter + column mask (preferred, modern):**
```sql
-- Region-to-user mapping table (small reference table, itself access-controlled)
CREATE TABLE dev.sales_gold.rep_region_map (
  user_email STRING,
  region STRING
);

-- Row filter function
CREATE FUNCTION dev.sales_gold.region_row_filter(region STRING)
RETURN
  is_account_group_member('sales_managers')
  OR region IN (
      SELECT m.region FROM dev.sales_gold.rep_region_map m
      WHERE m.user_email = current_user()
  );

ALTER TABLE dev.sales_gold.orders
SET ROW FILTER dev.sales_gold.region_row_filter ON (region);

-- Column mask function
CREATE FUNCTION dev.sales_gold.mask_email(customer_email STRING)
RETURN CASE
  WHEN is_account_group_member('sales_managers') THEN customer_email
  ELSE regexp_replace(customer_email, '^(.).*(@.*)$', '$1***$2')
END;

ALTER TABLE dev.sales_gold.orders
ALTER COLUMN customer_email SET MASK dev.sales_gold.mask_email;
```
Now `SELECT * FROM dev.sales_gold.orders` behaves correctly for every principal, through every tool, with no separate "secure view" to remember.

**Approach B — Dynamic view (fallback if your Free Edition runtime doesn't support native row filters/masks):**
```sql
CREATE VIEW dev.sales_gold.orders_secure AS
SELECT
  order_id,
  region,
  CASE WHEN is_account_group_member('sales_managers')
       THEN customer_email
       ELSE regexp_replace(customer_email, '^(.).*(@.*)$', '$1***$2')
  END AS customer_email,
  amount
FROM dev.sales_gold.orders o
WHERE is_account_group_member('sales_managers')
   OR region IN (SELECT region FROM dev.sales_gold.rep_region_map WHERE user_email = current_user());

-- Then: grant SELECT on the view only, REVOKE/never-grant SELECT on the base table to reps
GRANT SELECT ON VIEW dev.sales_gold.orders_secure TO `sales_reps`;
```

**Try it yourself:** run `SHOW SCHEMAS IN system;` and attempt the `CREATE FUNCTION ... SET ROW FILTER` syntax on Free Edition. If it errors as unsupported on your current cluster/warehouse runtime, fall back to Approach B and note the exam still expects you to know Approach A's syntax by heart.

---

## Task 4 — Trace Lineage for a Table

**Scenario:** `dev.sales_gold.fct_sales_daily` looks wrong. Trace where its data came from.

**Steps (Catalog Explorer UI):**
1. Navigate to `dev` → `sales_gold` → `fct_sales_daily` in Catalog Explorer.
2. Open the **Lineage** tab → **Upstream** view shows the direct parent(s), e.g., `dev.sales_silver.orders_cleaned`, and one more hop back typically reaches `dev.sales_bronze.raw_orders`.
3. Click into **column-level lineage** for the suspect column (e.g., `total_revenue`) to see exactly which upstream columns and which notebook/job/DLT pipeline computed it.
4. Check the **Notebook/Job** node in the graph — click through to see the actual code that ran the transformation, and cross-reference **run history** (job run timestamps) against when the bad data likely appeared.
5. Cross-check with `system.access.audit` (if enabled) filtering `action_name` for write/`generateTemporaryTableCredential`/job-run events on this table around the suspected time window, to confirm *which run* wrote the bad values and *which identity* (service principal vs. an ad hoc notebook run by a human) executed it.

**SQL-native alternative (if `system.lineage` schema is enabled):**
```sql
SELECT source_table_full_name, target_table_full_name, source_type, target_type
FROM system.lineage.table_lineage
WHERE target_table_full_name = 'dev.sales_gold.fct_sales_daily';
```

**Key exam point to state explicitly in an answer:** lineage is only reliable if every hop in the chain ran on **UC-enabled compute** — if `raw_orders` was written by a job on a non-UC legacy cluster, the graph will show a **gap** (lineage starting mid-chain), which itself is a diagnostic clue ("this table's true origin predates UC-governed writes, or was written by non-UC compute — check job cluster configs").

---

## Task 5 — Explain a PII-Handling Approach

**Model answer (concise, structured — this is how to answer this exact question type on the exam):**

> "First, **classify**: tag every column containing PII with a structured tag (e.g., `pii_category=direct_identifier` for SSN/email, `quasi_identifier` for ZIP/DOB), so PII is discoverable via `information_schema`/`system` table queries without manual table-by-table review.
>
> Second, **minimize**: avoid landing unnecessary PII into bronze at all; where required, isolate it in narrowly-scoped tables rather than spreading it across the domain.
>
> Third, **enforce** using native **column masks** on PII columns and **row filters** where row-level restriction also applies, attached directly to the base table so protection holds regardless of which tool queries it — BI, notebook, or JDBC — with only a small `pii_admins`-equivalent group seeing unmasked values.
>
> Fourth, **least-privilege grants**: PII-bearing schemas get the tightest `GRANT` lists in the catalog; every service principal is scoped to only what its job needs, never blanket `ALL PRIVILEGES`.
>
> Fifth, **audit**: rely on `system.access.audit` (or exported diagnostic logs in production) to answer 'who accessed this PII table and when' for compliance reporting, and treat any change to a mask/filter function definition itself as a security-relevant, auditable event.
>
> This combination — classify, minimize, enforce, restrict, audit — is defense-in-depth: no single control is the only thing standing between PII and an unauthorized reader."

**Free Edition / local caveat to mention if asked in a hands-on context:** classification (tags), enforcement (masks/filters), and least-privilege grants are all fully practicable on Free Edition; only the **cloud-native audit log export and multi-workspace/account-level administration** pieces are theory-only without a paid multi-workspace account — say so explicitly if a scenario asks you to "set up" the audit pipeline itself rather than query `system.access.audit`.
