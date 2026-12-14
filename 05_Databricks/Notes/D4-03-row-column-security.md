# D4.3 — Row/Column-Level Security & PII Handling

---

## 1. Why fine-grained security exists

Table-level `GRANT SELECT` is all-or-nothing: either someone sees the whole table or none of it. Real requirements are rarely that binary — e.g., "sales reps can see all orders but only their own region," or "everyone can see the orders table, but only Finance sees the `credit_card_last4` column." UC gives you **two mechanisms**, from older/manual to newer/native:

1. **Dynamic Views** (works everywhere, most flexible, manual SQL) — the "classic" and still very common approach.
2. **Row Filters & Column Masks** (native UC objects, added later, reusable functions attached declaratively to tables) — the modern, DRY approach and the one Databricks is pushing as best practice; heavily represented on current Professional exams.

Know **both** — the exam tests dynamic views as a foundational concept and row filters/column masks as the current recommended implementation.

---

## 2. Dynamic Views

**What:** A view whose `SELECT` statement uses built-in functions that return information about the **querying user** at query time, letting you build conditional logic directly into the view definition.

**Key functions:**
| Function | Returns |
|---|---|
| `current_user()` | Email/username of the querier |
| `is_account_group_member('group_name')` | Boolean — is the querier in this group? |
| `is_member('group_name')` | Legacy workspace-local group check (older, workspace ACL era — prefer `is_account_group_member` under UC) |

### 2.1 Column-level masking with a dynamic view

```sql
CREATE VIEW finance.gold.customers_secure AS
SELECT
  customer_id,
  customer_name,
  CASE
    WHEN is_account_group_member('finance_admins') THEN ssn
    ELSE 'REDACTED'
  END AS ssn,
  email
FROM finance.gold.customers;
```
Grant `SELECT` on the **view**, not the base table, to end users. They query the view; the base table stays locked down (`SELECT` revoked/never granted to them directly).

### 2.2 Row-level filtering with a dynamic view

```sql
CREATE VIEW sales.gold.orders_by_region AS
SELECT *
FROM sales.gold.orders
WHERE region = current_user_region()   -- illustrative custom mapping function
   OR is_account_group_member('global_sales_admins');
```
In practice the region-to-user mapping is usually done via a **lookup table** joined against `current_user()`:
```sql
CREATE VIEW sales.gold.orders_by_region AS
SELECT o.*
FROM sales.gold.orders o
JOIN sales.gold.user_region_map m
  ON m.user_email = current_user()
WHERE o.region = m.region
   OR is_account_group_member('global_sales_admins');
```

**Edge cases:**
1. **Users must NOT have direct `SELECT` on the base table**, or they can simply bypass the view entirely by querying the table directly. The view only enforces security if it's the *only* granted access path. This is the #1 exam trap for this topic.
2. Dynamic views **don't automatically appear in lineage as "masking" logic** the way native row filters/column masks do — lineage shows the view as just another dependent object; the masking intent is buried in SQL, not a first-class governance artifact. This is exactly the shortfall the newer native features fix.
3. Performance: predicate pushdown can be affected — filtering happens in the view's `WHERE`/`CASE`, which Spark's optimizer will *usually* still push down efficiently into Delta's file pruning, but a poorly written join-based row-level view (like the lookup-table pattern above) can force a join before filtering completes if not carefully written — worth mentioning as a design consideration, not typically a hard exam gotcha.
4. Every downstream consumer (BI tool, ad hoc SQL, another pipeline) must query the **view name**, not the table name — a naming/discovery convention burden that native row filters/column masks eliminate (because those attach directly to the table; the table name itself stays the single access point).

---

## 3. Row Filters (native UC feature)

**What:** A **UC function** (SQL or Python UDF registered in UC) that returns a `BOOLEAN`, attached to a table via `ALTER TABLE ... SET ROW FILTER`. Unlike a dynamic view, the base table itself enforces the filter — every query against the table (regardless of tool: notebook, SQL editor, BI tool, JDBC) automatically has the filter applied, transparently.

**Syntax pattern:**
```sql
-- 1. Define the filter function (takes table columns as parameters, returns BOOLEAN)
CREATE FUNCTION sales.gold.region_filter(region STRING)
RETURN is_account_group_member('global_sales_admins') OR region = current_user_region();

-- 2. Attach it to the table
ALTER TABLE sales.gold.orders
SET ROW FILTER sales.gold.region_filter ON (region);
```
From this point, `SELECT * FROM sales.gold.orders` **automatically** filters rows for every user/tool — there's no separate "secure view" to remember to query, and no risk of bypassing it by hitting the base table (because the base table itself now enforces it).

**To remove:**
```sql
ALTER TABLE sales.gold.orders DROP ROW FILTER;
```

**Why this is the modern/preferred approach (exam angle):** It solves dynamic views' #1 flaw — there's no "unsecured base table" to accidentally query, because the base table *is* the secured object now. It's also reusable: the same filter function can be attached to multiple tables.

---

## 4. Column Masks (native UC feature)

**What:** Same mechanism as row filters, but the function returns a **transformed value for a specific column** instead of a boolean row-inclusion decision.

```sql
-- 1. Define the mask function (input type must match column type; output type must match too)
CREATE FUNCTION finance.gold.mask_ssn(ssn STRING)
RETURN CASE
  WHEN is_account_group_member('finance_admins') THEN ssn
  ELSE 'XXX-XX-' || RIGHT(ssn, 4)
END;

-- 2. Attach it to the column
ALTER TABLE finance.gold.customers
ALTER COLUMN ssn SET MASK finance.gold.mask_ssn;
```

To remove:
```sql
ALTER TABLE finance.gold.customers ALTER COLUMN ssn DROP MASK;
```

**Edge cases for row filters/column masks:**
1. The filter/mask **function itself is a governed UC object** — you `GRANT EXECUTE` on it if others need to reference/manage it, and its **definition change is itself an auditable, lineage-tracked event** (unlike editing a view's SQL, which is a DDL change on the view object but doesn't carry the same "this is a security control" semantic weight in the UI).
2. You can combine multiple column masks and one row filter on the same table (one row filter per table max; potentially one mask per column, multiple columns can each have their own mask).
3. Function signature must match exactly: a row filter function's parameter list must correspond to real columns of the table (by name and compatible type) in the exact order referenced in `ON (...)`; a column mask function must accept the column's type and return the **same type** (you can't turn an `INT` into a `STRING` mask output — cast within the function to a same-typed sentinel, e.g., masking an `INT` SSN-like field to `-1`, not `'REDACTED'`).
4. Row filters/masks apply **regardless of the querying engine** (Databricks SQL, notebooks, JDBC/ODBC from Power BI/Tableau) as long as it goes through UC — this "any tool" enforcement is precisely the point, and a common exam distinction vs. dynamic views (which only protect the view path, not the base table).
5. Performance: Databricks documents that row filters/masks may disable certain file-skipping/optimization paths in edge cases since predicates depend on runtime user context rather than static values — understand this as a *trade-off*, not a blocker.
6. **Lineage still shows the underlying table as the source** for anything built on it — row filters/masks don't hide the table's existence or schema from lineage graphs, only its *data contents* from unauthorized queriers. Don't confuse "governs data visibility" with "hides object existence" — those are different (see D4.4 on lineage).

---

## 5. PII Handling — Theoretical Framework

**What "PII handling" means for the exam:** A cross-cutting practice, not a single feature — the exam expects you to **combine** the mechanisms above into a coherent strategy:

1. **Classification**: Tag columns/tables containing PII using **tags** (see D4.4) — e.g., `tag: pii_category=direct_identifier` on an `ssn` column, `pii_category=quasi_identifier` on `zip_code`/`date_of_birth`. Tags make PII **discoverable** for audits ("find every column tagged PII") even before any masking is applied.
2. **Minimization at ingestion**: Prefer not landing raw PII into bronze if it's not needed downstream at all; if required for reconciliation, isolate it into a narrow, tightly-permissioned bronze table rather than spreading it across many tables.
3. **Masking/filtering at the point of broadest consumption**: Apply column masks on gold-layer PII columns (using row filters/column masks as in §3-4) so the vast majority of consumers (BI, analytics) see masked values by default, with only a small `pii_admins`-type group seeing raw values.
4. **Access via least privilege** (D4.2): PII-bearing schemas/tables get the tightest `GRANT` lists in the whole catalog; service principals used for downstream export jobs should be scoped narrowly (a job that only needs aggregate revenue shouldn't have `SELECT` on a table containing raw SSNs even if convenient).
5. **Audit**: Every read of a PII table is captured in **audit logs / system tables** (D4.4) — "who accessed this PII table and when" should be answerable from `system.access.audit` (illustrative table name; conceptually this is what's tested — the real system table is under the `system.access` schema).
6. **Compliance frameworks referenced conceptually** (GDPR "right to be forgotten" → need a `DELETE`/`MERGE` capability on Delta tables to actually remove a person's records, which Delta supports natively unlike append-only formats; HIPAA/CCPA — the exam won't test law specifics, just that you understand *why* masking + audit + minimization work together).

**Free Edition / local note:**
- **Dynamic views**: fully practicable on Free Edition — no special account features needed, pure SQL.
- **Row filters & column masks**: fully practicable on Free Edition (this is a metastore/SQL feature, not tied to a paid workspace tier), **as long as** your Free Edition SQL warehouse/cluster runtime version supports it (row filters/column masks require a sufficiently recent Databricks Runtime — verify via `SELECT current_version()`/DBR notes if a statement errors with "not supported"). If your Free Edition compute is on an older/serverless-only runtime that lacks the feature, treat this section theoretically and revisit once available.
- **Local PySpark:** No UC, so no native row filters/column masks and no `is_account_group_member()`. You can *simulate the row-filtering pattern in plain PySpark* for practice with the DataFrame API (`df.filter(df.region == current_user_region)`), which is useful for understanding predicate logic, but it is not governance — anyone with the DataFrame reference can `df.filter()` it away; there's no enforcement layer locally.

Continue to **D4-04-lineage-audit-system-tables.md** for lineage, audit logs, tags/comments, and Information Schema/system tables.
