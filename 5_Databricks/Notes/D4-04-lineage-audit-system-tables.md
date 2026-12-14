# D4.4 — Lineage, Audit Logs, Tags/Comments, Information Schema & System Tables

---

## 1. Data Lineage in Catalog Explorer

**What:** Unity Catalog **automatically captures lineage** — table-to-table, column-to-column, and even to/from notebooks, jobs, Delta Live Tables (DLT) pipelines, and dashboards — with **zero configuration**. Lineage is captured at **runtime**, by observing actual Spark read/write operations, not by statically parsing SQL/code ahead of time.

**Why:** Answers "if I change this column, what breaks downstream?" and "where did this suspicious value in the gold table originate?" — critical for both **impact analysis** (change management) and **root-cause/debugging** (data quality incidents), and for **compliance** (proving where PII flows).

**Where you see it:** Catalog Explorer → select a table → **Lineage** tab, showing:
- **Table-level lineage**: upstream/downstream tables as a graph
- **Column-level lineage**: click a specific column to see exactly which upstream columns fed it (e.g., `gold.orders.total_amount` traces back to `silver.orders.price * silver.orders.qty`)
- **Notebook/Job/Workflow lineage**: which notebook or job wrote/read the table
- **Dashboard lineage**: which dashboards query it (only if the dashboard also runs under UC-governed compute/SQL warehouses)

**Edge cases:**
1. Lineage is captured **only for operations executed on UC-enabled compute** (a cluster/SQL warehouse with UC enabled, i.e., **Unity Catalog access mode**). Reads/writes on a **non-UC (legacy "No isolation shared" / non-UC) cluster**, or via the `hive_metastore` catalog bridge, or via raw file I/O that bypasses table registration, are **not captured** in lineage. This is a very commonly tested gap: "why is lineage missing for this table?" → likely answer: it was written by a job running on a non-UC cluster.
2. Lineage requires actual **query execution** — it's not derived from just the DDL/schema; a table that's defined but never actually read/written from won't show connections until something runs against it.
3. Lineage retention: lineage data has a **default retention window** — very old lineage events can age out (exact retention has changed across Databricks releases; conceptually know that lineage is not infinite/eternal by default, similar to log retention).
4. Column-level lineage works well for straightforward transformations (`SELECT`, simple expressions) but **complex UDFs or highly dynamic SQL (e.g., `EXECUTE IMMEDIATE`, heavy use of `foreachBatch` with imperative logic) may not fully resolve column-level lineage** — table-level lineage is more robust than column-level in edge cases.
5. Lineage crosses **workspace boundaries** as long as all workspaces share the same metastore — this is one of UC's headline advantages over per-workspace Hive metastores (which had zero cross-workspace lineage).

---

## 2. Audit Logs

**What:** Every **governance-relevant action** — logins, GRANT/REVOKE, table reads/writes, cluster creation, notebook access, permission changes, DBSQL queries — is captured as an **audit log event**. Under UC, this includes **data access events at the table level**, which was much harder to get consistently pre-UC.

**Two ways audit data reaches you:**
1. **Diagnostic logging → cloud-native log delivery**: Databricks can be configured (account-console, paid-tier feature) to continuously export audit logs to your cloud's logging service (Azure: **Log Analytics/Event Hub/Storage Account**; AWS: S3/CloudTrail-style delivery). Given your ADF/Azure background: this is conceptually identical to configuring **Diagnostic Settings** on an Azure resource to stream to a Log Analytics workspace — same idea, applied to Databricks account-level events.
2. **System Tables (modern, UC-native, queryable via SQL)**: `system.access.audit` — a **queryable Delta table** exposing audit events **directly in SQL**, no external log pipeline needed. This is the newer, much more DE-friendly approach and the one most emphasized on current exams.

```sql
SELECT event_time, user_identity, action_name, request_params
FROM system.access.audit
WHERE action_name = 'grantPermissions'
ORDER BY event_time DESC;
```

**Why both exist:** the account-console/diagnostic-logging path is for **long-term retention, SIEM integration, and compliance archiving outside Databricks**; the `system.access.audit` table is for **ad hoc, SQL-native investigation directly by data engineers/security teams** without needing a separate log pipeline.

**Edge cases:**
1. Enabling **cloud-native diagnostic log delivery is an account-admin, typically paid-tier** configuration (requires account console access + a cloud storage/log destination) — **not available on Free Edition**. Understand it theoretically.
2. `system` tables require the **`system` catalog to be enabled/attached** to your metastore (usually on by default in modern workspaces, including Free Edition) — but individual system schemas (e.g., `system.access`, `system.billing`, `system.lineage`) may need to be **explicitly enabled** by an admin (`ENABLE SCHEMA system.access` conceptually, or via account console toggle) and may have a **short retention window on Free/lower tiers** vs. longer retention on paid tiers.
3. Audit log **completeness depends on UC-enabled compute** just like lineage — actions on non-UC clusters may not be fully captured in `system.access.audit`.
4. `SHOW GRANTS` (D4.2) shows **current state**; `system.access.audit` shows **historical events (who changed what, when)** — a common exam distinction ("if you need to know who *removed* a grant last Tuesday, `SHOW GRANTS` won't tell you — query the audit log").

---

## 3. Tags and Comments

**What — Comments:** Free-text documentation attached to catalogs, schemas, tables, columns, functions — pure human-readable metadata, no governance logic attached.
```sql
COMMENT ON TABLE finance.gold.customers IS 'Curated customer dimension, refreshed daily at 2am UTC.';
ALTER TABLE finance.gold.customers ALTER COLUMN ssn COMMENT 'PII - direct identifier, US SSN format.';
```

**What — Tags:** **Structured key-value metadata** attached to objects (catalog, schema, table, column, volume) used for **classification, discovery, and automation** — e.g., cost attribution, PII classification, data-quality tier.
```sql
ALTER TABLE finance.gold.customers SET TAGS ('pii' = 'true', 'data_owner' = 'finance_team');
ALTER TABLE finance.gold.customers ALTER COLUMN ssn SET TAGS ('pii_category' = 'direct_identifier');

-- Remove
ALTER TABLE finance.gold.customers UNSET TAGS ('pii');
```

**Why tags matter beyond documentation:** Tags are **queryable** (via `information_schema`/system tables — see below), enabling governance automation: *"find every column across the entire metastore tagged `pii_category = direct_identifier` and confirm each has a column mask attached"* — this is a real audit workflow, and increasingly a tested scenario ("how would you audit PII coverage across the org?" → tag + system-table query, not manual table-by-table inspection).

**Edge case:** Tags and comments are **metadata only** — setting a tag `pii=true` does **not** itself apply any masking or access restriction. This is a common exam trap: tagging is *documentation/discovery*, enforcement is a *separate step* (row filters/column masks/grants). Don't conflate "tagged as sensitive" with "protected."

---

## 4. Information Schema & System Tables

Two related-but-distinct metadata query surfaces exist — know the difference.

### 4.1 `information_schema`

**What:** A **schema present in every catalog** (`<catalog>.information_schema`) exposing **ANSI-standard metadata views** about objects *within that catalog* — tables, columns, schemas, views, routines, privileges (`information_schema.tables`, `information_schema.columns`, `information_schema.table_privileges`, etc.). This is standard SQL, not Databricks-specific — same concept exists in PostgreSQL, MySQL, SQL Server.

```sql
SELECT table_schema, table_name
FROM prod.information_schema.tables
WHERE table_schema = 'gold';

SELECT column_name, data_type, comment
FROM prod.information_schema.columns
WHERE table_name = 'customers';
```

Scope: **per-catalog** — you query `prod.information_schema...`, `dev.information_schema...` separately; there's no single cross-catalog `information_schema`.

### 4.2 `system` catalog / System Tables

**What:** A **single, account/metastore-wide, Databricks-managed catalog** (`system`) exposing **operational telemetry** across every workspace attached to the metastore — audit events, billing/usage, lineage, job run history, cluster events, query history — as **regular queryable Delta tables**, refreshed continuously.

Key schemas to know (conceptually, don't need to memorize every table):
| Schema | Contents |
|---|---|
| `system.access` | Audit logs, grants history |
| `system.billing` | Usage/consumption records (DBUs, list price) |
| `system.compute` | Cluster/warehouse events |
| `system.lineage` | Queryable lineage (table & column level) as SQL tables, complementing the Catalog Explorer UI |
| `system.query` | Query history across SQL warehouses |
| `system.marketplace` | Databricks Marketplace listing/usage events (if used) |

**Why the two are different (core exam distinction):**
| | `information_schema` | `system` tables |
|---|---|---|
| Scope | One catalog at a time | Whole metastore/account |
| Content | Object *structure* (schema metadata) | Operational *events* (who/when/how much) |
| Standard | ANSI SQL standard | Databricks-proprietary |
| Typical use | "What columns does this table have? Who has privileges on it *right now*?" | "Who read this table last month? What did this cluster cost? What's the lineage history?" |

**Edge cases:**
1. `information_schema.table_privileges` shows **current** grants — same "point in time" caveat as `SHOW GRANTS`; for historical grant changes, use `system.access.audit`.
2. Some `system` schemas must be **explicitly enabled** per metastore by an admin before data starts flowing (they're not always on by default depending on workspace creation date/tier) — if a query against a `system.*` table returns empty/errors with "schema not enabled," that's the likely cause, not a bug in your query.
3. `system` tables themselves are **Delta tables you can `SELECT` from like any other** — but they are **read-only**; you cannot `INSERT`/write to them.
4. Billing/usage system tables (`system.billing.usage`) reflect **list pricing and consumption** — meaningful cost analysis is a **paid-tier concept** (Free Edition has no real billing to analyze, though the table structure/schema is the same) — understand the schema and query pattern theoretically if your Free Edition environment shows minimal/no data here.

**Free Edition / local note:**
- Lineage (Catalog Explorer UI): **fully practicable** on Free Edition — create two tables, one derived from the other via a notebook on UC-enabled compute, and watch the lineage graph populate. Great hands-on exercise.
- `information_schema`: **fully practicable**, standard SQL, no special tier needed.
- `system.access.audit` / other system tables: **may be practicable** on Free Edition depending on whether those schemas are enabled for your account by default — try `SHOW SCHEMAS IN system;` first. If access is restricted, learn the table names/columns/use-cases theoretically — this is exactly the kind of thing that's a **paid/enterprise-tier admin toggle** in real orgs.
- Cloud-native diagnostic log export (Log Analytics/CloudTrail-style): **not available on Free Edition** (account-console, paid-tier admin feature) — theoretical only, but conceptually map it to Azure Diagnostic Settings since you already know that from ADF/Azure.
- **Local PySpark:** none of this exists — no lineage graph, no audit logs, no system catalog, no information_schema beyond Spark's own `SHOW TABLES`/`DESCRIBE` (which is not UC's `information_schema` — same *name*, much smaller scope: local Spark's built-in `information_schema` only reflects your local session's Hive/in-memory catalog, no lineage/audit/tags at all).

Continue to **D4-05-scenarios-exam-practice.md** for the five worked "design/explain" tasks tying every subtopic together.
