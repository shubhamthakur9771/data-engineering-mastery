# D4.1 — Unity Catalog Fundamentals

> Exam weight reminder: Governance is ~15% of Associate; split as Security/Compliance (10%) + Governance (7%) = 17% of Professional. This is the highest-leverage topic per hour of study for Professional.

---

## 1. What is Unity Catalog (UC)?

**What:** Unity Catalog is Databricks' unified governance layer for data and AI assets (tables, views, volumes, functions, ML models) across all workspaces attached to a single **metastore**. It replaces the legacy Hive metastore's per-workspace, table-only model with one account-level catalog of everything.

**Why it exists:** Before UC, every workspace had its own Hive metastore. A "sales" database in Workspace A had no relationship to "sales" in Workspace B — you couldn't grant cross-workspace access, there was no lineage across workspaces, and permissions were table/view ACLs bolted on with no first-class column/row security. UC solves:
- Centralized identity (one place to grant access, not N metastores)
- Fine-grained access control (down to row/column level)
- Automatic lineage across tables, columns, jobs, dashboards, notebooks
- Auditing of every access
- Discoverability (data catalog / search)
- Governance for non-tabular assets too: files (volumes), ML models, functions

**Where else this concept appears (industry parallels):**
- AWS Lake Formation (governance layer over Glue Catalog + S3)
- Azure Purview / Microsoft Fabric OneLake governance (you already know ADF — think of UC as combining **Azure Purview's cataloging/lineage** + **ADLS Gen2 ACLs/RBAC** + **SQL GRANT statements**, all in one control plane)
- Snowflake's single global namespace with RBAC — UC's 3-level namespace is conceptually identical to Snowflake's `database.schema.table`

---

## 2. The 3-Level Namespace: `catalog.schema.table`

**What:** Every securable data object is addressed as:

```
<catalog>.<schema>.<table_or_view_or_function_or_volume>
```

Compare to Hive metastore's 2-level `database.table` (here "database" and "schema" are synonyms in Databricks — `CREATE SCHEMA` and `CREATE DATABASE` do the same thing under UC).

**Hierarchy (top to bottom):**

```
Metastore (1 per region per account, account-level)
 └── Catalog (top-level container, e.g. environment or business unit)
      └── Schema (a.k.a. Database — logical grouping, e.g. per domain/team)
           └── Table / View / Volume / Function / Model
```

**Industry-standard naming convention** (what you'll see in real Databricks shops and should use on the exam and in projects):
- **Catalog** = environment or business domain: `dev`, `stg`/`staging`, `prod`, or `finance`, `marketing` — sometimes combined: `prod_finance`
- **Schema** = medallion layer or subject area: `bronze`, `silver`, `gold`, or `sales`, `customer_360`
- **Table** = `snake_case`, descriptive, plural nouns: `orders`, `dim_customer`, `fct_sales_daily`
- Avoid catalog/schema/table names with spaces, mixed case ambiguity, or reserved words. Use `snake_case` everywhere (Databricks/Spark SQL identifiers are case-insensitive by default unless you quote them with backticks).

**Fully qualified reference example:**
```sql
SELECT * FROM prod.gold.fct_sales_daily;
```

If you don't fully qualify, Spark SQL resolves using session-level `CATALOG` and `SCHEMA` context (like `USE CATALOG prod; USE SCHEMA gold;`), similar to how you'd `USE DATABASE` in Hive — but now there's an extra level to set.

**Edge cases / gotchas:**
1. **Two special catalogs exist automatically**: `hive_metastore` (a pass-through/bridge to your workspace's legacy Hive metastore — read-only bridge for migration) and `samples` (Databricks-provided sample datasets). Neither behaves like a normal UC catalog for permission purposes — `hive_metastore` uses legacy table ACLs or no ACLs at all depending on your workspace config, NOT UC's privilege model.
2. **`system` catalog** — a built-in, UC-managed catalog exposing audit logs, billing, lineage, etc. as queryable tables (see D4.4). You cannot create objects in it; it's read-only, Databricks-managed.
3. Name resolution ambiguity: if you only say `SELECT * FROM schema.table` without a catalog, Spark uses the **current catalog** in session state — a common bug source when notebooks assume a default catalog that differs across workspaces. Always explicitly `USE CATALOG` at the top of production notebooks/jobs, or fully qualify every reference.
4. Catalog and schema names, like tables, must be unique within their parent scope, and identifiers >3 levels deep don't exist — you cannot nest catalogs inside catalogs.

---

## 3. Metastore

**What:** The metastore is the **top-level container for metadata** in Unity Catalog — one metastore is created per region, per Databricks account, and workspaces are then "attached" to it. It stores:
- Catalog/schema/table definitions and metadata
- Permission (ACL) records
- Lineage graph
- Audit-relevant metadata (not the raw audit logs themselves — those go through diagnostic logging/system tables)

It does **not** store your actual data — table data still lives in cloud object storage (ADLS Gen2, S3, GCS). The metastore stores pointers + schema + governance metadata. This is the same conceptual split you already know from ADF: metadata (pipeline JSON definitions) vs data (files in ADLS) are separate.

**Metastore root storage location:** When a metastore is created, it's assigned a **default storage location** in cloud storage. Any catalog/schema/table that doesn't specify its own storage location inherits and writes under this root — this is what backs **managed tables** (see below).

**Where else:** Directly analogous to the **Hive Metastore (HMS)** you may have touched via Databricks/Spark before, or to **AWS Glue Data Catalog**. The key upgrade: one UC metastore serves *all* workspaces in a region for an account, vs. one HMS per workspace.

**Free Edition / local note:**
- On **Databricks Free Edition**, a Unity Catalog metastore is auto-provisioned for you — you don't manually create/assign one (metastore creation/assignment is normally an **account-admin, paid-tier** operation done once via the account console). Free Edition gives you a ready-made single-user metastore so you can practice catalog/schema/table/grant syntax, but you *cannot* practice true **multi-workspace metastore attachment**, cross-region metastore behavior, or account-console-level metastore creation — that's paid/enterprise-plan territory. For the exam, understand it theoretically: one metastore → many workspaces → workspace admin manages catalog bindings; account admin manages metastore-to-workspace assignment.
- **Local PySpark (no Databricks):** There is no Unity Catalog at all locally — local Spark uses its own in-process/derby or Hive metastore (or none, if you just use DataFrames without `saveAsTable`). You *cannot* replicate UC's governance model locally. Practice UC syntax only on Free Edition; use local PySpark for pure transformation/ETL logic practice.

---

## 4. Managed Tables vs. External Tables (and Volumes)

This is one of the most heavily tested distinctions.

### 4.1 Managed Tables

**What:** A table whose **data files AND metadata are both fully controlled by Unity Catalog**. You don't specify a storage `LOCATION` — Databricks picks one under the metastore's (or catalog's or schema's) managed storage root.

```sql
CREATE TABLE prod.gold.orders (
  order_id BIGINT,
  order_date DATE,
  amount DECIMAL(10,2)
)
USING DELTA;
-- no LOCATION clause => managed table
```

**Behavior:**
- Format is **always Delta** by default in UC-managed tables (you *can* technically use other formats, but Delta is the default and the one the exam assumes unless stated otherwise).
- `DROP TABLE` **deletes both the metadata AND the underlying data files**. This is the single most-tested fact about managed tables.
- Databricks handles file layout, and features like **Predictive Optimization** (auto `OPTIMIZE`/`VACUUM`) work seamlessly because Databricks owns the storage path.
- Storage path is Databricks-generated, opaque, UUID-based — you're not meant to browse it directly in cloud storage.

### 4.2 External Tables

**What:** A table where **only metadata is registered in UC; data lives at a path you specify** in cloud storage that you (or another system) manage.

```sql
CREATE TABLE prod.gold.orders_ext (
  order_id BIGINT,
  order_date DATE,
  amount DECIMAL(10,2)
)
USING DELTA
LOCATION 'abfss://data@mystorage.dfs.core.windows.net/gold/orders/';
```

**Behavior:**
- `DROP TABLE` **removes only the metadata/registration from UC — the actual data files are NOT deleted.** This is the mirror-image tested fact.
- Requires an **External Location** + **Storage Credential** to be configured first (UC's abstraction for "I trust this cloud path, accessed via this managed identity/service principal").
- Used when: data must be shared with non-Databricks tools, data is produced by another pipeline (e.g., an **ADF copy activity landing raw files**, or an existing data lake structure you're onboarding into governance without moving data), or you need control over exact file paths for compliance/retention reasons.

**Storage Credential & External Location — supporting concepts:**
- **Storage Credential**: an object wrapping a cloud IAM identity (e.g., Azure **service principal** or **managed identity**, AWS IAM role) that UC uses to actually authenticate to cloud storage. Nobody queries a Storage Credential directly — it's plumbing.
- **External Location**: a named UC object binding a **storage credential** to a specific URL/path prefix (e.g., `abfss://container@account.dfs.core.windows.net/path/`), with its own grantable permissions (`CREATE EXTERNAL TABLE`, `READ FILES`, `WRITE FILES`). This lets admins say "this service principal may only be used for this specific path," least-privilege at the storage layer, decoupled from any specific table.

### 4.3 Volumes (governance for non-tabular files)

**What:** Volumes are UC's governed abstraction for **non-tabular files** — arbitrary files (CSVs, images, PDFs, model checkpoints, JARs) that don't fit the table/row model but still need catalog.schema-level governance, grants, and lineage.

```
/Volumes/<catalog>/<schema>/<volume_name>/<path/to/file>
```

Just like tables, volumes come in two flavors:
- **Managed Volume**: storage path auto-assigned under the metastore root; `DROP VOLUME` deletes files too.
- **External Volume**: points to an existing cloud path via an External Location; `DROP VOLUME` only deregisters metadata, files remain.

**Why this matters for a PySpark/ADF background:** This is the governed replacement for the old pattern of reading/writing arbitrary files via DBFS mounts or raw ADLS paths with no access control. Volumes let you `GRANT READ VOLUME` the same way you'd grant `SELECT` on a table.

**Edge cases:**
1. You **cannot convert** a managed table to external (or vice versa) in place — you must recreate it (`CREATE TABLE ... AS SELECT` / `DEEP CLONE` to a new location, then swap).
2. Managed tables **cannot** specify an arbitrary `LOCATION` — if you try, it becomes an external table by definition. The presence of `LOCATION` is literally what flips it from managed to external.
3. `CREATE TABLE ... LIKE` and `CLONE` (shallow vs deep) inherit managed/external status based on whether you specify a location — deep clone copies data; shallow clone only copies metadata/pointers (Delta feature, not UC-specific, but commonly tested alongside).
4. Dropping and recreating a **managed** table with the same name reuses a *new* underlying storage path (UUID-based) — old files from a dropped managed table go to a metastore-level **trash/recycle** area for a retention window (soft-delete) before permanent deletion, similar to Delta's `VACUUM` retention concept.
5. External tables pointing at the **same path** from two different table registrations is a governance anti-pattern (breaks lineage/ACL consistency) — the exam may present this as a "what's wrong with this design" scenario.
6. Permissions differ by object: granting `SELECT` on a managed table is sufficient to read it, but for an external table's underlying volume-like file access, you may separately need External Location-level `READ FILES` in special federation/ad hoc file-read scenarios (not for normal SQL table reads — normal `SELECT` on a registered external table only needs table-level `SELECT`, the storage credential handles the plumbing transparently).

**Free Edition / local note:**
- Free Edition supports creating both managed and external tables, **but external tables/locations require configuring a Storage Credential against your own cloud storage account**, which needs cloud admin rights you may not have in a pure "Free Edition sandbox" context. If you don't have a real ADLS/S3 bucket + IAM rights, **practice managed tables and Volumes end-to-end (fully supported)**, and understand external tables/locations **theoretically** with the syntax memorized — this is very likely to be a paid/enterprise-account exercise (needs a cloud subscription with storage + IAM configured, e.g., via Azure with a real ADLS Gen2 account and a service principal, since you already know Azure from ADF).
- **Local PySpark:** you can simulate "managed vs external" *conceptually* by writing `df.write.saveAsTable("orders")` (Spark manages the path under `spark-warehouse/`) vs. `df.write.save("/some/explicit/path")` + separately registering it — but this is plain Spark/Hive behavior, not UC governance (no grants, no lineage, no audit). Good for understanding the mental model, not exam-equivalent.

---

## 5. Quick Self-Check (What/Why recap)

| Concept | One-line definition | Key exam trap |
|---|---|---|
| Metastore | Top-level, account/region-scoped metadata + governance store | Doesn't store data; one per region per account |
| Catalog | Top of 3-level namespace, env/domain container | Can't nest catalogs |
| Schema | Mid-level grouping (= database) | Case-insensitive names unless backtick-quoted |
| Managed table | UC owns data + metadata | `DROP TABLE` deletes data files |
| External table | UC owns metadata only | `DROP TABLE` keeps data files |
| Volume | Governed non-tabular file storage | Managed vs external volume mirrors table rules |
| Storage Credential | Cloud identity wrapper | Never queried directly, just plumbing |
| External Location | Path + credential binding, own grants | Enables least-privilege at storage layer |

Continue to **D4-02-privileges-access-control.md** for GRANT/REVOKE, the privilege model, ownership, and identity types.
