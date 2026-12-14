# D4.2 — Privilege Model, GRANT/REVOKE, Ownership, Identities

---

## 1. The Privilege Model — What and Why

**What:** Unity Catalog uses a **SQL-standard, ANSI-like GRANT/REVOKE privilege model**, applied hierarchically across the object tree (metastore → catalog → schema → table/view/volume/function/model). This replaces Databricks' older **Table ACLs** (workspace-local, table/view only) with something that is: (a) consistent across every object type, (b) inherited down the hierarchy, (c) centrally auditable.

**Why:** Before UC, permissions were either "cluster-level" (whole cluster shared = no isolation) or workspace-local table ACLs that didn't cover files/ML models and didn't propagate across workspaces. A SQL GRANT model is:
- Familiar to anyone who knows relational database security (Snowflake, Postgres, SQL Server GRANT syntax — nearly identical)
- Fine-grained (down to specific columns/rows via views, see D4.3)
- Portable across every workspace attached to the metastore

**Where else:** This is literally standard ANSI SQL DCL (Data Control Language) — `GRANT`, `REVOKE`, `SHOW GRANTS` exist near-verbatim in PostgreSQL, Snowflake, SQL Server, Oracle. If you've used `GRANT SELECT ON table TO role` anywhere, this transfers directly.

---

## 2. Core Privileges

| Privilege | Applies to | Meaning |
|---|---|---|
| `USAGE` | Catalog, Schema | "Can see/traverse this container" — a prerequisite, not a data-access grant. Without `USAGE` on the catalog AND schema, a `SELECT` grant on a table inside is **useless** — you can't even resolve the path. |
| `SELECT` | Table, View | Read rows |
| `MODIFY` | Table | INSERT / UPDATE / DELETE / MERGE (write privilege, not just append) |
| `CREATE` (`CREATE TABLE`, `CREATE SCHEMA`, `CREATE FUNCTION`, `CREATE VOLUME`, `CREATE MODEL`) | Catalog, Schema | Ability to create the named object type inside the container |
| `ALL PRIVILEGES` | Any | Shorthand for every applicable privilege on that object type |
| `EXECUTE` | Function, Model | Invoke a UC-registered function or model |
| `READ FILES` / `WRITE FILES` | External Location, Volume | Direct file-level access without going through a table abstraction |
| `CREATE EXTERNAL TABLE` / `CREATE EXTERNAL VOLUME` | External Location | Governs *where* new external objects may be pointed |
| `MANAGE` | Any securable | Grant/revoke privileges on the object **without** being the owner (delegated admin) |

### 2.1 The `USAGE` Trap (heavily tested edge case)

`USAGE` is **not** transitive across levels and is **not implied** by `SELECT`. To let a user run:
```sql
SELECT * FROM prod.gold.orders;
```
They need **all three**:
```sql
GRANT USAGE ON CATALOG prod TO `user@company.com`;
GRANT USAGE ON SCHEMA prod.gold TO `user@company.com`;
GRANT SELECT ON TABLE prod.gold.orders TO `user@company.com`;
```
Granting only `SELECT` on the table, forgetting `USAGE` on catalog/schema, is the single most common real-world (and exam) misconfiguration — it results in a "table or view not found" style error even though the `SELECT` grant technically exists.

### 2.2 GRANT / REVOKE / SHOW GRANTS Syntax

```sql
-- Grant
GRANT <privilege> [, <privilege> ...] ON <securable_type> <securable_name> TO <principal>;

-- Revoke
REVOKE <privilege> ON <securable_type> <securable_name> FROM <principal>;

-- Inspect
SHOW GRANTS ON <securable_type> <securable_name>;
SHOW GRANTS TO <principal>;              -- what does this principal have, everywhere
SHOW GRANTS <principal> ON <securable>;  -- combined filter
```

Examples:
```sql
GRANT SELECT ON TABLE prod.gold.orders TO `analytics_team`;
GRANT SELECT, MODIFY ON SCHEMA prod.silver TO `etl_service_principal`;
GRANT ALL PRIVILEGES ON CATALOG dev TO `data_engineers`;
REVOKE MODIFY ON TABLE prod.gold.orders FROM `analytics_team`;
SHOW GRANTS ON TABLE prod.gold.orders;
```

**Edge cases:**
1. **Grants at a higher level cascade down** but grants do **not** cascade *up* and are **not retroactive-proof against future objects unless you re-grant at the parent**: granting `SELECT` on a **schema** grants `SELECT` on **all current AND future tables** created in that schema (this is a genuinely different, more powerful behavior than table-level grants — schema-level `SELECT` is "live" and auto-applies to new tables). This is a favorite exam trick: "if I grant SELECT on the schema, then someone creates a new table tomorrow — does the grantee see it?" **Yes.**
2. **You cannot GRANT on an object that doesn't exist yet** at the object level (obviously) — but the schema/catalog-level grant above is how you achieve "future-proof" access.
3. **Revoking a schema-level grant does not touch table-level grants** made independently — they're tracked separately; a user could still see a table via a direct table-level grant even after their schema-level grant is revoked. Always `SHOW GRANTS` at every level when auditing/removing access — checking only one level gives a false sense of "revoked."
4. Principals can be **users, groups, or service principals** — same GRANT syntax for all (see §4).
5. There's no `GRANT ... WITH GRANT OPTION` in UC the way classic SQL has it — instead, delegation of grant-ability is via **ownership** or the `MANAGE` privilege (or being a metastore/account admin). Don't invent a `WITH GRANT OPTION` clause on the exam.
6. Privileges are **allow-only / additive** — UC has no explicit `DENY`. To block access you `REVOKE`; there's no way to grant broad access and then carve out an exception with a deny rule (that's what row filters/column masks and separate schema structuring are for instead — see D4.3).

---

## 3. Ownership

**What:** Every securable object (catalog, schema, table, view, volume, function, model) has exactly one **owner** — a user, group, or service principal. The owner implicitly has full control (`ALL PRIVILEGES` + the ability to grant/revoke others' access + drop/alter the object) **without needing an explicit GRANT**.

**Why:** Ownership is how delegated administration works without every team needing a metastore admin to hand-grant everything. A team lead who owns `finance.gold` schema can manage all access to it themselves.

**Key facts:**
- By default, the **creator** of an object becomes its owner.
- Best practice (and common exam scenario): set ownership to a **group**, not an individual user — so access management survives someone leaving the team. `ALTER TABLE ... OWNER TO ...` / `ALTER SCHEMA ... OWNER TO ...`.
- Ownership is **transferable**: `ALTER <object> OWNER TO <new_principal>` (requires you to currently be the owner, or a metastore admin, or hold `MANAGE`).
- **Metastore admins** and **account admins** can always override ownership-based restrictions (super-user-equivalent), but this should be used sparingly and is itself an audited action.

**Edge case:** If an owner is a single user account that gets deactivated/deleted, **ownership does NOT auto-transfer** — the object can become "orphaned" from a management perspective until an admin manually reassigns ownership. This is exactly why the industry-standard/exam-correct answer to "who should own a production schema" is **a group**, never a named individual.

---

## 4. Identity Types: Users vs. Groups vs. Service Principals

| Identity | What | When used |
|---|---|---|
| **User** | An individual human account (SSO/Entra ID/Okta/etc. identity synced to the account) | Interactive work, ad hoc queries, notebook development |
| **Group** | A named collection of users (and even other groups) | **Best practice for almost all grants** — grant to groups, add/remove users from the group, never re-grant per person |
| **Service Principal** | A **non-human, application-level identity** used for automated workloads (jobs, pipelines, CI/CD) | Production jobs, scheduled pipelines, DLT pipelines, ADF-triggered Databricks jobs, API/automation access |

**Why service principals matter (and connect to your ADF background):** When ADF triggers a Databricks job (via Linked Service + Databricks notebook/pipeline activity), the identity actually executing in Databricks should be a **service principal**, not a named engineer's personal token. This is the same principle as using a **managed identity** for an ADF Linked Service instead of hardcoding credentials — least privilege, no dependency on a human's account lifecycle, auditable as "the pipeline did X" not "Alice did X (via a scheduled job she forgot about)."

**Group management:**
- **Account-level groups** (managed in the Databricks **account console**, synced from your IdP via SCIM) vs. legacy **workspace-local groups** — UC grants should target **account-level groups** since they're consistent across every workspace attached to the metastore. Workspace-local groups are a legacy/limited concept being phased toward account-level.

**Edge cases:**
1. A service principal must itself be granted `USAGE`/`SELECT`/etc. just like a user — it has zero implicit access.
2. Nested groups (a group containing another group) are supported; permission resolution is a union of all privileges from all group memberships (direct or nested) plus any direct grants to the user.
3. If a user is removed from a group **after** also receiving a **direct** table-level grant, they retain the direct grant — removing from a group is not a full "cut off access" action unless you also check for direct grants. (Same false-sense-of-security pattern as §2 edge case 3.)

---

## 5. Workspace-Level vs. Account-Level Admin

| Role | Scope | Typical powers |
|---|---|---|
| **Account Admin** | Entire Databricks account (all workspaces, all regions) | Create/assign metastores, create account-level groups, manage billing, manage identity federation (SCIM/SSO), assign workspace admins |
| **Metastore Admin** | One metastore (spans all workspaces attached to it) | Full control over every catalog/schema/table in that metastore; can override ownership; typically 1-3 trusted people per org |
| **Workspace Admin** | One workspace | Manage workspace settings, cluster policies, workspace-local users' entitlements, which catalogs are **bound/visible** to that workspace |
| **Catalog/Schema/Table Owner** | Just that object and its children | Delegated admin scoped to what they own |

**Why the distinction matters (exam angle):** A workspace admin **cannot** unilaterally grant access to a catalog they don't own/aren't a metastore admin for, even though they administer the workspace — workspace admin ≠ data admin under UC. This decoupling (compute/workspace administration vs. data governance administration) is one of UC's core design goals, and a classic "what can this role NOT do" exam question.

**Catalog binding (workspace-catalog binding):** A metastore can have many catalogs, but each **workspace can be restricted to see only specific catalogs** (workspace-catalog bindings) — e.g., a `dev` workspace should not have `prod` catalog bound to it, even if the same metastore technically contains both. This is the UC equivalent of environment isolation.

**Free Edition / local note:**
- Free Edition gives you a **single workspace, single metastore, and you are effectively the admin of everything** — you can practice all GRANT/REVOKE/SHOW GRANTS syntax, ownership transfer between yourself and any test groups you create, but you **cannot practice**: multi-workspace catalog binding, account-console-level metastore/group management, or SCIM-synced IdP groups, since those require a paid multi-workspace account with an account console. Learn the syntax and mental model on Free Edition; understand account/workspace admin separation **theoretically** for the exam (it's tested as concepts/scenarios, not hands-on syntax).
- **Local PySpark:** none of this exists locally — no GRANT/REVOKE, no identities beyond your OS user. Not practicable locally at all; this entire section is Free-Edition-or-theory only.

---

## 6. Scenario Walkthrough (exam-style): "Design least-privilege access for a new team"

**Prompt pattern you'll see:** *"The Analytics team needs read-only access to the gold layer of the finance catalog, but not silver/bronze. The ETL service should be able to write to all layers. Design the grants."*

**Model answer:**
```sql
-- Group setup (assume analytics_team and etl_service_principal already exist)
GRANT USAGE ON CATALOG finance TO `analytics_team`;
GRANT USAGE ON SCHEMA finance.gold TO `analytics_team`;
GRANT SELECT ON SCHEMA finance.gold TO `analytics_team`;   -- future-proofs new gold tables

GRANT USAGE ON CATALOG finance TO `etl_service_principal`;
GRANT USAGE ON SCHEMA finance.bronze TO `etl_service_principal`;
GRANT USAGE ON SCHEMA finance.silver TO `etl_service_principal`;
GRANT USAGE ON SCHEMA finance.gold TO `etl_service_principal`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA finance.bronze TO `etl_service_principal`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA finance.silver TO `etl_service_principal`;
GRANT CREATE, SELECT, MODIFY ON SCHEMA finance.gold TO `etl_service_principal`;

-- Explicitly NOT granting analytics_team anything on bronze/silver = default deny (UC is allow-only)
```

**Why this is "correct" exam style:** UC's additive-only model means the absence of a grant IS the deny — you never need (or get) a `DENY` statement; you simply don't grant `USAGE`/`SELECT` on bronze/silver to `analytics_team`, and since `USAGE` is required to even see a schema, they're fully blocked at the container level, not just the table level (defense in depth).

Continue to **D4-03-row-column-security.md** for dynamic views, row filters, column masks, and PII handling.
