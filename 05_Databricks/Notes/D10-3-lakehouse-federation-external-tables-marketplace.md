# D10.3 — Lakehouse Federation, External Tables, and Data Marketplace

**Module:** D10 — Data Modeling, Sharing & Federation
**Exam mapping:** Professional → "Data Sharing and Federation" (5%)

---

## 1. What is Lakehouse Federation?

**Lakehouse Federation** is Databricks's **query federation** platform: it lets you run **live SQL queries against external data systems** (Postgres, MySQL, Snowflake, SQL Server, Redshift, BigQuery, another Databricks workspace's Hive/Glue metastore, and more) **directly from Databricks, without copying/ingesting that data first** — governed through Unity Catalog, using the exact same `catalog.schema.table` syntax as any native Delta table.

**One-line mental model:** *Lakehouse Federation makes a foreign database look, to Unity Catalog and to your SQL, like it's just another catalog sitting in your metastore — Databricks pushes the query (or parts of it) down to the source system at execution time instead of pre-copying the data.*

## 2. Why does this matter? (the problem it solves)

Before federation, if you needed to join Databricks-native gold tables with live data still sitting in an operational Postgres database, you had exactly two bad options:
- **Full ETL ingestion** of the Postgres tables into Delta first — adds pipeline latency, duplicate storage, and staleness between syncs, even if you only needed to run one ad hoc join.
- **Manual, one-off JDBC reads** in a notebook (`spark.read.jdbc(...)`) — works, but is **ungoverned**: no Unity Catalog lineage, no centralized access control, no discoverability in Catalog Explorer, and every analyst re-implements their own connection/credential handling.

Lakehouse Federation solves this by making the external system a **first-class, governed citizen of Unity Catalog** — same permission model (`GRANT SELECT ON foreign_catalog.schema.table`), same lineage graph, same Catalog Explorer browsing experience, as any native table — while the actual data stays where it is and is queried live.

**Relate to ADF:** this is conceptually similar to ADF's **Linked Services** connecting to external systems (Postgres, SQL Server, Snowflake linked services you've already configured) — except ADF's Linked Service is used to **move** data (Copy Activity), whereas Lakehouse Federation is used to **query it in place**, without a copy activity at all. Both solve "connect Databricks/ADF-world to an external system," but the operating verb is different: *move* (ADF Linked Service + Copy Activity) vs. *query live* (Lakehouse Federation).

## 3. Core building blocks: Connections and Foreign Catalogs

### 3.1 Connection
A **Connection** is the reusable, centrally-governed credential + endpoint definition for reaching an external system — created once, then reused by any number of foreign catalogs.

```sql
CREATE CONNECTION postgres_prod_conn TYPE postgresql
OPTIONS (
  host '<postgres-host>',
  port '5432',
  user '<username>',
  password secret('my_scope', 'postgres_password')   -- reference a Databricks secret, never a literal
);
```
Supported connection types (know the list, exam-tested): **PostgreSQL, MySQL, Snowflake, SQL Server, Redshift, BigQuery, Databricks (workspace-to-workspace), Oracle, Teradata, Salesforce Data Cloud**, and a few others added over time.

### 3.2 Foreign Catalog
A **Foreign Catalog** is a Unity Catalog catalog object that **mirrors an external database's schema/table metadata** through a Connection — it's a securable object at the same hierarchy level as a normal catalog (`Catalog → Schema → Table`), but read (and for some connectors, read-write) operations on it are transparently routed back to the external system.

```sql
CREATE FOREIGN CATALOG IF NOT EXISTS postgres_orders
USING CONNECTION postgres_prod_conn
OPTIONS (database 'orders_db');
```
Once created, you query it exactly like any native catalog:
```sql
SELECT o.order_id, o.total_amount, c.customer_name
FROM postgres_orders.public.orders AS o
JOIN main.gold.dim_customer AS c            -- a native Delta table!
  ON o.customer_id = c.customer_id
WHERE o.order_date >= '2026-01-01';
```
This single query **joins a live external Postgres table with a native Delta gold table in one statement** — the core "why federation" superpower: mixed-source joins without any ETL step at all.

### 3.3 Query pushdown ("smart pushdown")
Databricks doesn't naively pull the entire external table over the wire and filter locally — it **pushes down** as much of the query as the external system supports: filter predicates, aggregations, projections (column pruning), and sometimes joins, are translated into the external system's own SQL dialect and executed *there*, with only the (hopefully much smaller) result set transferred back to Databricks. This is why federation can be reasonably performant for selective queries, but is **not** a substitute for ingestion when you need to repeatedly scan/aggregate large volumes — pushdown reduces data transfer, but every query still round-trips to the live source system, incurring its latency and load.

## 4. External tables vs federated queries — the key distinction (heavily exam-tested)

This is one of the most conflated pairs of terms in the whole syllabus — know the difference precisely:

| | **External Table** | **Federated Query (via Foreign Catalog)** |
|---|---|---|
| **What it is** | A Unity Catalog table whose **data files live outside the Databricks-managed storage location** (e.g., Parquet/Delta files sitting in your own S3/ADLS path you control), but which Databricks reads with its **own Spark/Photon engine** | A table whose data lives inside **another database system entirely** (Postgres, Snowflake, etc.), queried by **delegating execution to that system** via a connector |
| **Underlying engine** | Databricks's own compute reads the files directly (same engine as a managed table) | The **external system's own query engine** executes (part of) the query; Databricks only orchestrates and pushes down |
| **File format awareness** | Databricks needs to understand the file format (Delta, Parquet, CSV, Iceberg via UniForm, etc.) | Databricks needs to understand the external system's **SQL dialect/JDBC protocol**, not a file format — there may be no "files" involved from Databricks's point of view at all (e.g., a live Postgres OLTP table has no Parquet files) |
| **Governance object** | `CREATE TABLE ... LOCATION 's3://...'` under a normal (non-foreign) catalog/schema, registered via an **External Location** + **Storage Credential** | `CREATE FOREIGN CATALOG ... USING CONNECTION ...` |
| **Typical use case** | You already have Parquet/Delta files in a bucket you manage outside Databricks-managed storage (e.g., a shared data lake area, a legacy pipeline's output), and want Unity Catalog governance over them without moving the files into a managed location | You need to query a live **operational database or another analytical warehouse** without any file-based ingestion step at all |
| **Write support** | Yes — you can write to external tables (subject to permissions) since it's still Databricks's own Delta/Parquet engine writing files | Limited/connector-dependent — many Lakehouse Federation connectors are **read-only**; a few support writes, but it's the exception, not the default assumption |

**The one-sentence exam answer, if asked to distinguish them:** *"An external table is still a Delta/Parquet-format table read by Databricks's own engine, just stored outside Databricks-managed storage; a federated query reads live data from a completely different database system's own engine via a connector — the difference is about the storage location for external tables, versus the query engine and system boundary for federation."*

## 5. Setting up federation — the full recipe (Databricks-to-Postgres example)

**Requirements to know (exam-tested checklist):**
- Workspace must be **Unity Catalog-enabled**.
- Compute: **Databricks Runtime 13.3 LTS+** with **Standard or Dedicated access mode**, OR a **Pro or Serverless SQL warehouse** (version 2023.40+). Classic "No isolation shared" clusters and older/basic SQL warehouse tiers are **not** supported for federation — a specific, testable requirement.
- **Network connectivity** from the Databricks compute plane to the external database's host/port (VPC peering, firewall allow-list, or the external DB being publicly reachable with IP allow-listing) — federation is a *live* connection, so this is a hard prerequisite, unlike Delta Sharing which needs no such network path.
- Permissions: `CREATE CONNECTION` (to make the Connection) and `CREATE CATALOG` (to make the Foreign Catalog) on the metastore, or an existing Connection you have `CREATE FOREIGN CATALOG` privilege on.

**Steps:**
```sql
-- 1. Connection (once, reusable)
CREATE CONNECTION postgres_prod_conn TYPE postgresql
OPTIONS (host '<host>', port '5432', user '<user>', password secret('scope','pg_pwd'));

-- 2. Foreign catalog (mirrors one external database)
CREATE FOREIGN CATALOG postgres_orders
USING CONNECTION postgres_prod_conn
OPTIONS (database 'orders_db');

-- 3. Grant access, exactly like any catalog
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG postgres_orders TO `analysts`;

-- 4. Query it
SELECT * FROM postgres_orders.public.orders LIMIT 10;
```

## 6. 🔴 Free Edition / 🟣 practical constraints — read before attempting hands-on

Two separate Free Edition limitations stack up here, both worth knowing precisely:

1. **Outbound network access on Free Edition is restricted to a limited allow-list of trusted domains** (confirmed by Databricks's own Free Edition documentation and corroborated by community reports — e.g., `pypi.org` is reachable, arbitrary hosts like a self-hosted database's public IP typically are not, and there is no published list of what is/isn't allowed). Since Lakehouse Federation *requires* live network connectivity from Databricks compute to your external database, **connecting to a self-hosted or arbitrary cloud Postgres/MySQL instance from Free Edition compute is unreliable-to-impossible** unless that exact host happens to be allow-listed (it generally won't be).
2. Some federation sub-features (e.g., **catalog federation** with object-storage-backed foreign catalogs, as opposed to plain JDBC query federation) have their own infrastructure requirements (specific runtime versions, Standard/Dedicated access mode or Pro/Serverless SQL warehouses) that may or may not be exposed identically on Free Edition's simplified serverless-only compute — treat this as **environment-dependent; verify directly in your workspace** rather than assuming either way.

**Recommended practical substitute for hands-on practice (fully free, fully local, no network restriction):**
Since the *concept* being tested — querying an external relational system from Spark and joining it with lakehouse data — doesn't actually require Databricks's Foreign Catalog machinery to practice the underlying mechanics, do this locally instead:
```python
# Local Jupyter + PySpark - install a local Postgres (e.g., via Docker: docker run -p 5432:5432 postgres)
# pip install psycopg2-binary  (driver; Spark also needs the Postgres JDBC jar on its classpath)

df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/orders_db")
    .option("dbtable", "public.orders")
    .option("user", "postgres")
    .option("password", "postgres")
    .load()
)
df.show()
```
This exercises the exact same underlying idea (Spark reading a live external relational table via JDBC) that Lakehouse Federation wraps in Unity Catalog governance — you get the hands-on muscle memory for "how does Spark talk to an external RDBMS" even though the **governed, `CREATE FOREIGN CATALOG`-based** workflow itself should be understood **theoretically** (§5 above) rather than assumed fully practicable on Free Edition.

## 7. Databricks-to-Databricks federation — a special case worth knowing by name

Federation also supports connecting to **another Databricks workspace's Hive metastore or AWS Glue metastore** (i.e., a workspace *not* on Unity Catalog, or on a different UC metastore than yours) — this is explicitly called out in Databricks's own docs as the **narrow, legacy-bridging use case** for Databricks-to-Databricks federation. Databricks's own guidance (an important exam distinction) is:
- If two workspaces **already share the same UC metastore** → just use standard cross-workspace UC queries, no federation needed.
- If you want **read-only access** to another UC metastore's data → **Delta Sharing** is the recommended tool, not federation.
- Federation to another Databricks workspace is really for the **remaining gap**: querying a workspace still on the legacy Hive/Glue metastore.

## 8. Data marketplace awareness

**Databricks Marketplace** is a **discoverable, open, Delta-Sharing-powered catalog of datasets, ML models, notebooks, and Databricks Apps** that providers (Databricks partners, data vendors, and any organization) can publish for other Databricks users to discover and subscribe to — think "app store for data products," built entirely on the Delta Sharing protocol under the hood.

**What to know for the exam (awareness-level, not deep operational detail):**
- Marketplace listings can be **free or subject to a provider-approval workflow** (some datasets require the provider to approve your access request before the share activates).
- Once subscribed, a Marketplace dataset behaves exactly like any Delta-Shared catalog — mounted read-only, queryable with standard SQL.
- Marketplace is a **discovery and distribution layer on top of Delta Sharing**, not a separate sharing technology — if asked "what protocol underlies Databricks Marketplace," the answer is **Delta Sharing**.
- Distinguish from **Unity Catalog Metastore-level "Clean Rooms"** (a related but separate governed-collaboration feature for multi-party data collaboration without either party seeing the other's raw data) — Clean Rooms are not part of this D10 syllabus item but are a common "which feature does X" distractor in exam questions about the broader sharing ecosystem.

## 9. Edge cases and gotchas (exam-relevant)

1. **Federation performance is bound by the external system**, always — Databricks can push filters/aggregations down, but a poorly-indexed external Postgres table will be just as slow via federation as it would be queried natively; federation does not magically speed up a slow source system.
2. **Not all external systems support the same pushdown depth** — some connectors push down only simple filters; complex joins or window functions may be pulled back to Databricks and computed there, meaning **more data crosses the network than a naive mental model suggests**. Always validate with `EXPLAIN` on a federated query before assuming pushdown handled everything.
3. **Write support is connector- and configuration-specific** — never assume a foreign catalog is writable; check the specific connector's documentation, and default to treating federated tables as **read-only** unless explicitly verified otherwise.
4. **Credentials in a Connection are centrally governed, not per-query** — this is a *feature*, not a limitation: analysts querying a foreign catalog never see or handle the underlying database password themselves (unlike a hand-rolled `spark.read.jdbc(...)` where the password often ends up hardcoded in a notebook) — a direct, testable governance advantage of federation over ad hoc JDBC reads.
5. **Foreign catalogs are (mostly) metadata mirrors, refreshed on some cadence/on-access** — schema changes on the external system (a new column added to the source Postgres table) may not be instantly reflected; some connectors require an explicit metadata refresh. Don't assume perfect real-time schema sync.
6. **Federation vs. Delta Sharing confusion (the single most common exam trap in this whole module):** if the question describes "reading external data live without copying it, where you control both ends and need governed catalog/schema/table browsing of a foreign relational database" → **Lakehouse Federation**. If it describes "giving a *different organization* (or a workspace on a different metastore) read access to *your* Delta tables, potentially without them having Databricks at all" → **Delta Sharing**. Federation reaches *out* to a foreign system on your behalf; Sharing reaches *in* to your own Delta tables on someone else's behalf.
7. **Free Edition network allow-list is opaque and undocumented** — don't build a practice plan assuming a specific external host will or won't be reachable; verify empirically (and expect it likely won't work for arbitrary self-hosted databases), falling back to the local-JDBC substitute in §6.
8. **Marketplace "free" listings still require Unity Catalog** — you cannot browse/subscribe to Marketplace listings on a non-UC-enabled workspace; since Free Edition workspaces are UC-enabled by default, browsing is generally possible even where deeper sharing/federation provider features are not.

## 10. Practice checklist for this subtopic

- [ ] Write out the full `CREATE CONNECTION` → `CREATE FOREIGN CATALOG` → `GRANT` → `SELECT` SQL sequence for a hypothetical Postgres source, from memory, without looking at §5.
- [ ] In one paragraph, explain the difference between an external table and a federated query, using the file-vs-engine framing from §4.
- [ ] Locally: stand up a tiny Postgres (Docker, or SQLite if Docker isn't available) with one small table, and read it into a local PySpark DataFrame via JDBC; join it with a small in-memory "gold" DataFrame to simulate what a federated query would accomplish.
- [ ] Explain, for three scenarios, which tool you'd reach for: (a) an external partner without a Databricks account needs read access to your sales table, (b) you need to join today's live Postgres inventory counts with yesterday's Delta gold sales table for one ad hoc report, (c) you want to discover and subscribe to a public weather dataset.

---
*This completes D10. Next roadmap item: continue per your Databricks roadmap tracker.*
