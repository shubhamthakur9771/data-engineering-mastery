# D10.2 — Delta Sharing

**Module:** D10 — Data Modeling, Sharing & Federation
**Exam mapping:** Professional → "Data Sharing and Federation" (5%)

---

## 1. What is Delta Sharing?

**Delta Sharing** is an **open-source, open-protocol** standard for sharing data stored in Delta Lake (and Parquet/Iceberg) tables with **any recipient, on any platform, without copying the data**. It's a REST protocol (the "Delta Sharing Protocol") that any vendor can implement — Databricks's implementation is the most common, but Delta Sharing itself is **not Databricks-proprietary**, which is precisely why it's tested as its own exam subtopic distinct from ordinary Unity Catalog table grants.

**One-line mental model:** *Delta Sharing is to data tables what a signed, expiring URL is to a single file — a governed, revocable, credential-based way to let someone outside your org (or outside Databricks entirely) read live data directly off your cloud storage, with zero copying and zero ETL.*

## 2. Why does this matter? (the problem it solves)

Before Delta Sharing, sharing data with an external partner/customer/vendor meant one of:
- **Exporting/emailing files** (CSV extracts) — stale the moment they're sent, no governance, no audit trail, manual and error-prone.
- **Giving the partner direct cloud storage credentials** — a serious security/blast-radius problem; you're granting broad access to a bucket/container, not a specific table.
- **Building a custom API** to serve the data — real engineering effort for every new partner.
- **Replicating data into the partner's own system** — creates staleness, doubles storage cost, and creates a second copy that must be kept in sync forever.

Delta Sharing solves all of these: the **provider** (you) shares a live, governed view of specific tables; the **recipient** (the partner) reads current data directly, with **no data movement**, using whatever tool they already have (pandas, Spark, PowerBI, a non-Databricks warehouse) because the protocol itself is open — the recipient does **not** need a Databricks account or workspace to consume a share.

**Relate to prior modules:** this is conceptually the read-only, governed-external-sharing counterpart to the **Unity Catalog `GRANT`** statements you'd use for *internal* access control within your own metastore — Delta Sharing is "Unity Catalog grants, but for people/systems entirely outside your metastore or organization."

## 3. Core concepts — Share, Recipient, Provider

| Term | Definition |
|---|---|
| **Provider** | The organization/workspace that **owns the data** and is sharing it out (Unity Catalog metastore admin/data owner side) |
| **Share** | A **named, curated collection of tables/views/volumes** (and, for notebooks, even notebook files) that the provider defines — think of it as a "shopping basket" of specific Unity Catalog objects to expose, *not* an entire catalog by default |
| **Recipient** | An object representing **who** can access a given Share — either (a) an **open sharing** recipient (identified by a bearer token / credential file, works with any Delta Sharing client, recipient needs no Databricks account) or (b) a **Databricks-to-Databricks** recipient (identified by the recipient's own Unity Catalog metastore ID — richer governance, recipient mounts the share as a **read-only catalog** directly in their own workspace) |
| **Provider (as seen by a recipient)** | On the *consuming* side, once you accept a share, it shows up in your Catalog Explorer under "Delta Sharing" with the giving organization listed as a Provider |

## 4. Setting up a Share (provider side) — SQL and UI

### 4.1 Create a share and add tables
```sql
CREATE SHARE IF NOT EXISTS customer_sales_share
COMMENT 'Shared with Acme Corp for Q3 joint reporting';

ALTER SHARE customer_sales_share
ADD TABLE main.gold.fact_order_line;

ALTER SHARE customer_sales_share
ADD TABLE main.gold.dim_product
  AS acme_dim_product              -- alias: recipient sees a different name if desired
  PARTITION (region = 'APAC');     -- optional: share only a filtered subset of partitions
```
Notice two exam-relevant capabilities here: you can **rename** an object for the recipient (decoupling your internal naming from what you expose externally), and you can **share only a partition subset** — not the whole table — which is a common real-world requirement (e.g., only sharing one region's data with a specific regional partner).

### 4.2 Create a recipient
**Open sharing (recipient has no Databricks account):**
```sql
CREATE RECIPIENT acme_corp
COMMENT 'External partner, open sharing, no Databricks account';
```
This generates a downloadable **credential file** (a JSON file containing an activation URL/token) — you send this file to the partner through a secure out-of-band channel; they use it with any Delta Sharing client (Python `delta-sharing` library, Power BI connector, Spark connector) to read the data.

**Databricks-to-Databricks sharing (recipient has their own UC metastore):**
```sql
CREATE RECIPIENT acme_corp
USING ID 'aws:us-east-1:<acme-metastore-id>';
```
No credential file is exchanged — the recipient simply sees the incoming share request in their own workspace UI and "mounts" it as a catalog, governed end-to-end by Unity Catalog on both sides.

### 4.3 Grant the recipient access to the share
```sql
GRANT SELECT ON SHARE customer_sales_share TO RECIPIENT acme_corp;
```

### 4.4 Consuming a share (recipient side)
**Databricks-to-Databricks:** the share appears under **Catalog → Delta Sharing → Shared with me**; clicking "Create catalog from share" mounts it as a **read-only foreign catalog-like object**, queryable with plain `SELECT * FROM acme_shared_catalog.gold.fact_order_line` — indistinguishable in syntax from any other UC table, but physically still reading from the provider's storage.

**Open sharing (non-Databricks / any client), using the Python `delta-sharing` connector — this is the piece you can fully practice locally in your Jupyter setup:**
```python
# pip install delta-sharing
import delta_sharing

# profile file = the credential JSON the provider sent you
client = delta_sharing.SharingClient("./config.share")

# list what's available
client.list_all_tables()

# read a shared table directly into a pandas DataFrame (small/medium data)
df = delta_sharing.load_as_pandas("./config.share#customer_sales_share.gold.fact_order_line")

# or as a Spark DataFrame (needs the delta-sharing-spark connector JAR)
# df = delta_sharing.load_as_spark("./config.share#customer_sales_share.gold.fact_order_line")
```
This is a completely open, Databricks-independent Python package — you can `pip install delta-sharing` in your local venv/Jupyter and consume **any** publicly available open Delta Share (including Databricks's own free "Sample Data" open shares used in tutorials) with zero Databricks account needed at all.

## 5. 🔴 Free Edition specifics — critically important, exam-adjacent practical note

Community reports and Databricks's own Free Edition scope confirm an asymmetry:
- **Acting as a Share *provider*** (creating Recipients, granting `SELECT ON SHARE`, the full "Use Recipient" governance workflow) is **restricted/unavailable on Free Edition** — it's explicitly positioned as a paid-workspace, multi-user, potentially-commercial capability, so Free Edition disables it to prevent commercial data-sharing use of a free, non-commercial tier.
- **Acting as a Share *recipient/consumer*** works fine on Free Edition **using the open-sharing protocol** (a credential file + bearer token) — you can consume data someone else shared with you via the plain `delta-sharing` Python client. What you **cannot** do on Free Edition is the Databricks-to-Databricks "mount as a catalog" convenience step (that requires UC provider/recipient metastore linking capabilities gated to paid tiers) — you consume it as an external client instead, which is actually a good hands-on match for "open protocol, not Databricks-specific."

**Practical consequence for your practice:** you cannot fully complete a provider-side "create Share → create Recipient → grant" workflow end-to-end inside Free Edition by yourself. The recommended hands-on substitute:
1. Do the **provider-side SQL** (§4.1–§4.3) as a **read-and-understand / write-it-out exercise** (theoretical, marked accordingly) — you can still run `CREATE SHARE`/`ALTER SHARE ... ADD TABLE` syntax against your own tables to see how far Free Edition lets you get (it may allow share/table definition without letting you fully activate an external recipient — verify what error, if any, you hit).
2. Do the **consumer side fully hands-on and for real**: `pip install delta-sharing` locally, and load one of Databricks's own publicly published open sample shares (their public documentation includes an open, no-signup-required sample share specifically for learning the `delta-sharing` client) — this genuinely exercises the open-protocol client code, which is the part of this subtopic most transferable to real non-Databricks-workspace use anyway.

## 6. Delta Sharing vs alternatives — know the boundaries (exam distractor territory)

| Need | Right tool |
|---|---|
| Share specific tables with an external org, no data copy, works even if they have no Databricks account | **Delta Sharing (open sharing)** |
| Share specific tables with another org that *does* have Unity Catalog | **Delta Sharing (Databricks-to-Databricks)** |
| Query live data in another Databricks workspace's Hive/Glue metastore that is *not* on the same UC metastore, from inside your own SQL, joined with your own tables | **Lakehouse Federation, Databricks-to-Databricks connection** (see D10.3) — *not* Delta Sharing, per Databricks's own guidance: if you just want read-only external access, Delta Sharing is preferred; federation is for when you specifically need to run federated *joins*/mixed queries across systems |
| Query live data in another Databricks workspace that **shares your same UC metastore** | Neither — just use standard **Unity Catalog cross-workspace queries/grants**, no sharing or federation needed at all |
| Publish/discover datasets more broadly (one-to-many, discoverable) | **Databricks Marketplace** (built on top of Delta Sharing — see D10.3 §marketplace) |

## 7. Edge cases and gotchas (exam-relevant)

1. **Delta Sharing is read-only for the recipient**, always — no recipient can write back through a share. Any "collaboration" workflow needing bidirectional writes needs a separate mechanism entirely (e.g., the recipient writing to their own tables and the provider separately sharing back).
2. **Sharing a Delta table shares its full history by default unless configured otherwise** — a provider can restrict a recipient to the table's **current version only** (`WITH HISTORY` is the opt-in for time-travel access) via share configuration, since by default exposing full history/time-travel to an external recipient may be more than intended.
3. **Change Data Feed (CDF) can be shared too**, letting a recipient consume only the *changes* since their last read (`table_changes`) rather than re-reading the whole table — critical for large tables and incremental integration patterns on the recipient's side.
4. **Partition-level sharing (`PARTITION (...)`) is static at share-definition time**, not a live row-level security filter — if you need per-recipient dynamic row-level filtering (e.g., "Acme only ever sees rows where `partner_id = 'acme'`", enforced automatically regardless of future data), that's a job for a **dynamic view** wrapping the table (using `CURRENT_RECIPIENT()`/`current_user()` predicates) added to the share, not the static `PARTITION` clause alone.
5. **Revoking access is immediate and total** — `REVOKE SELECT ON SHARE ... FROM RECIPIENT ...` (or deleting the recipient) cuts off access on the next request; because no data was ever copied, there's no "recall the data" problem — the recipient simply loses connectivity. This "no copy, so revocation is total" property is a frequently tested advantage of Delta Sharing over file-export-based sharing.
6. **Credential file security (open sharing):** the JSON credential/token file is a **bearer credential** — anyone who has that file can read the share until it's rotated/revoked, exactly like an API key. It must be transmitted and stored the same way you'd handle any secret (never committed to Git, never emailed unencrypted) — directly tying back to D7.3's secrets-handling discipline.
7. **Sharing notebooks, not just tables:** Delta Sharing (Databricks implementation) also supports sharing **notebook files** as part of a share, useful for including sample analysis/starter code alongside the data itself for the recipient — a lesser-known but real capability worth recognizing by name.
8. **Cost/compute responsibility:** when a recipient queries a shared table, the **query compute cost is borne by the recipient** (they run the read in their own client/cluster/warehouse) while the **storage cost remains with the provider** — an important cost-model distinction from, say, literally copying data into the recipient's own storage (where they'd bear both).
9. **Free Edition exam-trap:** don't confuse "Delta Sharing the *protocol/feature exists and is testable conceptually*" with "Delta Sharing the full provider workflow is hands-on completable on Free Edition" — the exam tests the concept and SQL syntax regardless of what your personal free workspace allows you to fully execute; know the syntax and behavior even for parts you can only run partially yourself (see §5).

## 8. Practice checklist for this subtopic

- [ ] Write out (doesn't need to fully execute) the SQL for: `CREATE SHARE`, `ALTER SHARE ... ADD TABLE` with a partition filter, `CREATE RECIPIENT` (open sharing), `GRANT SELECT ON SHARE`.
- [ ] `pip install delta-sharing` locally; find and load a public/open Databricks sample Delta Share using `delta_sharing.load_as_pandas(...)`; inspect the resulting DataFrame.
- [ ] Explain in your own words: when would you use Delta Sharing vs. Lakehouse Federation vs. plain Unity Catalog grants, for three different concrete scenarios.
- [ ] Identify one column in a shared table where you'd want a dynamic view (recipient-specific row filtering) instead of static partition sharing, and sketch what that view's `WHERE` clause would look like.

---
*Next: D10.3 — Lakehouse Federation, external tables vs. federated queries, and data marketplace awareness.*
