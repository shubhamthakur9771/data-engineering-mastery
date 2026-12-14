# Delta Lake & Delta Live Tables: Revision Notes
## Part 1 of 4: Foundations, Architecture Evolution & Environment Setup

> **How this 4-part set is organised** (so you always know where you are)
> - **Part 1 (this file):** why Delta Lake exists, architecture evolution, what Delta Lake and the Delta log really are, and setting up your environment (Azure + Databricks + Unity Catalog, or Databricks Free Edition)
> - **Part 2:** creating Delta tables, the Delta log in action (DML, tombstoning), deletion vectors, time travel & versioning, VACUUM, table utility commands, cloning
> - **Part 3:** optimization (OPTIMIZE, Z-order, liquid clustering), schema handling (enforcement, evolution, column mapping, REORG), MERGE/upsert, Change Data Feed, UniForm, structured streaming with Delta
> - **Part 4:** Delta Live Tables end to end (streaming tables, views, materialized views, append flow, parameters, SCD 1 & 2 with apply changes, expectations, Auto Loader) + interview cheat sheet

---

## 1. Why you must master Delta Lake

Let's start with the big picture. Delta Lake is the backbone of the modern lakehouse and one of the most in-demand skills in data engineering right now. Everybody wants to learn ADF, Databricks, PySpark and Spark, but Delta Lake is the piece that quietly sits underneath all of them. The moment you work on a real project (a data warehouse, a lakehouse, anything on Databricks) you will find you **cannot build a solution without it**.

There are two kinds of engineers:

1. Those who know *how to create Delta tables and update them*, and that's it.
2. Those who know the **insides and outsides**: what exactly happens behind the scenes when they run any command. These people can optimise code, tune performance and answer scenario-based interview questions.

You want to be in the second group. Interviewers increasingly care about **concepts, fundamentals and architecture**, not "what is the output of this code". Implementation has become easy because tools (Databricks, Azure) automate it; what differentiates you is understanding *how things work underneath*.

Key points to remember:

- Delta Lake is **cloud-independent**. The same concepts apply on Azure, AWS or GCP. Azure is used in the labs only to create the workspace; after that everything is pure Delta Lake.
- This content is aligned with **Delta Lake 4.0**, which is compatible with Apache Spark 4.0 and the latest Databricks changes. Lots of features (deletion vectors, liquid clustering, UniForm, identity columns, etc.) are newer than most books.
- **Open table formats** you should know by name: **Delta Lake, Apache Iceberg, Apache Hudi**. Delta Lake is the most mature and goes hand in hand with the Azure + Databricks stack. (Delta can even be read as Iceberg/Hudi through *UniForm*, covered in Part 3.)
- Interview topics that come up again and again: open table format, Delta Lake, optimisation, schema handling, deletion vectors, time travel, streaming.

**Prerequisites** are minimal: a laptop/PC with a stable internet connection, and the excitement to learn. Everything starts from zero.

---

## 2. How data architecture evolved: warehouse → lake → lakehouse

To understand *why* Delta Lake exists, go back in time and follow the story. This is a very common interview opener.

### 2.1 Data warehouse (1980s onward)

- Concept popularised by **Ralph Kimball**: store data as a **dimensional data model** → **one fact table + multiple dimension tables**.
  - **Fact table** = the numeric/measurable columns.
  - **Dimension tables** = the contextual data that describes the facts.
- Data was stored in **SQL databases** (MS SQL Server, MySQL, PostgreSQL, on-prem).
- It worked well because databases give you:
  - **ACID** properties: **A**tomicity, **C**onsistency, **I**solation, **D**urability
  - **Commit / rollback**
  - Great performance with reporting/BI tools

### 2.2 Why the warehouse stopped being enough: the "V"s of big data

As data grew, relational databases struggled. You can't easily scale a database, they aren't designed for huge loads, and scaling them is **expensive** (compared to simple files on storage).

The classic problems were the **Vs of big data** (initially 3, then 4, now 6–9 depending on who you ask). The main four:

| V | Problem it caused |
|---|---|
| **Velocity** | Data arrives so fast it's hard to process it and maintain lineage |
| **Volume** | Huge sizes; holding it in a database is slow and very expensive (more compute, more storage) |
| **Variety** | Not only structured: semi-structured (JSON), unstructured (images, videos, files) |
| **Veracity** | Can you *trust* the data? With this speed, size and variety, the business could not trust it |

### 2.3 Data lake (the next step)

A **data lake** stores *everything*: structured, semi-structured and unstructured data, in files (Parquet, CSV, JSON, images, videos) on cheap cloud storage. Big wins:

- Handles all varieties and volumes
- **Much cheaper** than traditional databases
- Data scientists and ML engineers loved it

**But** BI/reporting teams suffered: reports and dashboards on top of raw lake files were **slow** (poor performance, weak relationships between tables, etc.).

So companies did this:

```
Source → Data Lake (used by data scientists)
              └→ ETL → Data Warehouse (used by BI/analysts)
```

That means **two ETL passes and duplicate copies** of the same data: first into the lake, then again into a warehouse, just so reports are fast.

### 2.4 Lakehouse (the current architecture)

Someone finally asked: *why are we copying the same data twice?* The answer is the **lakehouse**.

- The word literally combines **data lake + data warehouse**: best of both worlds.
- Data stays in the **data lake** (cheap, any format).
- A **metadata/transaction layer** on top gives it warehouse capabilities (ACID, versioning, commit/rollback, performant BI).
- That layer is the **open table format**, and the one we focus on is **Delta Lake**.

> **One line to remember:** *Delta Lake is the backbone of the lakehouse. Without Delta Lake (or another open table format) there is no lakehouse.*

**Approximate timeline** (there are no official dates, so don't memorise exact years): data warehouses → 1980s/90s; data lakes → ~2010s; lakehouse → ~2020 (barely five years old when this was taught). The point to take away: the whole industry changed in just a few years, so *current skills and fundamentals* matter a great deal, not only years of experience. Keep upskilling consistently.

---

## 3. Why Delta Lake? Problems with plain Parquet/CSV data lakes

If you just dump Parquet/CSV files in cloud storage:

| Limitation | Meaning |
|---|---|
| **No ACID transactions** | Two jobs writing at once can **corrupt** data. No isolation, atomicity, durability or consistency. |
| **Hard to handle schema changes** | In big data, schema changes are bread and butter. |
| **No easy way to track changes or roll back** | You can't go back to an earlier version. |

All of these exist in SQL databases, and Delta Lake brings them to the lake:

- ✅ **ACID transactions**
- ✅ **Schema enforcement and schema evolution**
- ✅ **Time travel** (go back to earlier versions)
- ✅ **Unified batch and streaming** on the same table
- ✅ **Data lineage / data versioning**

---

## 4. What exactly is Delta Lake? (and what is the Delta log?)

### 4.1 Definition

If someone asks *"What is Delta Lake?"*, the safe, correct answer is:

> **Delta Lake is an open table format.**

People also call it a "file format" or "Delta format". Let's see why that confuses people and what's actually true.

### 4.2 Parquet + Delta log = Delta format

Imagine your storage (ADLS Gen2 / S3 / GCS) has a Parquet file, say `orders.parquet`. That's just a normal Parquet file: normal data lake.

Now say *"save this data in Delta format"*. Surprise: **you do not get a `.delta` file.** You get:

```
my_table_folder/
├── part-0001-....snappy.parquet     ← your actual data (Parquet)
└── _delta_log/                      ← the transaction log
    ├── 00000000000000000000.json
    ├── 00000000000000000001.json
    └── ...
```

- The **data stays in Parquet**.
- **Delta log** (`_delta_log`) is the extra piece. **Parquet + Delta log = Delta format.**
- Delta log is the **root/backbone** of the Delta format.
- There is **one Delta log per table/folder**, not one per file. When a second Parquet file arrives, there is no second Delta log; the existing log just records the new file.

### 4.3 Delta Lake ≠ storage

Names are confusingly similar (*data lake* vs *Delta lake*), so for beginners it's cleaner to say **"Delta format"**.

- **Delta Lake does not hold any data.** It is a **logical layer**.
- The storage solution is still the **data lake**: ADLS Gen2 (Azure), S3 (AWS), Google Cloud Storage (GCP).
- Delta format is created *within* that storage.
- *Delta table* = a table you register on top of Delta-format data (underlying data is stored in Delta format).

### 4.4 The Delta log (transaction log)

The Delta log is a **transaction log**. It keeps:

- every transaction (insert, update, delete…)
- the metadata
- the history of the table

How it behaves:

1. You write a Parquet file → log says **"add this file"**.
2. A second file arrives → log says **"add this file"** (same log, new entry).
3. You remove/replace a file → log says **"remove this file"**. The physical file is *not* necessarily deleted, it's simply **no longer referred to** by the log. This is called **tombstoning** (the file is "marked as dead"). *Interview keyword, remember it.*

**Rule:** only files that are **referred to by the log** are read when the table is queried.

Because the log tracks every transaction, it enables **ACID** and **versioning** (everything you'd compare with a SQL Server).

### 4.5 How Delta Lake gives you ACID: atomicity example

Suppose file 1 was written successfully and recorded in the log. On the next day a second file is being written but the write **gets corrupted/interrupted halfway**. Part of the data physically landed in the folder, but the transaction never completed, so **the log never records it**.

→ When you query, Delta only reads what the log refers to → the half-written file is **ignored**. That is **atomicity**: *a transaction either fully succeeds or it's as if it never happened*, even if some bytes are sitting in the folder.

> **Interview answer, atomicity in Delta Lake:** a file counts only once its transaction is committed to the Delta log. Corrupt/partial files without a log entry are never read.

**ACID refresher:**
- **Atomicity:** all or nothing.
- **Consistency:** data moves from one valid state to another.
- **Isolation:** concurrent transactions don't interfere.
- **Durability:** once committed, it stays committed.

---

## 5. Environment setup: two paths

You need a place to practise. You can pick either path:

- **Path A:** Azure free account + Azure Databricks + Unity Catalog (shows the full real-world setup, including external storage and permissions). Recommended if you want real-world, interview-ready experience with credentials, external locations and RBAC.
- **Path B:** **Databricks Free Edition** (no cloud account, no credit card, quick start).

> Why a cloud account at all? In the real world you always work with cloud storage, external locations and permissions. Setting these up yourself is something interviewers love to probe ("have you actually configured this?"). Community Edition is only good for practising PySpark code; it can't show you these steps.

---

## 6. Path A: Azure + Databricks + Unity Catalog (step by step)

### 6.1 Create an Azure free account

1. Search *"Azure free account"* → click the first link → choose **"Try Azure for free"** (NOT *Pay-as-you-go*; that one charges you as you use services).
2. Sign in with a Microsoft account (create one if you don't have it).
3. Fill in the personal details form, then **Sign up**.
4. It asks for **card details**. Don't worry, it's only to verify that you're a real person. You get **$200 credit for 30 days**. After that, if you don't upgrade, services are **automatically cancelled/nullified and you are not charged**. (All cloud providers, e.g. AWS, GCP, Snowflake, work this way.)
5. Optionally upgrade to pay-as-you-go later if you want to keep learning.

Then open the **Azure Portal** (`portal.azure.com`) and sign in. Use the search bar at the top to find any service.

### 6.2 Resource group

A **resource group is just a folder** that holds related resources (storage account, Databricks, ADF, Synapse, etc.). Azure's hierarchy requires every resource to live in one.

- Search **Resource Group** → **Create** → name it (e.g. `RG-DeltaLake`) → pick any region → **Review + create** → **Create**.
- Region doesn't matter much for a free account. Just be consistent (keep all resources in the same region).

### 6.3 Storage account = your data lake (ADLS Gen2)

Inside the resource group → **Create** → search **Storage account**.

| Setting | Value / why |
|---|---|
| Name | Must be **globally unique** (if taken, add your name/suffix) |
| Performance | **Standard** |
| Redundancy | **LRS** (locally redundant, cheapest, a copy within the same data centre) |
| **Hierarchical namespace** | ✅ **MUST be enabled** (Advanced tab). Without it, Azure creates a plain **Blob storage** instead of a **data lake**. Hierarchical namespace lets you create real folders. |

Everything else (networking etc.) can stay default → **Review + create** → **Create**.

> Tip: always practise with an **external** storage account, because that's what you'll face in real projects. Configuring permissions on it tests your credibility in interviews.

**Storage account services (quick tour):** *Containers* (this is the data lake), *File shares* (a place where anyone can drop files), *Queues* (messaging for streaming), *Tables* (key-value semi-structured data). We only need **Containers**.

Create **two containers**:
- `raw`: where we'll write our data
- `metastore`: the default storage for the Unity Catalog metastore (Databricks uses it to store managed data)

### 6.4 Create the Azure Databricks workspace

Resource group → **Create** → search **Azure Databricks** (the Microsoft one, not "access connector").

- Workspace name: anything.
- **Pricing tier: Premium** (or *Trial – 14 days Premium*). **Standard does NOT support Unity Catalog.**
- **Managed resource group name:** Databricks uses this RG to hold the VMs and managed data (the "compute plane"/"data plane"). You never touch it, just give it a name (e.g. `managed-rg-databricks`).
- Next → Next → Review + create → Create.

> Azure Databricks is a "first-party" service in Azure but it is the same Databricks you'd see on other clouds.

### 6.5 Access connector (the "ID card" for Databricks)

**Problem:** Databricks wants to read/write your ADLS Gen2, and ADLS says *"Who are you? I don't know you."* So we need an identity that ADLS trusts.

**Solution: the Access Connector for Azure Databricks.**

- Think of it as an **ID card / permit**. We give the *connector* permission on the storage account; Databricks then uses the connector to access storage indirectly.

Steps:
1. Resource group → Create → search **Access connector for Azure Databricks** → name it → Create.
2. Go to your **storage account → Access control (IAM) → Add role assignment**.
3. Role: **Storage Blob Data Contributor** → Next → assign access to **Managed identity** → select members → pick your **access connector** → Review + assign.

This is **RBAC** (role-based access control). Keep the access connector's **Resource ID** handy (copy it from its overview page); you'll paste it into Databricks later.

### 6.6 Launch the workspace: quick tour

Open the Databricks resource → **Launch workspace**. Left pane, in plain words:

- **Workspace:** your folders and notebooks (99.9% of your time is spent here)
- **Recents:** recent notebooks, workflows, etc.
- **Catalog:** where databases/schemas/tables live (was formerly "Data Explorer"), the most important one for us
- **Workflows:** build ETL pipelines/jobs
- **Compute:** clusters (you *configure*, Databricks creates the VMs)
- **Marketplace:** third-party tools/data
- **SQL editor / Queries / Dashboards:** for analysts: write SQL (feels like SQL Server/Postgres/MySQL workbench) and build dashboards (like Power BI/Tableau)
- **Data Engineering:** *Jobs*, *Data ingestion*, **Delta Live Tables**, *Job runs* (monitor pipelines)
- **Machine Learning:** models

### 6.7 Unity Catalog: create a Unity metastore

By default the Catalog shows the old **Hive metastore** (Legacy). With the legacy approach you could not create multiple catalogs, so they just named the legacy catalog `hive_metastore`. We want **Unity Catalog**, and for that we need a **Unity metastore** attached to the workspace.

> Databricks may auto-create a metastore for you. **We don't use it** and create our own because (a) in the real world you create your own, and (b) a metastore covers all your catalogs and workspaces: it's very important.
> **You can only create one metastore per region.** Pick a region you haven't used, or delete/re-use the existing one.

**Reaching the account console (the "Manage account" problem).** Unity metastore creation is done in the **Databricks account console**. The *Manage account* button often doesn't show up for your normal email. Workaround:

1. Search Google for **`accounts.azuredatabricks.net`** and open it.
2. It asks for a Microsoft Entra ID login. Your Gmail won't work directly. In the Azure Portal go to **Microsoft Entra ID → Users → your user** and copy the user principal name (it looks like `yourname_gmail.com#EXT#@...onmicrosoft.com`, the "hashtag/external" email).
3. Use that email to sign in (use *Forgot password* to set a new password if needed).
4. Once inside the console, go to **User management → Add user** and add your **normal Gmail** as an **account admin**. After that, the *Manage account* button appears under your normal account too.

**Create the metastore (console → Catalog → Create metastore):**

| Field | What to enter |
|---|---|
| Name | e.g. `delta_metastore` |
| Region | Same region as your workspace |
| ADLS Gen2 path | `abfss://metastore@<storage-account-name>.dfs.core.windows.net/` (**add the trailing `/`**) |
| Access connector ID | The **Resource ID** of the connector you created |

- The ADLS path is where **managed table data** is kept by default (managed = Databricks manages the data).
- The **path is technically optional**, but you should **always set the location at the metastore level**. If you skip it, you'd have to specify a storage location for *every catalog* you create, which is not good practice.

**URL syntax reminder:** the Azure portal shows `https://` endpoints, but Databricks wants **ABFSS**:
`abfss://<container>@<storage-account>.dfs.core.windows.net/<folder>`
(*abfss*, with two *s*; the container name before the `@`; the storage account name after.)

Then: **Assign to workspace → pick your workspace → Assign → Enable**. Unity Catalog is now enabled. 🎉 Refresh the workspace and open Catalog: you can now see a **+** to create catalogs.

**Common permission error:** *"User does not have CREATE ... on metastore"* when creating credentials/external locations. Cause: the metastore admin is the `#EXT#` account, not your normal login.
**Fix:** In the console go to your metastore → **Permissions/Configuration → Edit → set yourself (normal account) as the admin → Save.**

### 6.8 Create a cluster (compute)

Compute → **Create compute**:
- Policy: **Personal compute** (we don't need heavy compute)
- Runtime: **15.4 LTS** (long-term support). Unity Catalog badge should be visible.
- Node type: small (e.g. **DS3_v2**)
- **Terminate after: 20 minutes** of inactivity
- Create. (It takes a few minutes: Databricks spins up VMs inside your *managed* resource group for driver + worker.)

### 6.9 Create the catalog, storage credential and external location

**Catalog:** Catalog → **+ → Add a catalog** → name (e.g. `delta_catalog`) → type *Standard*.
Storage location can be left blank (it uses the metastore's default location → it's a *managed catalog*). You can skip the permission-granting wizard for now.

**Storage credential:** Catalog → **External data → Credentials → Create credential** → type *Azure managed identity* → name → paste the **access connector Resource ID**. (This is just the "gift wrapper" around the access connector, so Databricks can use it as a credential.)

**External location:** External data → **Create external location**:
- Name: e.g. `ext_data_lake`
- URL: `abfss://raw@<storage-account>.dfs.core.windows.net/`
- Storage credential: the one you just created

Why do this? Databricks needs to be told *"this is a location you're allowed to read/write"*. We scope it to the **container level**. (You can also create external locations with 3–4 lines of SQL, but the UI is faster.)

> Remember the chain: **Storage account → Access connector (with RBAC role) → Storage credential → External location → used by your tables.**

### 6.10 First notebook

Workspace → Create → **Folder** (e.g. `Delta Lake Tutorial`) → Create → **Notebook**.

- Rename it (best practice) e.g. `1_delta_lake`.
- Top-right: **Connect** → pick your cluster. (**Run all** executes the whole notebook.)
- Cells default to Python. You can change the language per cell, or use **magic commands**: `%sql`, `%python`, `%md`.
- `%md` makes markdown cells: use `#` for headings, `**bold**` etc. Use them to make your notebooks readable. Treat each notebook as a **chapter** of your notes.

Create the schema (database) to hold your tables:

```sql
CREATE SCHEMA delta_catalog.raw;
```

(No location given → it's a *managed schema* → stored in the metastore's default location.)

> **Heads-up:** Databricks Assistant auto-suggestions can write wrong code (wrong table names, stray `=` signs, missing `return`). Accept suggestions carefully and read what it writes.

---

## 7. Path B: Databricks Free Edition (no cloud needed)

**What it is:** Databricks launched **Free Edition**. It is a **production-ready workspace with all features**, unlike *Community Edition* (very few features, and being phased out).

**Sign up:**
1. Search "Databricks Free Edition" → open the page → **Try Databricks**.
2. ⚠️ **Don't click "Continue with Express setup"**. That is a free *trial* with credits; once exhausted you pay.
3. Click **"Looking for Databricks Free Edition"** instead.
4. Use any normal email (no business/student email, no credit card).
5. To log in again later: *Try Databricks* page → **"Already have an account? Log in"** (the link right below).

**What you get by default:**
- **Catalog:** one default catalog called `workspace` (you can create your own, e.g. `delta_lake`: Catalog → **+ → Create a catalog** → unique name → Configure → Save). You also get a `default` schema and `information_schema`.
- **Serverless compute** for PySpark/notebooks (Databricks fully manages it; nothing created in a cloud account of yours) **and a serverless SQL warehouse**. Two kinds of compute: *all-purpose* and *SQL warehouse*.
- **Storage:** your data goes to a **default storage location** (it's actually backed by an AWS account that Databricks associates with your workspace; you don't see or manage it). Remember the principle: **Databricks only registers *metadata/tables*; the actual data always lives outside it** in cloud storage.
- **Volumes** replace DBFS. A **volume** is registered in a catalog/schema and lets you store unstructured, semi-structured and structured files under Unity Catalog governance. For these notes just treat a volume as your "destination folder/parent folder".

**Creating a managed volume:** Catalog → your catalog → schema → **Create → Volume** → name (e.g. `delta_volume`) → *Managed volume* → Create. Inside it you can create directories hierarchically (**Create directory**), and you can copy a folder's path using the double-arrow "copy path" icon.

**Free Edition limitations to know:**
- The serverless runtime isn't always the latest, so some brand-new features (e.g. the identity generator in Delta API, Part 2) may not work there. They work on all-purpose compute with runtime **16+**.
- The free quota can run out: if a notebook errors due to quota/concurrency, **terminate other attached notebooks, reattach, or wait 15–30 minutes**. It recovers by itself.
- If the UI shows stale data (e.g. missing files in a volume), **refresh the browser page**.
- You can't read a single Parquet file out of a Delta folder directly (Delta complains about the transaction log). To inspect one, download it and open it in a Parquet viewer.

**Notebook organisation tip:** keep one notebook per chapter (`1_delta_lake`, `2_delta_lake`, …) in a folder, so your notebooks double as revision notes.

---

## 8. Quick revision: Part 1 in one page

- **Warehouse** (dimensional model in SQL DBs: ACID but doesn't scale cheaply) → **Data lake** (any data, cheap, bad for BI → duplicate ETL) → **Lakehouse** (lake + warehouse via an open table format).
- **Delta Lake = open table format**. Not storage. **Delta format = Parquet files + `_delta_log`.** No `.delta` extension.
- **Delta log** = transaction log (JSON files in order: add / remove / metadata). One log per table. Only files referenced by the log are read.
- **Tombstoning** = a file removed in the log is "dead" but may still sit in storage.
- **Atomicity** in Delta = incomplete writes aren't in the log, so they're never read.
- Storage solution names: **ADLS Gen2 (Azure) / S3 (AWS) / GCS (GCP)**: Delta lives *inside* these.
- **Azure setup chain:** Resource group → ADLS Gen2 (with **hierarchical namespace**) → Databricks **Premium** workspace → **Access connector** with **Storage Blob Data Contributor** → **Unity metastore** (set location at metastore level, one per region) → assign workspace → cluster → catalog → storage credential → external location.
- **Free Edition path:** serverless compute, default storage, volumes; no cloud account needed.

### Likely interview questions from this part
1. What is Delta Lake: file format, table format or storage? *(Open table format; logical layer; Parquet + Delta log.)*
2. Why did the lakehouse come about? *(Lake was cheap/flexible but bad for BI → duplicate ETL into warehouses; lakehouse removes the duplication.)*
3. What is the Delta log and what does it store? *(Transaction log: adds, removes, metadata, history.)*
4. What is tombstoning?
5. How does Delta Lake guarantee atomicity? *(Uncommitted/corrupt files aren't in the log, so they're never read.)*
6. Why do we need an access connector and external location?
7. Why must hierarchical namespace be enabled on the storage account?
8. Why set a location at the Unity metastore level?

---

**➡️ Say "next" when you're ready for Part 2** (creating Delta tables, Delta log in action, deletion vectors, time travel, VACUUM, utility commands, cloning).
