# Module A2 — Linked Services, Integration Runtime & Datasets
## Part 1 of 3

**Purpose of this module:** Connect Data Factory to real data stores and compute, and understand how datasets describe data shape.

**Subtopics in this module (14 total):**
1. Linked service concept
2. ADLS Gen2 linked service
3. Blob Storage linked service
4. Azure SQL DB / Managed Instance linked service
5. Synapse Analytics linked service
6. Azure Databricks linked service
7. REST / HTTP linked service
8. Authentication: Account Key & SAS token
9. Authentication: Service Principal
10. Authentication: Managed Identity
11. Key Vault-backed secrets in linked services
12. Self-hosted IR installation & registration
13. IR sharing across factories
14. Dataset concept & schema
15. Parameterized datasets

*(Note: that's actually 15 line items because "Dataset concept & schema" and "Parameterized datasets" are two — the roadmap listed 14 bullet groups but 15 distinct teachable units. I'm calling this out per the instruction to flag if a list looks incomplete/miscounted. If your roadmap intends something different, tell me and I'll adjust — otherwise I'm proceeding with all 15 units, none dropped.)*

**Part 1 covers subtopics 1–5.** Part 2 will cover 6–10. Part 3 will cover 11–15 plus the full Mastery Check.

---

## 0. Before You Touch Anything: Module Setup

### 0.1 Git branch for this module

Run these from your local clone of your ADF conventions repo:

```bash
git checkout main
git pull origin main
git checkout -b feature/A2-linked-services-ir-datasets
```

If you deleted any Azure resources after Module A1 (per A1's cleanup step), here's how to restore what A2 depends on from GitHub, assuming A1 published ARM templates / pipeline JSON to `/modules/A1-<slug>/`:

- Recreate the Resource Group and Storage Account manually (ARM templates don't recreate names that must stay globally unique automatically without you supplying the name again) — see 0.2 below for exact commands.
- If A1 exported an ADF ARM template (`arm_template.json` + `arm_template_parameters.json`) via **Manage → ARM template → Export ARM template**, redeploy it with:

```bash
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/A1-<slug>/arm_template.json \
  --parameters modules/A1-<slug>/arm_template_parameters.json
```

- If you were using **Git integration mode** on the factory (recommended from A2 onward — see subtopic 1), you don't need to re-import anything by hand; connecting the factory to the repo re-hydrates everything under `/adf-repo-root` in the Studio automatically.

### 0.2 New Azure resources required for A2

Per your conventions (lowest-cost SKU, warn before anything billable):

| Resource | Needed for | Cost note | When to create |
|---|---|---|---|
| Storage account `stadflearningdev` with **Hierarchical Namespace (ADLS Gen2) enabled** | Subtopics 2, 3, 14, 15 | Storage accounts have **no fixed monthly fee** — you pay per GB stored + per transaction. A few MB of practice data costs fractions of a cent/month. If you already made this in A1, skip. | Now, if not already created |
| Azure SQL Database, **Basic tier (5 DTU) or Serverless Gen5 1 vCore with auto-pause** | Subtopic 4 | ⚠️ **Billable.** Basic tier ≈ $5/month if left running; Serverless with auto-pause (60 min idle) bills **per-second only while active**, and $0 for storage under the free amount is NOT guaranteed — expect a small storage charge (~$0.12/GB/month). If you have an Azure Free Trial or free-tier eligible subscription, Azure SQL DB is **not** part of the always-free tier, only the 12-month free trial credits cover it. | Only right before subtopic 4, and only if you want a live connection test — see note in that subtopic; you can also learn the linked service form fields without a live DB |
| Azure Synapse Analytics **workspace** (serverless SQL pool only — do NOT provision a dedicated SQL pool) | Subtopic 5 | ⚠️ Synapse **workspace creation itself is free**; the serverless SQL pool built into every workspace bills **per TB of data scanned** with no idle cost. A **dedicated SQL pool (DWU)** bills **hourly whether or not you query it** (tens of dollars/day) — we will NOT create one in this module. | Only right before subtopic 5, and only if you want a live connection test |

I will call out the exact `az` CLI / Portal steps for each resource **inside its own subtopic**, immediately before you'd need it, not all up front — so you're never provisioning something you don't use in the next 10 minutes.

**Cost control rule for this whole module:** Every linked service you build can be created and its form fully filled in, and even "tested" against a placeholder, without ever running a pipeline. Creating a linked service itself costs **nothing** — only the underlying data store resource (SQL DB, Synapse) does, and only while it's running. I will tell you exactly when to pause/delete each one.

### 0.3 Dataset for this module

**Decision: Option (a) — small inline sample dataset**, because the goal of A2 is to prove *connectivity and shape-description*, not to practice data volume or complex transforms (that's Intermediate-tier). A tiny, obviously-structured CSV lets you visually confirm "yes, ADF read this file correctly" in seconds.

Save this as `employees.csv` (10 rows, 4 columns — deliberately simple so schema drift is easy to see later):

```csv
EmployeeID,FullName,Department,Salary
1,Asha Rao,Engineering,95000
2,Ben Cole,Marketing,62000
3,Chen Wei,Engineering,98000
4,Divya Nair,Finance,71000
5,Evan Kim,Marketing,64000
6,Farah Ali,Engineering,101000
7,Gustavo Melo,Finance,73500
8,Hana Suzuki,Sales,58000
9,Ivan Petrov,Sales,60000
10,Julia Kowalski,Finance,76000
```

Upload path (per your module-namespaced convention):
```
stadflearningdev / raw / A2 / employees.csv
```

**Exact upload steps:**
1. Portal → your storage account `stadflearningdev` → left nav **Data storage → Containers**.
2. If a `raw` container doesn't exist yet: **+ Container** → name `raw` → Public access level: **Private** → Create.
3. Open the `raw` container → **+ Add Directory** → name `A2` (this only works because Hierarchical Namespace/ADLS Gen2 is enabled — plain Blob Storage doesn't have real directories, just name-prefix simulation).
4. Open the `A2` folder → **Upload** → select your saved `employees.csv` → Upload.

Also duplicate the same file into a `raw/A2/blob-demo/` "folder" so you have one file reachable via both the ADLS Gen2 connector and the plain Blob Storage connector for subtopics 2 and 3 — same file, two connector types, so you can see the difference in linked service *config*, not confuse yourself with two different files.

---

## Subtopic 1 — Linked Service Concept

### 1. WHAT we are doing
A **Linked Service** in Azure Data Factory is a **connection definition** — it stores everything ADF needs to *establish a connection* to an external system: the endpoint/server address, the authentication method and credentials (or a pointer to where credentials live), and which compute (Integration Runtime) should be used to actually make the network call. A Linked Service is **not** the data itself and it is **not** the shape of the data — it answers only "how do I reach this system and prove who I am," nothing more.

Think of it as the electrical outlet in the wall: it doesn't know what device is going to be plugged in, it just supplies validated power to whatever plugs in later (that "whatever" is the Dataset, covered in subtopic 14).

### 2. WHY we are doing it
In production, engineers separate *connection* from *what you do with the connection* for three concrete reasons:

- **Reusability** — one Linked Service to `stadflearningdev` can back 40 different Datasets and Pipelines. If you hard-coded the connection string into every activity, changing a password would mean editing 40 places instead of 1.
- **Credential centralization / security** — Linked Services are the single place credentials are referenced, which is what makes Key Vault integration (subtopic 11) possible: rotate a secret in one vault, every Linked Service picks it up on next run, zero pipeline redeployment.
- **Environment promotion** — when you move a pipeline from Dev → Test → Prod (via ARM template deployment, which you'll do at the end of every module in this course), the *pipeline JSON* stays identical across environments; only the Linked Service's parameter values change (different server names, different vaults). This is the mechanism that makes CI/CD for data pipelines possible at all.

### 3. WHERE ELSE it applies
The exact same "connection object separate from data-shape object" pattern exists in:
- **SSIS** — Connection Managers play this role.
- **Power BI / Power Query** — Data Source Settings/credentials store.
- **Informatica / Talend** — Connection objects.
- **dbt** — `profiles.yml` connection blocks.
- **Airflow** — Connections (stored in the metadata DB or a secrets backend).
Every mature orchestration or ETL tool converges on this pattern because the reusability/security reasons above are universal, not ADF-specific — this is a transferable concept, not ADF trivia.

### 4. HOW to build it (Azure Portal / ADF Studio)
You don't build a "bare" linked service in isolation as a first move in production — but to learn the mechanics, here's the generic path used for **every single connector type** in this module. The specific fields differ per connector (covered in each subtopic below); the *path* to get to the form is always this:

1. Open **Azure Data Factory Studio** (portal → your ADF `adf-learning-dev` → **Launch Studio**, or go directly to `https://adf.azure.com`).
2. In the left-hand vertical icon rail, click the **toolbox/wrench icon** labeled **Manage**.
3. Under the **Connections** section header, click **Linked services**.
4. Click **+ New** (top-left of the pane).
5. A right-hand panel opens with a searchable gallery of connector tiles grouped by category (Azure, Database, File, Generic protocol, etc.). Search box is at the top.
6. Select a connector tile → **Continue**.
7. Fill in the connector-specific form (Name, integration runtime, auth method, credentials).
8. **Name** field: use your naming convention — `LS_<System>_<Purpose>`, e.g. `LS_ADLS_stadflearningdev`.
9. Click **Test connection** (bottom of form) before saving — this actually attempts the network call/auth handshake right now, so you get immediate pass/fail feedback instead of discovering a typo when a pipeline fails at 2am.
10. Click **Create**.
11. Back in the Manage → Linked services list, your new linked service now appears with a status icon.

**Before subtopic 2 onward, also set this up once** (applies to the whole factory, not per-linked-service): enable **Git integration** so every Linked Service you create is versioned automatically.
- **Manage → Git configuration → Configure** (or the prompt that appears on first Studio launch).
- Repository type: **GitHub** (or Azure DevOps Git if your org uses that).
- Authorize your GitHub account, pick the repo you use for this course, root folder e.g. `/adf-repo-root`, collaboration branch `main`.
- From this point on, ADF Studio in **Git mode** saves your work to a **working branch**, not live — nothing is actually live in the service until you click **Publish**. This is why your existing feature-branch git workflow (0.1 above) and ADF's own internal Git mode are two *separate but complementary* layers: your `feature/A2-...` branch is where the *exported* artifacts and README live in your own workflow; ADF's Git mode is what the *Studio itself* uses to save JSON as you click around. Don't conflate them.

### 5. EDGE CASES & gotchas
- **A Linked Service that "tests successful" can still fail at pipeline runtime.** Test Connection typically only validates that authentication succeeds and the endpoint is reachable — it does **not** guarantee a specific file path, table, or container exists, and it does not check IR network egress rules under load. Don't treat a green checkmark as "pipeline will definitely work."
- **Deleting or renaming a Linked Service breaks every Dataset referencing it**, and datasets don't warn you at delete-time in older Studio versions in all cases — always check **"Related"** tab (right-click the linked service in the factory resource tree → or open the linked service → look for a dependency indicator) before deleting.
- **Linked Service credentials stored inline (not via Key Vault) are visible in plaintext inside the exported ARM template / pipeline JSON** unless you mark the parameter as a `SecureString` — and even then, "secure" in ARM template parameters only means "hidden in the Portal's deployment history UI," not encrypted at rest in your git repo. This is precisely why subtopic 11 (Key Vault-backed secrets) exists and why production teams treat "store secrets directly in a Linked Service" as an anti-pattern from day one, not just a nice-to-have.
- **Common interview question:** "What's the difference between a Linked Service and a Dataset?" — be able to say, crisply: *Linked Service = connection + auth; Dataset = a named, schema-aware pointer to a specific object (table/file/path) reached through a Linked Service.* People who blur these two in an interview signal they've only clicked around ADF, not understood its object model.
- **Quota**: there's a soft limit of a few thousand objects (linked services + datasets + pipelines combined) per factory before Studio's UI responsiveness degrades noticeably — irrelevant at your current scale, but you'll see this mentioned in "ADF at scale" articles and it's a fair interview/trivia question.

---

## Subtopic 2 — ADLS Gen2 Linked Service

### 1. WHAT we are doing
Creating a Linked Service that lets ADF authenticate to and communicate with an **Azure Data Lake Storage Gen2** account — a Blob Storage account with **Hierarchical Namespace (HNS)** turned on, which gives it real directory semantics, POSIX-style ACLs, and is the standard landing zone for raw/curated data in nearly every modern Azure data platform.

### 2. WHY we are doing it
ADLS Gen2 is the de facto **"raw" and "curated" zone** in the medallion architecture (bronze/silver/gold) used across almost all Azure data platforms. Nearly every pipeline you build for the rest of this roadmap — including Intermediate and Capstone modules — will read from or write to ADLS Gen2 at some point, so this Linked Service is the single most-reused object you'll create in the entire course.

### 3. WHERE ELSE it applies
- **Databricks** mounts/reads ADLS Gen2 directly (Unity Catalog external locations use the exact same underlying storage).
- **Synapse Analytics** serverless SQL pools query ADLS Gen2 files directly via `OPENROWSET`, no copy needed.
- **Power BI** dataflows can source directly from ADLS Gen2.
- Outside Azure, the same "object storage as the data lake" pattern is AWS S3 + Glue, or GCP Cloud Storage + BigQuery external tables — the *concept* (cheap, durable, hierarchical object storage as the landing zone) is industry-standard, only the vendor name changes.

### 4. HOW to build it step by step
**If you haven't created the storage account yet:**
1. Portal → **Create a resource** → **Storage account**.
2. Resource group: `rg-adf-learning`. Name: `stadflearningdev` (must be globally unique lowercase alphanumeric — append digits if taken, but keep documenting the real name you used in your README).
3. Region: same region as your ADF (reduces egress cost/latency — check what you picked in A1).
4. Performance: **Standard**. Redundancy: **LRS** (cheapest; fine for a learning environment, not what you'd pick for real production DR).
5. **Advanced tab → Data Lake Storage Gen2 → check "Enable hierarchical namespace."** This single checkbox is what makes it ADLS Gen2 instead of plain Blob Storage — it cannot be toggled after creation without a migration tool, so get it right now.
6. Review + Create.

**Now the Linked Service itself:**
1. Manage → Linked services → **+ New**.
2. Search "**Azure Data Lake Storage Gen2**" → select it → Continue.
3. Name: `LS_ADLS_stadflearningdev`.
4. Integration runtime: leave as **AutoResolveIntegrationRuntime** (the default Azure-managed compute — fine since both ADF and the storage account are in Azure; you'll learn when this changes in subtopic 12).
5. **Authentication method** dropdown — for this first pass, pick **Account key** (SAS token, Service Principal, and Managed Identity are their own dedicated subtopics 8–10; here we just get the connection working with the simplest method).
6. **Account selection method**: **From Azure subscription** → pick your subscription → pick `stadflearningdev` from the storage account dropdown (this auto-fills the endpoint URL and silently pulls the key behind the scenes — convenient for learning, but note in production teams often prefer "Enter manually" + Key Vault so the Portal UI never has implicit access).
7. Click **Test connection** → should return green "Connection successful."
8. **Create**.

### 5. EDGE CASES & gotchas
- **HNS cannot be enabled retroactively on an existing plain Blob Storage account** in the general case — if you started with plain Blob Storage in A1, you cannot flip it to ADLS Gen2 later without Microsoft's separate one-time migration tooling (and even that has real limitations/downtime). Get this decision right at creation time.
- **"Storage account" vs "ADLS Gen2 account" is the exact same resource type (`Microsoft.Storage/storageAccounts`)** — this trips people up in interviews. There is no separate ARM resource type for "ADLS Gen2"; it's a Blob Storage account with the HNS feature flag on. Know this cold.
- **Firewall/private endpoint gotcha**: if you later lock the storage account's networking to "Selected networks" or disable public access, `AutoResolveIntegrationRuntime` (which runs on Microsoft's shared, non-dedicated network) can no longer reach it — you'd need a Self-hosted IR or Managed VNet IR at that point. Not relevant to you yet at this stage of the roadmap, but it's the #1 reason a Linked Service that worked yesterday suddenly fails today in real environments, and a very common interview question.
- **Region mismatch cost trap**: cross-region traffic between ADF and Storage incurs bandwidth egress charges and added latency — always match regions unless you have a specific DR reason not to.
- **Case sensitivity**: ADLS Gen2 paths are case-sensitive on Linux-backed storage even though the Portal UI sometimes displays them forgivingly — `raw/A2/employees.csv` and `raw/a2/employees.csv` are different paths. This causes silent "file not found" errors that look like typos but are actually casing bugs.

---

## Subtopic 3 — Blob Storage Linked Service

### 1. WHAT we are doing
Creating a Linked Service using the **Azure Blob Storage** connector (a distinct connector from "Azure Data Lake Storage Gen2" in ADF's gallery, even though — as noted above — they can point at the exact same physical storage account).

### 2. WHY we are doing it
You'll encounter two situations in real jobs: (a) legacy pipelines built years ago against plain Blob Storage before ADLS Gen2 existed or before a team adopted HNS, and (b) some third-party tools/exports still only produce flat Blob containers. Knowing both connectors — and precisely how they differ under the hood — lets you read someone else's pipeline JSON and immediately know whether you're dealing with hierarchical-namespace-aware behavior or flat blob-name-prefix behavior.

### 3. WHERE ELSE it applies
Any Azure service that predates or doesn't need hierarchical namespace still uses plain Blob Storage as its default: Azure Functions storage backend, App Service diagnostics logs, Azure Media Services, many SaaS export targets ("export to your Azure Blob container") — you'll see the plain Blob connector far more often than you'd expect even in modern estates, because not every producer of data cares about ADLS Gen2 semantics.

### 4. HOW to build it step by step
1. Manage → Linked services → **+ New**.
2. Search "**Azure Blob Storage**" → select the **Azure Blob Storage** tile (note: do *not* pick "Azure Data Lake Storage Gen2" — they sit right next to each other in the search results and are easy to fat-finger) → Continue.
3. Name: `LS_Blob_stadflearningdev`.
4. Integration runtime: `AutoResolveIntegrationRuntime`.
5. Authentication method: **Account key** (again, for now — SAS/SP/MI covered later).
6. Account selection method: **From Azure subscription** → your subscription → `stadflearningdev` (yes, same storage account you used in subtopic 2 — that's intentional, so you can directly compare the two connector types against identical underlying storage).
7. Test connection → Create.

### 5. EDGE CASES & gotchas
- **On an HNS-enabled account, the plain Blob Storage connector still technically works**, but you lose directory-aware operations (like atomic folder rename/delete, ACL-based security) — ADF will treat your `A2/blob-demo/` "folder" as just a name prefix on blob names, not a real filesystem object. For an account with HNS on, always prefer the ADLS Gen2 connector; only reach for the plain Blob connector when the account genuinely has HNS *off*.
- **Blob Storage access tiers (Hot/Cool/Archive)** matter here in a way they don't for compute-adjacent stores: if a blob is in the **Archive** tier, ADF's copy activity will **fail outright** — Archive blobs must be rehydrated to Hot/Cool first (which itself takes hours and costs money), ADF cannot read them directly. This is a real production incident category — someone lifecycle-manages old files into Archive to save cost, then a pipeline referencing them starts failing with an opaque error.
- **Connection string vs Account key vs SAS confusion**: the older "Connection string" auth option (visible in the dropdown for backward compatibility) embeds the account key *inside* a single string — functionally identical risk profile to "Account key" auth, just a different UI presentation. Don't think of it as a separate, more-secure method.
- **Interview question**: "Storage account key rotation — what breaks?" Answer: any Linked Service using **Account key** auth with the key entered directly (not via Key Vault reference) will start failing the moment you rotate the key in the Portal, until someone manually updates every affected Linked Service — this is the exact operational pain that Managed Identity (subtopic 10) and Key Vault-backed secrets (subtopic 11) exist to eliminate.

---

## Subtopic 4 — Azure SQL DB / Managed Instance Linked Service

### 1. WHAT we are doing
Creating a Linked Service to connect ADF to a **relational database** — either **Azure SQL Database** (a fully-managed single-database PaaS offering) or **Azure SQL Managed Instance** (a PaaS offering that behaves much more like a full on-prem SQL Server instance, supporting cross-database queries, SQL Agent, linked servers, etc.). ADF exposes these as **two separate connector tiles** because their connection semantics and some capabilities differ, even though the underlying T-SQL dialect is nearly identical.

### 2. WHY we are doing it
Relational databases remain the backbone of transactional systems (order systems, CRMs, ERPs) that data platforms constantly need to extract from, and are equally common as **sink** targets for curated/reporting layers that BI tools query. Almost every real-world ADF pipeline touches a SQL database on at least one side (source or sink) — this is not an optional/rare connector, it's core.

### 3. WHY Azure SQL DB vs Managed Instance matters (the practical difference you need for the linked-service form)
- **Azure SQL Database**: single database, PaaS, no VNet requirement by default, connects over a public or private endpoint at `<server>.database.windows.net,1433`.
- **Azure SQL Managed Instance**: always deployed inside a **VNet** (no public endpoint by default), connects at `<mi-name>.<dns-zone>.database.windows.net,3342`, and because it's VNet-isolated, ADF typically needs either a **Managed VNet Integration Runtime** with a private endpoint, or a Self-hosted IR with network line-of-sight — this is a preview of why subtopic 12/13 (IR) exist: not every data store is reachable from the public internet, and MI is the clearest example of that in this whole module.

### 4. HOW to build it step by step

**Provisioning Azure SQL Database (⚠️ billable — read the cost table in section 0.2 first):**
1. Portal → Create a resource → **Azure SQL** → **SQL databases** → Create.
2. Resource group `rg-adf-learning`. Database name: `sqldb-adf-learning-dev`.
3. Server: **Create new** → server name (globally unique) → Authentication method: **Use SQL authentication** → set an admin login/password (write these down, you'll need them for the Linked Service in step 8 below, or better, put them straight into Key Vault per subtopic 11 once you reach it).
4. **Compute + storage → Configure database**: choose **Serverless** tier, **Gen5**, **1 vCore** (minimum), **Auto-pause delay: 60 minutes**. This is the cheapest configuration that still supports normal T-SQL.
5. Networking tab → **Allow Azure services and resources to access this server: Yes** (otherwise ADF's `AutoResolveIntegrationRuntime`, which runs on Microsoft's shared Azure network, cannot reach it at all).
6. Review + Create.

**Linked Service:**
1. Manage → Linked services → **+ New**.
2. Search "**Azure SQL Database**" → select → Continue. (If you provisioned Managed Instance instead, search "**Azure SQL Managed Instance**.")
3. Name: `LS_SQLDB_adflearningdev`.
4. Integration runtime: `AutoResolveIntegrationRuntime` (fine for Azure SQL DB with public access allowed; would need Self-hosted/Managed VNet IR for a locked-down MI).
5. Account selection method: **From Azure subscription** → pick subscription → server → database name.
6. Authentication type: **SQL authentication** (Service Principal and Managed Identity auth are covered as their own subtopics later — same connector, different auth dropdown value).
7. Enter the admin username/password you set during provisioning.
8. Test connection → Create.

### 5. EDGE CASES & gotchas
- **Serverless auto-pause means your *first* pipeline run after idle time will be noticeably slower** (a "cold start" of several seconds to ~1 minute while compute resumes) — don't mistake this for a broken Linked Service; it's expected serverless behavior and worth knowing so you don't "fix" something that isn't broken.
- **Firewall rules bite constantly**: even with "Allow Azure services" on, if you try connecting from **your own laptop** (e.g., via SSMS to inspect data) you'll get blocked until you add your client IP under the SQL server's **Networking → Firewall rules**. This is one of the most common "why can't I connect" support questions for beginners.
- **⚠️ COST REMINDER — pause/delete after this subtopic**: If you don't need the SQL DB running for the rest of today's session, you have two options: (a) leave Serverless auto-pause to handle it (zero compute cost once paused, small storage cost remains), or (b) if you provisioned Basic/Standard tier instead of Serverless, you must manually delete the database (Portal → SQL database → Delete) since those tiers do **not** auto-pause and bill continuously.
- **Interview question**: "Why would you pick Managed Instance over SQL Database for a migration project?" — Answer: MI supports cross-database queries, SQL Agent jobs, CLR, Service Broker, and closer on-prem SQL Server feature parity, which matters for lift-and-shift migrations where the app wasn't written for the PaaS single-database model. This is a real architecture decision, not trivia — expect it in senior interviews.
- **Connection string gotcha**: `Encrypt=True;TrustServerCertificate=False` should be your default for Azure SQL — setting `TrustServerCertificate=True` (sometimes copy-pasted from on-prem examples) disables certificate validation and is a real security regression that some tutorials teach carelessly.

---

## Subtopic 5 — Synapse Analytics Linked Service

### 1. WHAT we are doing
Creating a Linked Service to an **Azure Synapse Analytics** workspace — specifically, in this module, to its built-in **serverless SQL pool** (a query-on-demand endpoint that reads directly from files in ADLS Gen2 without needing data loaded into dedicated compute first).

### 2. WHY we are doing it
Synapse is where **curated/gold-layer analytical queries** typically live in a modern Azure warehouse architecture — it's the layer BI tools (Power BI) and analysts query, sitting "above" the raw ADLS Gen2 lake you set up in subtopic 2. Understanding the ADF → Synapse linked service now sets up later Intermediate-tier modules where you'll actually load curated tables into Synapse via ADF pipelines.

### 3. WHERE ELSE it applies
The serverless-SQL-over-lake-files pattern (query files directly, no ETL load step required first) is architecturally identical to **AWS Athena over S3**, **Google BigQuery external tables over GCS**, **Databricks SQL over Delta Lake**, and **Trino/Presto** in open-source stacks — this is a widely-adopted pattern called "lake house" querying, not a Synapse-only trick.

### 4. HOW to build it step by step

**Provisioning a Synapse workspace (workspace itself is free; only the pools you use cost money):**
1. Portal → Create a resource → **Azure Synapse Analytics** → Create.
2. Resource group `rg-adf-learning`. Workspace name: `synw-adf-learning-dev` (must be globally unique).
3. **Account settings**: pick your `stadflearningdev` storage account as the "Primary Data Lake Storage Gen2 account" (Synapse workspaces are always backed by an ADLS Gen2 filesystem for their own metadata/logs — reusing your existing account keeps you from spinning up yet another storage account). Create a new **filesystem/container** inside it, e.g. `synapse-fs`, when prompted.
4. **Security tab**: set a SQL admin login/password.
5. Skip the "Dedicated SQL pool" prompt if offered during setup — **do not** provision one; it bills hourly regardless of use, and we only need the free built-in serverless pool for this module.
6. Review + Create.

**Linked Service:**
1. Manage → Linked services → **+ New**.
2. Search "**Azure Synapse Analytics**" → select → Continue. (Note: the connector is literally named this even though you're pointing it at the serverless SQL endpoint, not a dedicated pool — ADF doesn't distinguish serverless vs dedicated at the connector-selection step, only in which server/database you target.)
3. Name: `LS_Synapse_synwadflearningdev`.
4. Integration runtime: `AutoResolveIntegrationRuntime`.
5. Account selection method: **From Azure subscription** → subscription → workspace `synw-adf-learning-dev` → for the database, target the built-in `master` database on the **serverless** endpoint (its server name ends in `-ondemand.sql.azuresynapse.net`), not the dedicated pool endpoint (`.sql.azuresynapse.net` without `-ondemand`).
6. Authentication type: **SQL authentication** using the admin credentials from provisioning.
7. Test connection → Create.

### 5. EDGE CASES & gotchas
- **Serverless SQL pool has no "pause" button because it has no persistent compute to pause** — you are billed strictly per TB of data scanned by queries you actually run, so simply *not running queries* costs nothing further. This is different from the SQL DB serverless auto-pause model in subtopic 4 — don't confuse "serverless" meaning the same billing mechanics across both services; here it's pure pay-per-query-byte-scanned, there it's pay-per-compute-second-while-resumed.
- **The single biggest new-learner mistake**: connecting the Linked Service to the **dedicated** SQL pool endpoint by accident (picking the wrong server name from the dropdown) and being surprised days later by an hourly bill — always double check you're targeting the `-ondemand` serverless endpoint unless a later module explicitly tells you to use dedicated.
- **Firewall**: same as Azure SQL DB — Synapse workspace networking has its own "Allow Azure services and resources to access this workspace" toggle (Portal → Synapse workspace → Networking) that must be enabled for `AutoResolveIntegrationRuntime` to reach it, and your own IP must be allow-listed separately if you want to query from Synapse Studio directly.
- **Interview question**: "When would you use Synapse serverless vs a dedicated SQL pool?" Answer: serverless for ad-hoc/exploratory querying directly over lake files with unpredictable, bursty usage (pay only for what you scan); dedicated for consistently high-concurrency, performance-SLA'd BI workloads where pre-loaded, pre-indexed columnstore data justifies paying for standing compute. Cost-conscious teams default to serverless until they have a proven, sustained reason not to.
- **Data format matters for scan cost**: serverless SQL pool billing is per-TB-scanned, so querying compressed **Parquet** files is dramatically cheaper than scanning raw **CSV** for the same logical data, because Parquet's columnar + compressed format means far fewer bytes get read off disk for a given query — a very real, very common cost-optimization interview/production topic that will resurface in Intermediate modules on file formats.

---

## Module A2 Progress Tracker

| # | Subtopic | Status |
|---|---|---|
| 1 | Linked service concept | ✅ Done (Part 1) |
| 2 | ADLS Gen2 linked service | ✅ Done (Part 1) |
| 3 | Blob Storage linked service | ✅ Done (Part 1) |
| 4 | Azure SQL DB / Managed Instance linked service | ✅ Done (Part 1) |
| 5 | Synapse Analytics linked service | ✅ Done (Part 1) |
| 6 | Azure Databricks linked service | ⬜ Not started (Part 2) |
| 7 | REST / HTTP linked service | ⬜ Not started (Part 2) |
| 8 | Authentication: Account Key & SAS token | ⬜ Not started (Part 2) |
| 9 | Authentication: Service Principal | ⬜ Not started (Part 2) |
| 10 | Authentication: Managed Identity | ⬜ Not started (Part 2) |
| 11 | Key Vault-backed secrets in linked services | ⬜ Not started (Part 3) |
| 12 | Self-hosted IR installation & registration | ⬜ Not started (Part 3) |
| 13 | IR sharing across factories | ⬜ Not started (Part 3) |
| 14 | Dataset concept & schema | ⬜ Not started (Part 3) |
| 15 | Parameterized datasets | ⬜ Not started (Part 3) |

**Mastery Check, recap, practice questions, and final "you're ready for A3 if..." checklist will appear at the end of Part 3**, once every subtopic is covered — not before, so nothing is tested before it's taught.

## Continuation instruction

Paste this back to me when ready:

> Continue Module A2, Part 2 of 3 — cover subtopics 6–10: Azure Databricks linked service, REST/HTTP linked service, Authentication (Account Key & SAS token), Authentication (Service Principal), Authentication (Managed Identity). Follow the same WHAT/WHY/WHERE/HOW/EDGE CASES structure, same depth, same cost-control and naming-convention rules as Part 1.
