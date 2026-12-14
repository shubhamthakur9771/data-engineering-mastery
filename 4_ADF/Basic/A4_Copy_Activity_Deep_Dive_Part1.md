# Module A4: Copy Activity Deep Dive — Part 1 of 3

> **Purpose:** Master the single most-used activity in ADF: moving data reliably between stores.
> **What I Must Be Able To Do:** Configure Copy activity for any source/sink combo, tune it for throughput, and diagnose a slow or failed copy from its metrics.

**This part covers:** Module setup (resources, git, dataset) + Subtopics 1–4:
1. Copy activity source/sink configuration
2. Supported connectors overview
3. Schema mapping (auto vs explicit)
4. Copy behavior: preserve hierarchy / flatten hierarchy / merge files

---

## 0. MODULE START

### 0.1 New Azure Resources Needed

**None beyond what you already have from A1–A3.** A4 runs entirely on:
- Your existing `rg-adf-learning` resource group
- Your existing `adf-learning-dev` Data Factory
- Your existing `stadflearningdev` ADLS Gen2 storage account (source AND sink for most exercises — you'll copy blob-to-blob within the same account, and blob-to-SQL if you already have a free-tier SQL DB from an earlier module)

If you do **not** yet have any SQL sink from a prior module, one optional (but recommended) addition:

**Azure SQL Database — Free tier (serverless, auto-pause)**
- Portal → **SQL databases** → **+ Create**
- Resource group: `rg-adf-learning`
- Database name: `sqldb-adf-learning-dev`
- Server: create new → name `sql-adf-learning-dev` → Auth: SQL auth → set admin login/password (save these — you'll need them for the Linked Service)
- Compute + storage → **Change configuration** → **Serverless** tier → **Free offer (if available in your subscription)** or **General Purpose, Standard-series (Gen5), 1 vCore, min vCores 0.5, auto-pause after 1 hour**
- Networking → **Allow Azure services and resources to access this server** = Yes
- ⚠️ **Billable warning:** Even serverless SQL DB bills for storage (~$0.12/GB/month) even while paused. Compute pauses to $0 after your idle delay, but it is not truly free unless you're inside the 12-month free-tier database credit. Check **Cost Management + Billing → Free services** to confirm you still have your free SQL DB quota (250 GB, 100,000 vCore seconds/month) before creating this.
- If you don't want this cost risk at all, **skip SQL for now** — Part 1–2 of this module only need Blob/ADLS as both source and sink, which is free (storage transaction cost only, effectively pennies for this data volume).

### 0.2 Git Workflow — Start of Module

```bash
# Make sure main is current
git checkout main
git pull origin main

# Create and switch to this module's feature branch
git checkout -b feature/A4-copy-activity-deep-dive

# Confirm branch
git branch --show-current
```

If any A1–A3 resources were deleted after your last module (per your cleanup habit), restore them from what's in GitHub before starting:

```bash
# Pull down the ARM templates / pipeline JSON from prior modules if resources were removed
git checkout main -- modules/A1-*/arm-template.json
git checkout main -- modules/A2-*/pipelines/
git checkout main -- modules/A3-*/pipelines/
```

Then re-import via ADF Studio → **Manage → ARM Template → Import**, or manually recreate the Linked Services (LS_ADLS_stadflearningdev, etc.) from your `/modules/A1-.../README.md` notes if you don't have ARM exports yet. If everything from A1–A3 is still live in your Data Factory, skip this step entirely.

### 0.3 Dataset for This Module

**Decision: Option (a) — small inline sample datasets**, because A4's goal is to demonstrate *mechanics* (schema mapping, copy behavior, fault tolerance, DIU/parallelism behavior, compression, write behavior) — not to prove you can handle "big data." A tiny, deliberately messy dataset teaches these concepts faster and cheaper than a large public dataset, and you can re-run copies dozens of times per day without worrying about transaction costs or SQL DB compute burn.

We'll use **three small files** you'll create and upload yourself. Save each as shown, then upload to your ADLS path.

**File 1 — `customers.csv`** (clean, well-typed — for basic copy + schema mapping demos)
```csv
CustomerID,FirstName,LastName,Email,SignupDate,Country
1,Asha,Rao,asha.rao@example.com,2023-01-15,India
2,Ben,Cole,ben.cole@example.com,2023-02-20,USA
3,Chen,Wu,chen.wu@example.com,2023-03-05,China
4,Dana,Ford,dana.ford@example.com,2023-04-11,UK
5,Elan,Singh,elan.singh@example.com,2023-05-30,India
```

**File 2 — `customers_dirty.csv`** (deliberately has 2 bad rows — for fault tolerance / skip incompatible rows demos)
```csv
CustomerID,FirstName,LastName,Email,SignupDate,Country
6,Farah,Khan,farah.khan@example.com,2023-06-01,India
7,George,NOT_A_DATE_VALUE,george@example.com,2023-07-02,USA
8,Hana,Lee,hana.lee@example.com,2023-08-03,Korea
INVALID_ROW_MISSING_COLUMNS,USA
10,Ivy,Patel,ivy.patel@example.com,2023-10-05,India
```
*(Row 7 has garbage in a column that will be mapped to a typed column later; the row with only 2 fields will fail schema validation — both are intentional.)*

**File 3s — a small folder-of-files structure** (for copy behavior: preserve/flatten/merge hierarchy demos)
Create a local folder `orders/` with 3 files inside a subfolder to simulate hierarchy:
- `orders/2023/orders_jan.csv`
- `orders/2023/orders_feb.csv`
- `orders/2024/orders_jan.csv`

Each with content like:
```csv
OrderID,CustomerID,OrderDate,Amount
101,1,2023-01-10,250.00
102,2,2023-01-18,90.50
```
(vary the numbers slightly per file so you can visually confirm which rows landed where after each copy behavior test.)

**Upload steps (Azure Portal, no CLI needed):**
1. Go to `stadflearningdev` storage account → **Containers** → open (or create) container `raw`
2. Create folder path `raw/A4-copy-activity/customers/` → upload `customers.csv` and `customers_dirty.csv` here
3. Create folder path `raw/A4-copy-activity/orders/2023/` → upload `orders_jan.csv`, `orders_feb.csv`
4. Create folder path `raw/A4-copy-activity/orders/2024/` → upload `orders_jan.csv`
5. Create an empty destination folder `raw/A4-copy-activity/sink/` (you can create empty "folders" in ADLS Gen2 by uploading a placeholder, or ADF will auto-create it on first write — either is fine)

⚠️ **Cost note:** Blob storage read/write transactions are billed at roughly $0.004–$0.05 per 10,000 operations depending on tier — for this exercise volume (dozens of copy runs on KB-sized files) your total cost will be a fraction of a cent. Not worth pausing/deleting between exercises.

---

## 1. Copy Activity Source/Sink Configuration

### 1.1 WHAT
The Copy activity is a single ADF pipeline activity with exactly three configuration areas that always appear regardless of which stores you connect: **Source** (where data is read from), **Sink** (where data is written to), and **Mapping/Settings** (how the two are reconciled and tuned). Every copy — file-to-file, file-to-database, database-to-database, API-to-file — uses this same three-part shape. The Source tab points at a **dataset** (or, in newer ADF, can point directly at a **linked service + inline dataset**), and the Sink tab does the same for the destination.

### 1.2 WHY
Production data engineering is, more than anything else, about **moving data from where it's produced to where it's consumed** — source systems (SaaS APIs, OLTP databases, files dropped by partners) are rarely where analytics or downstream apps read from. The Copy activity exists because doing this by hand (scripts, manual SSIS packages, ad hoc Python) doesn't scale to hundreds of pipelines, doesn't give you managed retry/monitoring/parallelism, and doesn't integrate with orchestration (triggers, dependencies, alerting) the way a first-class platform activity does. Nearly every ADF pipeline you'll ever build in a real job has at least one Copy activity in it — ingestion (raw landing), staging-to-curated moves, and export-to-downstream-systems are all Copy activities.

### 1.3 WHERE ELSE
- **Databricks / Synapse pipelines** use an almost identical Copy activity (Synapse Pipelines is literally built on the same engine as ADF).
- **AWS Glue** and **Fivetran** solve the same problem with different abstractions (Glue jobs, Fivetran connectors) but the source→sink→mapping mental model is universal across ETL/ELT tools.
- **SSIS** (if your org is migrating from on-prem) has a near-1:1 conceptual mapping: SSIS "Data Flow Task" source/destination = ADF Copy activity source/sink. This is why ADF has an SSIS-IR migration path.
- Any interview about "tell me about a pipeline you built" expects you to describe source/sink/mapping choices fluently.

### 1.4 HOW — Step by Step in ADF Studio

1. Open **ADF Studio** (adf.azure.com) → select your `adf-learning-dev` factory.
2. Left nav → **Author** (pencil icon).
3. Under **Pipelines**, click **+** → **Pipeline**. Rename it (top right, pencil next to name, or **Properties** pane) to `PL_A4_BasicCopy_CustomersCsv` following your `PL_` convention.
4. In the **Activities** pane on the left, expand **Move & Transform** → drag **Copy data** onto the canvas.
5. Rename the activity (General tab → **Name**) to something descriptive, e.g. `Copy_Customers_Blob_To_Blob`.
6. Click the **Source** tab (appears once the activity is selected):
   - **Source dataset**: click **+ New** if you don't have one yet.
     - Choose data store: **Azure Data Lake Storage Gen2**
     - Format: **DelimitedText** (this is CSV)
     - Set Linked Service: reuse your existing `LS_ADLS_stadflearningdev` from A1–A3, or create new if this is your first module.
     - File path: browse to `raw/A4-copy-activity/customers/customers.csv`
     - First row as header: **checked**
     - Import schema: **From connection/store** (lets ADF Studio read the actual CSV headers)
     - Name the dataset `DS_ADLS_A4_Customers_Src` per your `DS_` convention.
   - Back on the Source tab, you'll now see **Open** (edit dataset), **File path type** (Wildcard file path / File path in dataset / List of files / Prefix — leave as **File path in dataset** for this single-file exercise), and **Recursively** (only relevant for folders).
7. Click the **Sink** tab:
   - **Sink dataset** → **+ New** → same store type (ADLS Gen2), same format (DelimitedText).
   - File path: `raw/A4-copy-activity/sink/customers_copy.csv`
   - Name it `DS_ADLS_A4_Customers_Sink`.
   - Leave **Copy behavior** blank for now (covered in subtopic 4).
8. Click **Mapping** tab → click **Import schemas** — you should see CustomerID, FirstName, LastName, Email, SignupDate, Country auto-mapped 1:1 (covered deeply in subtopic 3).
9. Click **Settings** tab (this is where DIU, parallelism, fault tolerance, logging, staging all live — covered in subtopics 5–9).
10. Click **Debug** (top toolbar) to run it immediately without publishing. Watch the output pane at the bottom — it will show a live status, then a green checkmark with a small graph icon you can click for **duration, throughput, rows written**.
11. Once satisfied, click **Publish all** (top left) to save it into the live factory (not required if using Git integration — in that case, **Save** commits to your feature branch instead; more in the git closing section).

### 1.5 EDGE CASES & Gotchas
- **Dataset vs. inline dataset**: Older tutorials show every Copy activity requiring a separate published Dataset object. Since ~2022, ADF Studio also supports **inline datasets** directly inside the Copy activity source/sink tabs — this reduces object clutter for one-off copies but breaks reusability (you can't reference an inline dataset from another activity). For this course, **always use published datasets** (matches your `DS_` naming convention and is the production-standard pattern for reusability across pipelines).
- **"Preview data" button lies sometimes**: it samples only the first few hundred KB/rows. Don't trust it to catch encoding issues (e.g., BOM characters, non-UTF8 files) that only surface on full run.
- **Linked Service vs Dataset confusion** (classic beginner mistake, also a common interview question): the **Linked Service** is the *connection* (server, auth, container) — one Linked Service, many Datasets. A **Dataset** is a *specific object* at that connection (one file, one table, one folder pattern). Interviewers will ask "what's the difference" — answer crisply: LS = connection string + auth; Dataset = pointer to specific data + schema.
- **Source/Sink store type mismatch silently limits features**: e.g., if your sink is a REST API instead of a table/file store, you lose access to "Sink write behavior" options like upsert (subtopic 10) — those only exist for tabular sinks like SQL. Always check what tabs/options appear/disappear when you change store type; that's ADF telling you what's actually supported for that pair.
- **File locking / file already exists in sink**: default sink behavior for DelimitedText is simply to overwrite — there's no built-in "fail if exists" toggle at the file level (unlike SQL sink's write behaviors). If you need that safety, you must add a **Get Metadata** + **If Condition** check before the Copy activity — this is a very common real pipeline pattern and a favorite "design this" interview question.
- **Quota**: no meaningful per-activity limit here, but each ADF factory has a default limit of **~40 concurrent pipeline runs** and **~800 activities per pipeline** (soft, raisable via support ticket) — rarely hit in normal use but worth knowing exists.

---

## 2. Supported Connectors Overview

### 2.1 WHAT
ADF ships with **90+ built-in connectors** ("linked service types") grouped into families: **file-based stores** (ADLS Gen1/Gen2, Blob, Amazon S3, Google Cloud Storage, FTP/SFTP, file system via self-hosted IR), **relational databases** (Azure SQL, SQL Server, Oracle, MySQL, PostgreSQL, Snowflake, Teradata, etc.), **NoSQL** (Cosmos DB, MongoDB, Cassandra), **SaaS/Generic** (Salesforce, Dynamics, ServiceNow, REST, OData, SOAP, HTTP), and **big data / analytics** (Databricks Delta Lake, Synapse, HDFS, Hive). Each connector defines what **formats** it supports (some are format-agnostic like Blob; others, like Salesforce, are always "structured, take it or leave it") and which **copy behaviors, write behaviors, and performance options** are available for that store.

### 2.2 WHY
No two production environments use the same tools — your job as a data engineer is rarely "build one pipeline," it's "build a pattern that will need to plug into whatever the business already has": an on-prem SQL Server, a partner's SFTP drop, Salesforce, a vendor's REST API. Knowing the *connector landscape* — not memorizing all 90, but knowing the **families and their common gotchas** — is what separates someone who can only follow a tutorial from someone who can scope a real ingestion project in a planning meeting.

### 2.3 WHERE ELSE
- The same connector taxonomy (file / relational / NoSQL / SaaS / big data) applies to **Fivetran, Airbyte, Talend, dbt sources** — this mental model transfers directly to any ELT tool you'll touch in your career.
- **Self-hosted Integration Runtime** (needed for on-prem SQL Server, on-prem file shares) is the same architectural concept as Fivetran's "Local Data Agent" or Airbyte's "on-prem connector" — a small agent bridging cloud orchestration to a private network.
- Interviewers frequently ask "how would you connect to an on-prem source" — the correct family of answer is always **self-hosted IR + VNet/firewall rule**, regardless of which specific tool you're discussing.

### 2.4 HOW — Step by Step in ADF Studio

1. **Manage** hub (toolbox icon, left nav) → **Linked services** → **+ New**.
2. You'll see a searchable gallery organized by category tabs at the top: **Azure, Database, Analytics, Integration, File, Generic protocol, Services and apps, NoSQL, Others.**
3. Use the search box and type e.g. `blob`, `sql server`, `salesforce`, `sftp` — this is the fastest way to explore what exists without scrolling.
4. Click any connector to see its **required fields** — this immediately tells you what auth methods are supported (e.g., Blob supports Account Key, SAS token, Service Principal, System/User-Assigned Managed Identity; SQL Server supports SQL auth, Windows auth via self-hosted IR, Managed Identity).
5. For this module, you don't need to create any *new* linked service types beyond what you already have (`LS_ADLS_stadflearningdev`, optionally a SQL one) — but **do this exploration exercise**: open the New Linked Service gallery and note down (for your own README) which connector you'd use for 5 hypothetical scenarios:
   - Partner drops CSVs on an SFTP server nightly → **SFTP** connector, likely with self-hosted IR if it's behind a firewall, or Azure IR if publicly reachable with allow-listed IPs.
   - Pull leads from Salesforce → **Salesforce** connector (OAuth-based linked service, uses Salesforce's own API under the hood, not JDBC).
   - On-prem SQL Server behind corporate firewall → **SQL Server** connector + **self-hosted Integration Runtime** installed on a VM inside that network.
   - Read/write Snowflake → **Snowflake** connector (native, not via generic ODBC anymore since ADF added a first-class connector).
   - Call a REST API paginated endpoint → **REST** connector (supports pagination rules) or **HTTP** connector (simpler, less pagination support).
6. Check **Integration Runtime** dropdown on any Linked Service you open — this is where you'd swap `AutoResolveIntegrationRuntime` (default, Microsoft-managed, public network) for a **self-hosted IR** you've installed, which is required any time the source/sink is not reachable from the public internet.

### 2.5 EDGE CASES & Gotchas
- **"Supported" doesn't mean "supports everything"**: e.g., Salesforce connector supports Copy but not all activities (no Salesforce Lookup with complex SOQL in older API versions without workarounds). Always check the **"supported capabilities"** table on the specific connector's Microsoft Learn page before committing to a design in a real project — this table changes as Microsoft ships updates, which is exactly why the roadmap instructions tell you to verify current docs rather than trust memory.
- **Self-hosted IR is a support burden**: it's a Windows service you must patch, monitor, and keep online (min 2 nodes recommended for HA in production) — this is a common "gotcha" interview question: "what's the tradeoff of self-hosted IR?" Answer: unlocks on-prem/private-network connectivity, but you now own patching, scaling, and uptime of that VM, unlike the fully-managed Azure IR.
- **Connector-specific performance ceilings**: e.g., Salesforce API has its own daily API call limits independent of ADF's DIUs — you can have DIUs to spare and still be throttled by the *source system's* rate limit. Always check the source system's own quotas, not just ADF's.
- **Format vs. store confusion**: a "connector" (store) like Blob or ADLS Gen2 is separate from **format** (DelimitedText, JSON, Parquet, Avro, ORC, Binary). The same store can hold many formats; some connectors (Salesforce, SQL Server) don't have a separate "format" concept because they're always structured/tabular. This distinction trips up beginners reading the dataset creation UI for the first time.
- **New Linked Service ≠ automatically network-reachable**: creating a Salesforce or SFTP linked service with correct credentials can still fail at **Test Connection** if IP allow-listing, firewall rules, or the source system's own auth policy (e.g., Salesforce IP restriction settings) block ADF's outbound IPs. Always click **Test connection** before saving, and know that Azure IR's outbound IP ranges are published and *can change* — if a partner firewall allow-lists specific IPs, that's a maintenance risk to flag to your team.

---

## 3. Schema Mapping (Auto vs Explicit)

### 3.1 WHAT
**Schema mapping** is the Copy activity's rule for matching each source field/column to a destination field/column. **Auto mapping** (the default) matches by **name** if both source and sink have importable schemas, or by **ordinal position** if names can't be matched (e.g., sink has no importable schema, like a brand-new empty file). **Explicit mapping** means you manually pair each source column to a specific sink column in the **Mapping** tab, overriding whatever auto-mapping would have chosen — including renaming, reordering, dropping unwanted source columns, or leaving sink columns unmapped (null-filled).

### 3.2 WHY
Production sources and sinks almost never have identical column names or column order — a source CSV might have `cust_id` while your curated SQL table (following your org's naming standards) expects `CustomerID`. Auto-mapping by name silently fails to map anything in that case (both columns just get dropped or nulled), which is a classic production bug: pipeline runs green, rows are inserted, but a critical column is all NULLs because nobody explicitly mapped it. Explicit mapping is also how you implement **column renaming, reordering, dropping PII columns before they hit a shared table, or fanning one source column into computed expressions** (covered in subtopic 12) — none of which auto-mapping can do.

### 3.3 WHERE ELSE
- This exact same "auto vs explicit column mapping" decision appears in **every** ETL tool: SSIS's Data Flow Task mapping, Informatica's field mapping, dbt's `SELECT` column aliasing, Fivetran's schema drift handling.
- **Databricks/Spark** developers do the same thing manually with `.select(col("cust_id").alias("CustomerID"))` — same concept, code-first instead of UI-first.
- It's directly relevant to **data governance**: explicit mapping is your enforcement point for column-level security (dropping SSNs, masking emails) before data lands in a shared/curated zone — a topic that will come back hard in later Intermediate modules on data governance and security.

### 3.4 HOW — Step by Step in ADF Studio

**Auto mapping (default):**
1. In your Copy activity, go to the **Mapping** tab.
2. Click **Import schemas** — ADF Studio reads both source and sink dataset schemas (if importable) and auto-pairs by matching column **names** (case-insensitive exact match).
3. You'll see a table: **Source column | Source type | Sink column | Sink type**, all pre-filled, each row with a small trash icon (to remove a mapping) and drag handles (to reorder).
4. If sink has no importable schema (e.g., writing to a brand-new empty file with no header row defined yet), auto mapping falls back to **ordinal**: source column 1 → sink column 1, source column 2 → sink column 2, etc. — **dangerous if your source column order ever changes upstream.**

**Explicit mapping (override):**
1. Same **Mapping** tab, after **Import schemas** has populated the auto-mapped table.
2. Click any **Sink column** cell's dropdown to manually re-point that source field to a different sink column.
3. To **drop** a source column entirely (don't write it to sink at all): click the trash/delete icon on that row.
4. To **add** a mapping ADF didn't auto-detect (e.g., names genuinely differ, like `cust_id` → `CustomerID`): click **+ New mapping**, then manually select the source field from the dropdown and type/select the sink column.
5. To reorder: drag rows using the handle on the left of each mapping row — this matters for ordinal-fallback situations and for readability, though for named-column sinks (SQL tables), order doesn't affect correctness, only for headerless CSV sinks.
6. Toggle **"Advanced editor"** (small link near the mapping table) to switch to a raw JSON view of the `translator.mappings` array — useful for large tables (50+ columns) where the UI grid becomes slow to scroll, and essential once you start using **column mapping expressions** (subtopic 12), which the visual grid also supports but which are easier to review as JSON.

**Hands-on for this module:** open `PL_A4_BasicCopy_CustomersCsv`, go to Mapping, and:
- First run it with pure auto-mapping (all 6 columns match by name) — confirm success.
- Then create a second Copy activity `Copy_Customers_RenamedColumns` where you explicitly rename `CustomerID`→`Cust_ID`, `FirstName`+`LastName` mapped individually to a sink with columns named `Cust_ID, First, Last, EmailAddr, Signup, Nation` (create this sink dataset pointing at a new file `customers_renamed.csv`), and drop the `Country` column entirely (confirm the sink file has only 5 columns).

### 3.5 EDGE CASES & Gotchas
- **Silent data loss with auto-mapping**: if a source column name has *any* mismatch (extra space, different casing that some connectors treat as distinct, a typo), auto-mapping just won't map it — sink column gets NULL, activity still reports **Succeeded**. This is one of the most common "why is my data wrong" production bugs, and a favorite gotcha interview question: *"Your pipeline succeeded but a column is all NULL — what happened?"* Answer: unmapped column due to name mismatch, most likely an ordinal/auto-mapping failure — always eyeball the Mapping tab, don't just trust green checkmarks.
- **Schema drift**: if the source adds a new column tomorrow (e.g., upstream system adds `PhoneNumber`), auto-mapping by name will simply **ignore** it (not map it, not error) unless you're using schema-drift-aware patterns (Mapping Data Flows handle this better than plain Copy activity — flagged here, covered properly in the Data Flow modules later in your roadmap).
- **Type mismatches at mapping time vs. runtime**: the Mapping tab shows source/sink *types*, but ADF does NOT validate convertibility until the activity actually runs. Mapping a `string` source column to an `int` sink column will pass the Mapping tab UI silently and only fail (or get caught by fault tolerance, subtopic 5) at execution when an actual non-numeric value is hit.
- **Ordinal fallback trap**: if you ever change the *order* of columns in a source file upstream (e.g., someone re-exports a CSV with columns reordered) while your sink has no schema to name-match against, ordinal mapping will silently scramble your data into the wrong columns. Always prefer sinks/formats that support named schema import (SQL tables, Parquet with schema) over relying on ordinal CSV mapping in production.
- **Case sensitivity varies by sink**: SQL Server column matching is case-insensitive by default collation; some NoSQL/JSON-based sinks are case-sensitive. Don't assume `email` and `Email` are always treated the same — verify per connector.

---

## 4. Copy Behavior: Preserve Hierarchy / Flatten Hierarchy / Merge Files

### 4.1 WHAT
**Copy behavior** is a sink-side setting (only appears for **file-based sinks**, only when the **source is also file-based and folder/multi-file**) controlling how source folder structure and file boundaries translate into the sink. Three options:
- **Preserve hierarchy**: sink recreates the exact same subfolder structure as source (e.g., `orders/2023/orders_jan.csv` stays as `orders/2023/orders_jan.csv` in sink).
- **Flatten hierarchy**: all files land directly in the sink's target folder root, subfolder structure discarded, filenames auto-generated if collisions would occur (or kept as-is if unique).
- **Merge files**: all matched source files (regardless of their folder depth) are concatenated into a **single sink file** — the whole multi-file source becomes one output file.

### 4.2 WHY
Real-world file drops almost never come as one clean flat file — partners drop data partitioned by date (`/2024/01/15/data.csv`), by region, by source system. Downstream consumers, though, often want the opposite of how it arrived: a data science team doing exploratory analysis might want **one merged file** to load into pandas without a loop; a data lake **raw zone** almost always wants **preserve hierarchy** (so your partitioning/lineage stays intact and queryable by folder-path filters in tools like Synapse Serverless or Databricks); a **flat landing zone** for a legacy system that can only read one directory level might need **flatten**. Choosing correctly here directly affects downstream query performance (partition pruning depends on preserved folder structure) and is a very common real "why is my Databricks read scanning way more files/data than expected" root cause when someone picked the wrong copy behavior.

### 4.3 WHERE ELSE
- **Databricks/Spark partitioned reads** rely entirely on preserved folder hierarchy (`/year=2024/month=01/`) for **partition pruning** — get this wrong at ingestion and every downstream query pays a full-scan tax forever.
- **Data lake medallion architecture** (Bronze/Silver/Gold, which you'll hit explicitly in later Intermediate modules) almost always uses **preserve hierarchy** for Bronze (raw, immutable, traceable to source) and **merge/flatten** patterns increasingly only in Silver/Gold curation steps, often via Data Flows rather than plain Copy.
- Log aggregation pipelines (e.g., collecting IIS/app logs from many servers/folders into one analytics-ready file) is a classic **merge files** real-world use case outside of "data lake" contexts entirely — same setting, same button in ADF Studio.

### 4.4 HOW — Step by Step in ADF Studio

1. Create a new pipeline `PL_A4_CopyBehavior_Orders`.
2. Add a Copy activity, name it `Copy_Orders_PreserveHierarchy`.
3. **Source**: create dataset `DS_ADLS_A4_Orders_Src` pointing at folder `raw/A4-copy-activity/orders/` (not a specific file — point at the folder). Set **File path type = Wildcard file path**, wildcard `*.csv`, and check **Recursively** (this makes it descend into `2023/` and `2024/` subfolders).
4. **Sink**: create dataset `DS_ADLS_A4_Orders_Sink_Preserve` pointing at folder `raw/A4-copy-activity/sink/preserve/`.
5. On the **Sink** tab, find **Copy behavior** dropdown → select **Preserve hierarchy**.
6. Run (Debug). Check the sink folder in Storage Explorer/Portal afterward — you should see `preserve/2023/orders_jan.csv`, `preserve/2023/orders_feb.csv`, `preserve/2024/orders_jan.csv` — identical subfolder layout to source.
7. Duplicate this activity (or pipeline) as `Copy_Orders_FlattenHierarchy`, point sink dataset at `raw/A4-copy-activity/sink/flatten/`, set **Copy behavior = Flatten hierarchy**. Run it. Check sink — all 3 files should now sit directly in `flatten/` with no `2023/`/`2024/` subfolders. If two source files ever had the *identical filename* in different subfolders, ADF auto-appends a GUID suffix to avoid overwrite — worth testing by duplicating one of your sample filenames into both `2023/` and `2024/` folders and rerunning to see this behavior yourself.
8. Duplicate again as `Copy_Orders_MergeFiles`, sink at `raw/A4-copy-activity/sink/merged/`, **Copy behavior = Merge files**, and give the sink dataset a **specific filename** (not just a folder) like `orders_all_merged.csv` since merge produces exactly one output file. Run it. Open the resulting file — it should contain all rows from all 3 source files concatenated (headers handled per your DelimitedText "first row as header" setting — verify whether you got 3 header rows repeated or just 1; behavior depends on ADF version and format settings, so **check the actual output**, don't assume).

### 4.5 EDGE CASES & Gotchas
- **Copy behavior is invisible/disabled for single-file-to-single-file copies** — it only appears when source resolves to *multiple files* (folder + wildcard/recursive) and sink is a folder-based file store. If you don't see the dropdown, check your source dataset's file path type.
- **Merge files + header rows**: merging multiple CSVs with headers can produce a file with **repeated header rows scattered mid-file** if not handled carefully — always spot-check the merged output; downstream consumers (e.g., a naive `pd.read_csv`) will silently corrupt data if header rows appear as data rows partway through the file. Some binary/columnar formats (Parquet, Avro) don't have this problem because they don't embed a text header the same way — worth remembering as a reason to prefer Parquet for merge scenarios in real projects.
- **Merge files is not "append to existing sink file"**: it merges the *source files matched by this run* into one output; it does NOT merge with whatever's already sitting in the sink from a previous run — each run overwrites the target merged file fresh (unless you've built custom incremental logic separately, way out of scope for A4).
- **Performance cost of Merge**: merging forces ADF to funnel all source files through effectively single-threaded concatenation logic for the final write — this can bottleneck throughput on very large multi-file sources far more than Preserve/Flatten, which can write files in parallel. Don't default to Merge "for convenience" on large datasets without considering this tradeoff — a very likely interview/real-world tuning question.
- **Flatten hierarchy filename collisions**: if source has `2023/report.csv` and `2024/report.csv`, flatten will auto-rename one (typically appending a GUID) to avoid overwrite — the exact renamed filename is **non-deterministic per run**, which breaks any downstream process expecting a stable filename. If stable, predictable filenames matter downstream, avoid relying on Flatten's auto-rename; instead use Preserve hierarchy or build explicit per-file naming logic (e.g., with a `ForEach` + dynamic sink filename expression, a pattern you'll build in the Control Flow modules).
- **Recursively checkbox interacts with copy behavior**: forgetting to check **Recursively** on the source means files inside subfolders (`2023/`, `2024/`) are silently **not picked up at all** — the copy will "succeed" but only copy files sitting directly in the root you pointed at. This is an extremely common beginner mistake — always verify row/file counts in the monitoring output match what you expect (covered fully in subtopic 13).

---

## Module A4 Progress Tracker

| # | Subtopic | Status |
|---|----------|--------|
| 1 | Copy activity source/sink configuration | ✅ Done |
| 2 | Supported connectors overview | ✅ Done |
| 3 | Schema mapping (auto vs explicit) | ✅ Done |
| 4 | Copy behavior: preserve/flatten/merge | ✅ Done |
| 5 | Fault tolerance & skip incompatible rows | ⬜ Remaining — Part 2 |
| 6 | Performance: Data Integration Units (DIU) | ⬜ Remaining — Part 2 |
| 7 | Performance: parallel copies & degree of copy parallelism | ⬜ Remaining — Part 2 |
| 8 | Staged copy via Blob | ⬜ Remaining — Part 2 |
| 9 | Binary copy | ⬜ Remaining — Part 2 |
| 10 | Compression codec settings | ⬜ Remaining — Part 3 |
| 11 | Sink write behavior (insert/upsert/overwrite) | ⬜ Remaining — Part 3 |
| 12 | Pre-copy script | ⬜ Remaining — Part 3 |
| 13 | Column mapping expressions | ⬜ Remaining — Part 3 |
| 14 | Copy activity monitoring metrics | ⬜ Remaining — Part 3 |
| — | Module end: cleanup, git export, mastery check | ⬜ Remaining — Part 3 |

### Continuation instruction to paste back to me:

> Continue Module A4, Part 2 of 3 — cover subtopics 5–9: Fault tolerance & skip incompatible rows; Performance (DIU); Performance (parallel copies & degree of copy parallelism); Staged copy via Blob; Binary copy. Use the `customers_dirty.csv` and existing datasets from Part 1.

---

*File 1 of 3 for Module A4. Save this as `A4_Copy_Activity_Deep_Dive_Part1.md` in `/modules/A4-copy-activity-deep-dive/`.*
