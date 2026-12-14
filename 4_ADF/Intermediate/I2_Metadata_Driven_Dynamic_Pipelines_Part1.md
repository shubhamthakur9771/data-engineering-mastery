# Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 1 of 3)

**Purpose:** Stop building one pipeline per table — build one pipeline that ingests any table from a config.

**What you must be able to do by the end of this module:** Design and build a single metadata-driven pipeline that ingests an arbitrary number of source tables from one control table.

**Practice Target:** 1 full metadata-driven framework covering 5+ source tables + 15 scenario questions.

---

## 0. Module Setup

### 0.1 New Azure resources needed for I2

Good news — I2 is a *pattern/design* module, not a new-service module. You do **not** need Databricks, Synapse, or anything beyond what you already have from earlier modules:

| Resource | Needed? | Tier |
|---|---|---|
| `rg-adf-learning` | already exists | — |
| `adf-learning-dev` | already exists | — |
| `stadflearningdev` (ADLS Gen2) | already exists | — |
| **Azure SQL Database** (to host the control table) | **NEW — required this module** | **Free-tier / Serverless, auto-pause enabled** |

You need a real relational store for the control table (a JSON file *can* act as a control table too, and I'll show that option as well, but the canonical enterprise pattern uses a SQL table, and you should learn the real interview-standard version).

**Provisioning steps (CLI — cheapest path, serverless + auto-pause so you are billed ~$0 when idle):**

```bash
# 1. Create the logical SQL server (control plane, free)
az sql server create \
  --name sql-adf-learning-dev \
  --resource-group rg-adf-learning \
  --location eastus \
  --admin-user adflearningadmin \
  --admin-password '<StrongPassword!123>'

# 2. Allow Azure services (incl. ADF) to reach it
az sql server firewall-rule create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name AllowAzureServices \
  --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0

# 3. Allow YOUR current IP so you can query it from SSMS/Azure Data Studio
az sql server firewall-rule create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name AllowMyIP \
  --start-ip-address <your.ip.address> --end-ip-address <your.ip.address>

# 4. Create the database on the GP_S_Gen5 SERVERLESS tier with auto-pause after 60 min idle
#    (this is the cheapest possible SQL DB — pauses to storage-only billing when unused)
az sql db create \
  --resource-group rg-adf-learning \
  --server sql-adf-learning-dev \
  --name sqldb-adf-controltables \
  --edition GeneralPurpose \
  --family Gen5 \
  --capacity 1 \
  --compute-model Serverless \
  --auto-pause-delay 60
```

⚠️ **Cost warning:** Serverless Gen5 vCore is billed per-second only while the DB is *resumed*. With `auto-pause-delay 60`, it suspends to near-zero cost after 60 minutes of no queries. If you have Azure free-trial credit, this consumes it; if you're past trial, budget ~$5–15 for the whole I2 module if you're careful about pausing (details in cleanup at the end of Part 3). If you'd rather pay **literally nothing**, tell me and I'll give you the "Option B: JSON-file-as-control-table" variant of every step below instead — but the SQL-table version is what real interviewers expect, so I recommend doing at least one pass with SQL.

### 0.2 Git workflow — start of module

```bash
# From your local ADF-linked git repo root
git checkout main
git pull origin main
git checkout -b feature/I2-metadata-driven-pipelines
```

Nothing needs to be restored from GitHub for this module — I2 builds fresh on top of the Linked Services and datasets you already created in earlier modules (A-series). If any of those were deleted for cost reasons, restore them now via **ADF Studio → Manage → ARM template → Import** using the ARM template JSON you exported at the end of that earlier module, or re-publish from your `main` git branch (ADF Studio → Author → "Publish all" pulls from whatever is checked into the ADF-linked branch).

Folder for this module's artifacts in your repo:
```
/modules/I2-metadata-driven-pipelines/
    /control-table/
        create_control_table.sql
        create_config_json_variant.json
    /pipelines/
    /datasets/
    /linkedservices/
    README.md
```

### 0.3 Dataset decision for this module

**Option used: (a) small inline sample datasets** — because I2 is a *pattern* module, not a data-volume module. What matters is that you have **5 or more distinct "tables"** to prove the framework is generic, not that any one table is large.

I'll give you 5 tiny CSV tables, each representing a different fictitious source table, to upload into ADLS at `raw/I2/<tablename>/`:

**`raw/I2/customers/customers.csv`**
```csv
CustomerId,CustomerName,Country,SignupDate
1,Aarav Shah,India,2024-01-15
2,Maria Gomez,Spain,2024-02-02
3,John Smith,USA,2024-02-20
4,Wei Zhang,China,2024-03-11
5,Fatima Noor,UAE,2024-03-30
```

**`raw/I2/products/products.csv`**
```csv
ProductId,ProductName,Category,Price
101,Wireless Mouse,Electronics,19.99
102,Office Chair,Furniture,89.50
103,Notebook Set,Stationery,4.25
104,LED Monitor,Electronics,145.00
105,Desk Lamp,Furniture,22.10
```

**`raw/I2/orders/orders.csv`**
```csv
OrderId,CustomerId,ProductId,OrderDate,Quantity
9001,1,101,2024-04-01,2
9002,2,103,2024-04-02,5
9003,3,104,2024-04-02,1
9004,4,102,2024-04-03,1
9005,5,105,2024-04-04,3
```

**`raw/I2/suppliers/suppliers.csv`**
```csv
SupplierId,SupplierName,Country
501,Acme Supplies,USA
502,Global Parts Ltd,UK
503,Sunrise Traders,India
```

**`raw/I2/employees/employees.csv`**
```csv
EmployeeId,EmployeeName,Department,HireDate
1,Neha Kapoor,Sales,2022-06-01
2,Tom Becker,Warehouse,2023-01-10
3,Lucia Rossi,Finance,2021-11-23
```

**Upload steps (portal):**
1. Go to `stadflearningdev` storage account → **Containers** → your `raw` container (create it if it doesn't exist: **+ Container** → name `raw` → Private access level).
2. Inside `raw`, create folder `I2`, then a subfolder per table (`customers`, `products`, `orders`, `suppliers`, `employees`).
3. Click into each subfolder → **Upload** → select the corresponding CSV → Upload.

Alternatively via CLI:
```bash
az storage fs directory create --file-system raw --name I2/customers --account-name stadflearningdev
az storage fs file upload --file-system raw --path I2/customers/customers.csv --source ./customers.csv --account-name stadflearningdev
# repeat per table
```

These 5 tables will be your "5+ source tables" for the Practice Target.

---

## Subtopic 1 — Control Table Design (Source/Target Metadata)

### WHAT
A **control table** (a.k.a. metadata table / config table / driver table) is a single row-per-object table that stores everything a generic pipeline needs to know to process **one** source object (a table, file, or API endpoint) — without that information being hardcoded into the pipeline itself. Instead of 20 pipelines each hardcoding a source table name, you have 1 pipeline that reads 1 row at a time from this table and behaves differently based on what that row says.

### WHY
In production, the moment you have more than 3–4 similar ingestion jobs, hardcoding becomes a liability:
- **Maintenance cost explodes** — a schema/connection change means editing N pipelines instead of 1 row.
- **Deployment risk** — every new source table today means a new pipeline to build, test, code-review, and deploy. With a control table, "onboarding a new table" becomes an **INSERT statement**, not a code change.
- **Auditability** — the control table becomes the single source of truth for "what do we ingest, from where, to where, and how" — which auditors, new team members, and support engineers can query directly.
- **Consistency** — every table goes through identical logic (same retry policy, same logging, same failure handling), because they all run through the same pipeline.

This is precisely the shift interviewers are checking for when they ask "how would you scale ingestion to hundreds of tables?" — the expected answer is "I wouldn't build hundreds of pipelines; I'd build one and drive it from a control table."

### WHERE ELSE
- **Databricks/Spark metadata-driven frameworks** use the exact same idea — a Delta table of source configs drives a single notebook via `dbutils.widgets` or job parameters.
- **Fivetran, Airbyte, Talend, Informatica** — every enterprise ELT tool is internally a control-table-driven engine; you are learning the pattern that powers commercial ETL products.
- **dbt** uses `sources.yml` / `dbt_project.yml` as a declarative "control table" equivalent for transformation logic.
- **Airflow** — dynamic DAG generation from a config table/file is the Airflow equivalent of this exact pattern.
- **Any batch job scheduler** (SSIS Master Package pattern, Informatica Parameter Files) — this is a universal data-engineering idiom, not an ADF-specific trick.

### HOW — build it step by step

**Step 1 — Design the column list.** At minimum, a control table needs columns that answer 5 questions for each source object: *Where do I read from? Where do I write to? How do I read (query/table/file)? How do I write (overwrite/append/upsert)? Is this row currently active?*

Create this exact schema (this becomes `create_control_table.sql` in your repo):

```sql
CREATE TABLE dbo.PipelineControlTable (
    ControlId          INT IDENTITY(1,1) PRIMARY KEY,
    SourceSystem        VARCHAR(50)   NOT NULL,   -- e.g. 'ADLS_Raw'
    SourceType           VARCHAR(20)   NOT NULL,   -- 'DelimitedText','Sql','Json', etc.
    SourceContainer      VARCHAR(100)  NULL,       -- 'raw' (for file sources)
    SourceFolderPath     VARCHAR(300)  NULL,       -- 'I2/customers'
    SourceFileName        VARCHAR(200)  NULL,       -- 'customers.csv' (NULL = wildcard *.csv)
    SourceSchemaName     VARCHAR(100)  NULL,       -- for DB sources
    SourceTableName      VARCHAR(100)  NULL,       -- for DB sources
    TargetContainer       VARCHAR(100)  NOT NULL,   -- 'bronze'
    TargetFolderPath      VARCHAR(300)  NOT NULL,   -- 'I2/customers'
    TargetFileName         VARCHAR(200)  NULL,       -- output file naming pattern
    TargetTableName       VARCHAR(100)  NULL,       -- if sink is a DB table
    CopyBehavior           VARCHAR(20)   NOT NULL DEFAULT 'MergeFiles', -- FlattenHierarchy/PreserveHierarchy/MergeFiles
    WriteBehavior          VARCHAR(20)   NOT NULL DEFAULT 'Overwrite',  -- Overwrite/Append/Upsert
    WatermarkColumn        VARCHAR(100)  NULL,       -- e.g. 'OrderDate' for incremental loads
    LastWatermarkValue    VARCHAR(100)  NULL,
    IsActive                BIT           NOT NULL DEFAULT 1,
    Priority                INT           NOT NULL DEFAULT 100,
    LastRunStatus          VARCHAR(20)   NULL,
    LastRunStartTime      DATETIME2      NULL,
    LastRunEndTime        DATETIME2      NULL,
    CreatedDate             DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME(),
    ModifiedDate            DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME()
);
```

**Step 2 — Insert your 5 practice rows** (this is your Practice Target data):

```sql
INSERT INTO dbo.PipelineControlTable
 (SourceSystem, SourceType, SourceContainer, SourceFolderPath, SourceFileName,
  TargetContainer, TargetFolderPath, WriteBehavior, IsActive, Priority)
VALUES
 ('ADLS_Raw','DelimitedText','raw','I2/customers','customers.csv','bronze','I2/customers','Overwrite',1,10),
 ('ADLS_Raw','DelimitedText','raw','I2/products','products.csv','bronze','I2/products','Overwrite',1,20),
 ('ADLS_Raw','DelimitedText','raw','I2/orders','orders.csv','bronze','I2/orders','Overwrite',1,30),
 ('ADLS_Raw','DelimitedText','raw','I2/suppliers','suppliers.csv','bronze','I2/suppliers','Overwrite',1,40),
 ('ADLS_Raw','DelimitedText','raw','I2/employees','employees.csv','bronze','I2/employees','Overwrite',1,50);
```

**Step 3 — Create the table in Azure.** Connect via Azure Data Studio or SSMS to `sql-adf-learning-dev.database.windows.net`, database `sqldb-adf-controltables`, run the two SQL blocks above.

**Step 4 — Register a Linked Service in ADF Studio for this SQL DB:**
Portal → `adf-learning-dev` → **Launch Studio** → **Manage** (toolbox icon, left rail) → **Linked services** → **+ New** → search "Azure SQL Database" → Name: `LS_SQL_ControlDB` → Base URL: pick your subscription/server/database from dropdowns → Authentication: SQL authentication → enter your admin login/password (or better, Key Vault reference if you set one up in an earlier module) → **Test connection** → **Create**.

**Step 5 — Create a Dataset pointing at the control table:**
**Author** (pencil icon) → **Datasets** → **+ (New dataset)** → Azure SQL Database → Name: `DS_SQL_ControlTable` → Linked service: `LS_SQL_ControlDB` → Table name: `dbo.PipelineControlTable` → OK.

### EDGE CASES & Gotchas
- **Don't put secrets in the control table.** Connection strings/passwords belong in Key Vault + parameterized Linked Services (Subtopic 3), never as plain columns — a common junior mistake and a guaranteed interview trip-wire ("where would you NOT put a password?").
- **`IsActive` flag is mandatory** — you will constantly want to pause one table's ingestion without touching the others; without this column you'd have to delete/re-insert rows.
- **Add `Priority`/ordering early** — once you have real dependencies (e.g., dimension tables must load before fact tables), you'll wish you had this column from day 1 instead of retrofitting it.
- **Watermark columns as VARCHAR, not typed** — different source tables have different watermark data types (datetime vs int vs string); storing as VARCHAR and casting at runtime in the pipeline expression avoids needing 5 different table schemas.
- **NULLable source/target columns are correct, not sloppy** — a file source doesn't have `SourceTableName`; a DB source doesn't have `SourceFileName`. Forcing NOT NULL here would force you to insert dummy values, which then gets misread as real data downstream — a classic gotcha interviewers probe for.
- **This table itself needs governance** — who can INSERT/UPDATE it? In production this is usually locked down to a small admin group or exposed only via a reviewed PR to a `control_table_seed.sql` file in git (which is exactly why you're storing it in your repo too).

---

## Subtopic 2 — ForEach Over a Metadata-Driven Config Table

### WHAT
The **ForEach activity** is ADF's loop construct: given an array (a list of items), it executes an inner set of activities once per item. When that array comes from querying your control table (via a Lookup activity), you get "one pipeline run iterates over every active row in the control table" — this is the mechanical glue that turns a static control table into a running framework.

### WHY
Without ForEach, a control table is just a report — nothing acts on it. ForEach is what lets the number of tables processed by a single pipeline run be **determined at runtime by data**, not at design time by how many Copy activities you dragged onto the canvas. This is the core mechanism that makes "1 pipeline handles 5 tables today and 500 tomorrow with zero pipeline changes" true.

### WHERE ELSE
- Any "loop over a list and do X" scenario: emailing a report to N recipients, calling an API once per region, running a stored procedure once per partition.
- Databricks equivalent: a `for` loop in a driver notebook that calls a parameterized child notebook via `dbutils.notebook.run()` once per row of a Spark DataFrame collected to the driver.
- Step Functions (AWS) `Map` state, Logic Apps `For each` action — same concept, different vendor.

### HOW — build it step by step

**Step 1 — Create the pipeline shell:**
Author → Pipelines → **+ (New pipeline)** → rename to `PL_I2_MetadataDrivenIngestion`.

**Step 2 — Add the Lookup activity:**
In the Activities pane, expand **General** → drag **Lookup** onto the canvas → rename to `LKP_GetActiveTables`.
- Click the activity → **Settings** tab → Source dataset: `DS_SQL_ControlTable`.
- Use query: choose **Query** → paste:
  ```sql
  SELECT * FROM dbo.PipelineControlTable WHERE IsActive = 1 ORDER BY Priority ASC
  ```
- **Uncheck "First row only"** (this is critical — checked = only 1 row returned, which defeats the whole pattern).

**Step 3 — Add the ForEach activity:**
Expand **Iteration & Conditionals** → drag **ForEach** onto canvas → rename `FE_ForEachTable`.
- Connect `LKP_GetActiveTables`'s green "on success" arrow into `FE_ForEachTable`.
- Click `FE_ForEachTable` → **Settings** tab:
  - **Sequential**: leave **unchecked** for now (parallel) — we'll discuss the tradeoff in Edge Cases.
  - **Batch count**: set to `5` (max parallel iterations; ADF max is 50, Microsoft recommends staying well under that for SQL/file-system source concurrency limits).
  - **Items**: click the box → **Add dynamic content** → enter:
    ```
    @activity('LKP_GetActiveTables').output.value
    ```
    This is the array of rows returned by the Lookup.

**Step 4 — Add an activity inside the ForEach:**
Click the **pencil icon** on the ForEach activity body to go inside its scope (note the breadcrumb at top of canvas now reads `PL_I2_MetadataDrivenIngestion > FE_ForEachTable`). Inside, for now, drag a **Set Variable** or a **Wait** activity just to prove iteration works before we wire in the real Copy activity in Subtopic 3–5. Reference the current item anywhere with:
```
@item().SourceFolderPath
```
`@item()` always refers to the current row of the array inside a ForEach scope.

**Step 5 — Debug it.** Click **Debug** at the top. Watch the output — you should see the ForEach expand to show 5 iteration instances, one per control-table row.

### EDGE CASES & Gotchas
- **`firstRowOnly` unchecked is the #1 mistake beginners make** — it defaults to checked, silently returning only 1 row, and your ForEach "works" but only ever processes one table. Always verify this explicitly.
- **Lookup activity has a hard output size limit**: 5,000 rows or ~4 MB, whichever comes first. For genuinely large table counts (hundreds+), see Subtopic 9 (Scaling) for the pagination/chunking pattern.
- **Sequential vs Parallel**: Sequential = safer (predictable order, easier to debug, respects `Priority` for dependent loads) but slower. Parallel = faster but if two tables share a bottleneck resource (e.g., same source DB connection pool), you can cause throttling or deadlocks. Interviewers commonly ask "when would you force Sequential?" — answer: when there's a load-order dependency (dimensions before facts) or a shared-resource throttling concern.
- **`batchCount` max is 50** — setting it higher throws a validation error at publish time, not runtime, so you find out early at least.
- **ForEach cannot contain another ForEach directly nested with Debug UI limitations in older ADF Studio versions** — for two levels of iteration (e.g., loop tables → loop columns), the standard workaround is an `ExecutePipeline` activity inside the outer ForEach that calls a child pipeline containing the inner ForEach. This is also just generally better design (see Subtopic 6, template reuse).
- **Activities inside ForEach cannot reference outer-pipeline "activity output" from activities outside the ForEach's own scope in certain nesting patterns** — always test `@item()` resolution with Debug before assuming a dynamic expression is valid; ADF validates expressions only at run time for many activity types, not at author time.
- **Error handling default**: if one iteration fails, by default ADF **continues** the rest of the parallel iterations and only fails the pipeline overall at the end — it does NOT stop the loop early unless you set `isSequential = true` AND put failure-dependency logic per iteration. Know this distinction; it's frequently misunderstood.

---

## Subtopic 3 — Dynamic Linked Service & Dataset Referencing

### WHAT
**Dataset parameterization** means a single Dataset object (e.g., `DS_ADLS_Generic_CSV`) doesn't hardcode a file path — it exposes parameters (like `FolderPath`, `FileName`) that get filled in at pipeline-run time. **Linked Service parameterization** goes one level deeper: even the *connection itself* (server name, database name, or even the whole connection string) can be parameterized, so one Linked Service object can connect to N different servers/databases depending on what's passed in.

### WHY
Without this, you'd need one Dataset per table (`DS_Customers`, `DS_Products`, `DS_Orders`...) — which brings back the exact sprawl problem I2 exists to solve, just moved from the pipeline layer to the dataset layer. Dataset/Linked-Service parameterization is what lets **one Dataset object physically represent "any file in ADLS"** and **one Linked Service represent "any SQL Server in our estate"** — collapsing what would be dozens of metadata objects into 1–2 truly generic ones.

### WHERE ELSE
- Multi-tenant SaaS data platforms: one Linked Service template resolves to a different customer's database per pipeline run, driven by a tenant ID parameter.
- Databricks: mounting/unmounting or using `abfss://{container}@{account}.dfs.core.windows.net/{path}` with all three variables as notebook widgets is the direct analogue.
- Terraform/Infrastructure-as-Code modules — a single `azurerm_storage_account` module parameterized by `var.env` is the same "write once, instantiate many times" philosophy applied to infra instead of data connections.

### HOW — build it step by step

**Step 1 — Parameterize the Dataset.**
Author → Datasets → **+ New dataset** → Azure Data Lake Storage Gen2 → DelimitedText → Name: `DS_ADLS_Generic_CSV` → Linked service: your existing ADLS linked service (from module A-series) → **Set properties: leave File path fields blank for now** → OK.

Open `DS_ADLS_Generic_CSV` → **Parameters** tab → **+ New**:
| Name | Type | Default value |
|---|---|---|
| `p_Container` | String | `raw` |
| `p_FolderPath` | String | (blank) |
| `p_FileName` | String | (blank) |

Go to **Connection** tab → click into the **File path** fields (Container / Directory / File name) → for each, click **Add dynamic content** and enter:
- Container: `@dataset().p_Container`
- Directory: `@dataset().p_FolderPath`
- File: `@dataset().p_FileName`

**Step 2 — Reference the parameterized dataset from inside the pipeline.**
Inside `FE_ForEachTable`, when you add the Copy activity's Source in Subtopic 4/5, you'll pick `DS_ADLS_Generic_CSV` as the source dataset — and ADF Studio will then show you the dataset's parameters right there in the Source tab, letting you bind them to `@item()` fields:
- `p_Container` → `@item().SourceContainer`
- `p_FolderPath` → `@item().SourceFolderPath`
- `p_FileName` → `@item().SourceFileName`

**Step 3 — Parameterize a Linked Service (needed once you have more than one SQL source server, or when the whole framework must span environments).**
Manage → Linked services → open (or create) `LS_SQL_Generic` → click the **{ }** icon at top-right of the linked service panel to switch to **"Edit in JSON"**-like parameter mode, or use the classic UI: on the Linked Service creation form, next to fields like **Server name**, there's a small **"Add dynamic content"** link (only appears after you click into the field) — click it, then **New parameter** to create e.g. `p_ServerName`, `p_DatabaseName`. Bind the Server name field to `@{linkedService().p_ServerName}` and Database name to `@{linkedService().p_DatabaseName}`.

**Step 4 — Pass values down from pipeline → dataset → linked service.**
The chain is: Pipeline (`@item()`) → Dataset parameter (bound to pipeline value when the dataset is referenced in an activity) → Linked Service parameter (bound to a Dataset parameter, via the Dataset's own **Linked service** tab, where you'll see **"+ New"** next to each Linked Service parameter to map it from a Dataset parameter using `@dataset().<paramName>`).

### EDGE CASES & Gotchas
- **Parameter binding is directional and must be wired at every hop** — pipeline-level `@item()` values do NOT automatically flow into a dataset; you must explicitly set them in the activity's Source/Sink tab where the dataset is used. Forgetting this hop is the single most common "why is my dynamic pipeline not actually dynamic" bug.
- **Dataset parameters vs. Global Parameters are different things** — Dataset parameters are scoped to one dataset instance-use; **Global Parameters** (Manage → Global parameters) are factory-wide constants (e.g., environment name) available to every pipeline without explicit passing. Don't confuse "I need this value everywhere" (Global Parameter) with "I need this value to vary per Copy activity call" (Dataset parameter).
- **Parameterized Linked Services can't be tested with "Test connection" in the authoring UI** if the parameter has no default — you'll need to supply sample values in the test-connection dialog, or default the parameter, to validate connectivity during development.
- **Over-parameterizing hurts readability** — a Linked Service or Dataset with 15 parameters becomes as hard to reason about as 15 separate objects. The interview-savvy answer to "how many parameters is too many?" is: parameterize exactly the dimensions that actually vary across your control table rows, no more.
- **Key Vault + parameterized Linked Service is the production-correct secret pattern**: parameterize the *secret name* (not the secret value itself), and have the Linked Service pull the actual credential from Key Vault using that name — never pass passwords as plain pipeline parameters, since those are visible in monitoring/run history logs.
- **Case sensitivity & exact-match requirements**: `@item().SourceFolderPath` must match the **exact column alias** returned by your Lookup's SQL query (case-sensitive in expression evaluation even though SQL itself may be case-insensitive) — a frequent silent-failure source when column names get renamed via `AS` in a query but the pipeline expression still uses the old name.

---

## Module I2 Progress Tracker (End of Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Control table design (source/target metadata) | ✅ Done |
| 2 | ForEach over a metadata-driven config table | ✅ Done |
| 3 | Dynamic linked service & dataset referencing | ✅ Done |
| 4 | Parameter-driven pipeline templates | ⬜ Remaining |
| 5 | Config-driven ingestion framework pattern | ⬜ Remaining |
| 6 | Pipeline template reuse across sources | ⬜ Remaining |
| 7 | Lookup + ForEach fan-out pattern | ⬜ Remaining |
| 8 | Metadata table maintenance strategy | ⬜ Remaining |
| 9 | Scaling the pattern to 100s of tables | ⬜ Remaining |

**Resources created so far:** `sql-adf-learning-dev` (SQL Server), `sqldb-adf-controltables` (Serverless SQL DB), `dbo.PipelineControlTable` with 5 rows, `LS_SQL_ControlDB`, `DS_SQL_ControlTable`, `DS_ADLS_Generic_CSV`, `PL_I2_MetadataDrivenIngestion` (shell with Lookup + ForEach wired), 5 CSVs uploaded to `raw/I2/...`.

⚠️ **Reminder:** the SQL DB is serverless with 60-min auto-pause — leaving it idle overnight costs you nothing extra, but don't delete it yet, we need it through Part 3.

### ➡️ To continue, paste this back to me:

> Continue Module I2, Part 2 of 3. Already covered: Control table design, ForEach over metadata config table, Dynamic linked service & dataset referencing. Remaining subtopics: Parameter-driven pipeline templates; Config-driven ingestion framework pattern; Pipeline template reuse across sources.
