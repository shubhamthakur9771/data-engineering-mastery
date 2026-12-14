# Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 1 of 3)

**Purpose:** ADF rarely works alone — know how it plugs into the rest of the Azure data ecosystem.

**What you must be able to do by the end of this module:** Decide correctly between ADF and Synapse Pipelines for a scenario, call an external API and an Azure Function from a pipeline, and route an approval through Logic Apps.

**Practice Target:** 15–20 integration exercises across Synapse/Function/Logic Apps/Event Grid.

---

## 0. Module Setup

### 0.1 New Azure resources needed for I5

This module touches more distinct services than any module so far. I'm sequencing provisioning so you only spin up what each part actually needs, and everything uses the cheapest available tier.

**Needed in Part 1 (this file):**

| Resource | Tier | Purpose |
|---|---|---|
| Azure Synapse Analytics **workspace** | Free workspace shell (no cost until you run something) | Host Synapse Pipelines + a serverless SQL pool for comparison against ADF |
| Synapse **serverless SQL pool** | Built-in, pay-per-query-TB, no idle cost | Practice Copy-into-Synapse without paying for a warehouse |
| Synapse **dedicated SQL pool** | **DW100c (smallest SKU)** — ⚠️ billed hourly while running, must be **paused** immediately after use | Practice Copy-into-dedicated-pool, then pause |

**Needed later in this module (Parts 2–3):** an Azure Function App (Consumption/free-grant tier), a Logic App (Consumption, pay-per-execution — effectively free at this scale), and awareness-only coverage of Cosmos DB/Salesforce/SAP/Service Bus/Event Grid connectors (no new resources required for the awareness-level subtopics — I'll flag exactly which subtopics are hands-on vs. conceptual).

**Provisioning steps for Part 1 (CLI):**

```bash
# 1. Create the Synapse workspace (needs its own ADLS Gen2 filesystem — reuse your existing storage account, new filesystem)
az storage fs create --name synapsefs --account-name stadflearningdev

az synapse workspace create \
  --name syn-adf-learning-dev \
  --resource-group rg-adf-learning \
  --storage-account stadflearningdev \
  --file-system synapsefs \
  --sql-admin-login-user synapseadmin \
  --sql-admin-login-password '<StrongPassword!123>' \
  --location eastus

# 2. Allow your IP + Azure services through the workspace firewall
az synapse workspace firewall-rule create \
  --name AllowMyIP --workspace-name syn-adf-learning-dev \
  --resource-group rg-adf-learning \
  --start-ip-address <your.ip> --end-ip-address <your.ip>

az synapse workspace firewall-rule create \
  --name AllowAzureServices --workspace-name syn-adf-learning-dev \
  --resource-group rg-adf-learning \
  --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0

# 3. Create the smallest dedicated SQL pool (DW100c) — DO NOT leave this running
az synapse sql pool create \
  --name dwpool-adf-learning \
  --workspace-name syn-adf-learning-dev \
  --resource-group rg-adf-learning \
  --performance-level DW100c
```

⚠️ **Cost warning — read before running Step 3:** DW100c bills roughly $1.20–1.50/hour **while running**, with no auto-pause by default. Every dedicated-pool exercise in this module should follow the pattern: **resume → run the exercise → pause immediately**. I will remind you to pause at the end of every dedicated-pool exercise, and there's a dedicated cleanup step at the end of Part 3. The serverless SQL pool and the workspace shell itself cost nothing extra when idle — only the dedicated pool and any Spark pool you might add later are the billable-while-running pieces.

**Pause command (memorize this — you'll use it constantly this module):**
```bash
az synapse sql pool pause --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning
```
**Resume command:**
```bash
az synapse sql pool resume --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning
```

### 0.2 Git workflow — start of module

```bash
git checkout main
git pull origin main
git checkout -b feature/I5-synapse-fabric-integration
```

Nothing needs restoring from earlier modules — I5 is additive; it doesn't depend on I2's control-table framework, though I'll optionally show you how they combine at the end of Part 3.

Folder for this module:
```
/modules/I5-synapse-fabric-integration/
    /pipelines/
    /datasets/
    /linkedservices/
    /synapse-pipelines/
    /functions/
    /logicapps/
    README.md
```

### 0.3 Dataset decision for this module

**Option used: (a) small inline sample dataset**, reusing the `customers.csv` table from Module I2 (`raw/I2/customers/customers.csv`) as the payload we'll copy into Synapse pools in Subtopic 2 — no need to invent new data since the goal here is learning *destinations and integration mechanics*, not data variety. For the REST/API subtopic (Subtopic 4), I'll point you to a free public test API rather than a file.

---

## Subtopic 1 — Synapse Pipelines vs ADF: Overlap and When to Use Which

### WHAT
**Synapse Pipelines** is, mechanically, the *same underlying orchestration engine* as Azure Data Factory — same activity types, same expression language, same JSON pipeline definition schema — surfaced instead inside the Synapse Studio UI, living next to Synapse SQL pools and Spark pools in one workspace. The practical question this subtopic answers isn't "which one is more powerful" (they're near-identical in raw pipeline capability) but "given a scenario, where should the orchestration logic *live*."

### WHY
This is one of the most commonly asked "judgment" questions in a data engineering interview for any team using Azure, precisely because the two tools overlap so much that picking wrong is easy and picking right requires understanding organizational and architectural context, not just feature checklists. Getting this decision wrong in a real org means either: paying for a whole Synapse workspace just to run pipelines that didn't need Synapse's SQL/Spark engines at all, or, conversely, fragmenting orchestration across two tools when one Synapse workspace could have hosted everything the analytics team touches.

### WHERE ELSE
- This "shared engine, different surface" pattern also applies to **Microsoft Fabric Data Factory** (Subtopic 9) — it's the third surface running essentially the same pipeline engine, which is why migration between all three is comparatively low-risk for the pipeline layer specifically, even though the surrounding platform differs a lot.
- The general decision skill — "same capability, different product surface, choose by organizational/architectural fit rather than feature list" — shows up whenever a company has overlapping tools from an acquisition or platform evolution (e.g., choosing between AWS Glue and AWS Step Functions, or Databricks Workflows vs. Airflow).

### Decision Framework (this is the actual content to internalize)

| Signal pointing to **ADF (standalone)** | Signal pointing to **Synapse Pipelines** |
|---|---|
| Your destination/analytics engine is *not* Synapse (e.g., Databricks, Snowflake, Power BI direct, or a plain data lake with no warehouse) | Your target warehouse **is** a Synapse dedicated/serverless SQL pool, and pipelines mainly feed it |
| You need fine-grained **per-pipeline cost attribution** via Azure Cost Management (ADF bills orchestration separately and clearly) | You want **one workspace, one Studio UI** for SQL scripts, Spark notebooks, and pipelines together — reduces context-switching for a small analytics team |
| Your org has existing ADF investment (hundreds of pipelines, mature CI/CD) — no compelling reason to fragment | You're building a **new** analytics platform from scratch and Synapse is your chosen warehouse — Synapse Pipelines avoids standing up a second, separate ADF resource for what is fundamentally warehouse-adjacent orchestration |
| Multiple downstream teams/products consume the same orchestrated data (ADF as a shared integration hub, decoupled from any one analytics engine) | Pipelines are tightly coupled to Synapse-native activities: **Synapse notebook activity**, direct **SQL pool stored procedure** activity without cross-workspace linked services |
| You need Integration Runtimes shared across many factories/subscriptions in a hub-and-spoke pattern | You want notebook-based (Spark) transformation and SQL-pool loading orchestrated in the same place they run |

<br>

**Current 2026 nuance worth knowing explicitly** (verified current as of this module — Microsoft's direction has been shifting): Microsoft's analytics investment is increasingly focused on Microsoft Fabric, while Azure Data Factory continues on as a dedicated integration service and Azure Synapse Analytics remains supported for enterprise analytics workloads. In practice this means: for a brand-new greenfield project today, many architects now skip *both* ADF-standalone and Synapse-Pipelines-in-Synapse in favor of starting directly in **Fabric Data Factory** — but ADF and Synapse Pipelines remain fully supported, heavily deployed, and exactly what you'll find in the overwhelming majority of existing enterprise environments you'll interview into. This module teaches you both the current-state decision (ADF vs Synapse) and previews Fabric (Subtopic 9) so you can speak to all three.

### HOW — build it step by step (hands-on comparison)

**Step 1 — Open Synapse Studio.** Portal → your `syn-adf-learning-dev` workspace → **Open Synapse Studio**. Note the left rail: **Data**, **Develop**, **Integrate** (this is where Synapse Pipelines live — visually almost identical to ADF Studio's Author tab), **Monitor**, **Manage**.

**Step 2 — Build a trivial pipeline in Synapse Pipelines** to feel the parity: **Integrate** → **+** → **Pipeline** → drag a **Copy data** activity → source: any public HTTP source (or reuse a linked service pattern from I2) → notice the activity list, expression editor (`@pipeline()`, `@activity()`), and Parameters tab are functionally identical to ADF Studio.

**Step 3 — Compare a Synapse-native advantage**: in **Develop**, create a **SQL script** or **Notebook**, then go back to your pipeline and add a **Synapse notebook activity** or **SQL pool stored procedure activity** directly — no Linked Service needed to reach that pool/notebook, since they're already inside the same workspace. This zero-linked-service convenience for same-workspace resources is the single most concrete "why Synapse Pipelines over ADF" argument you can give in an interview.

**Step 4 — Note the monitoring surface split**: Synapse Studio's **Monitor** tab shows pipeline runs *and* SQL/Spark activity together in one place — versus ADF Studio's Monitor tab, which only shows pipeline/activity runs (no SQL query history). This unified monitoring is another concrete Synapse-side advantage worth naming.

### EDGE CASES & Gotchas
- **"Synapse Pipelines is just ADF" is true enough to be useful, but not 100% true** — Synapse Pipelines lacks a few ADF-only integrations (e.g., certain SSIS-related IR features are ADF-first) and gains a few Synapse-only activities (Synapse notebook, SQL pool stored procedure without a linked service) — don't claim total feature parity in an interview; claim "same core engine, different native integrations each side."
- **Don't provision a whole Synapse workspace just to get Synapse Pipelines' UI** — if you don't need a SQL/Spark pool at all, that's a strong signal you actually want plain ADF; a Synapse workspace has more surface area (and governance/RBAC surface) than a lone ADF factory, which is itself a cost/complexity consideration beyond just the SQL pool's compute bill.
- **CI/CD story differs slightly** — Synapse workspaces publish via a "workspace_publish" branch pattern in git integration that's structurally different from an ADF factory's `adf_publish` branch; teams that have built tooling around one don't get it for free on the other.
- **Cross-workspace/cross-factory orchestration still needs Linked Services either way** — the "no linked service needed" advantage only applies *within* the same Synapse workspace; the moment a Synapse pipeline needs to reach an external ADLS account, SQL Server, or another Synapse workspace, it needs a Linked Service exactly like ADF does.
- **This decision is rarely permanent** — as your 2026 search context confirms, many orgs with heavy existing ADF/Synapse investment are deliberately choosing to **not** migrate yet, given real migration cost (one case cited real-world quotes of $200k+ for 400 pipelines) — "stay on your current tool unless there's a concrete forcing function" is a legitimate, defensible senior answer, not laziness.

---

## Subtopic 2 — Copy into Synapse Dedicated / Serverless SQL Pool

### WHAT
This subtopic covers the two distinct ways to land data in Synapse SQL: the **dedicated SQL pool** (a provisioned, always-billed-while-running MPP warehouse — think "a whole cluster you rent by the hour") versus the **serverless SQL pool** (a pay-per-query-TB-scanned engine with **no provisioning and no idle cost**, primarily used to query files directly in the lake without ever loading them into a table). Copying data *into* each has different mechanics and different best practices in the ADF/Synapse Copy activity.

### WHY
Choosing the wrong pool type — or using the wrong load mechanism for the pool you chose — is one of the most common and most expensive mistakes in Azure data engineering. Loading into a dedicated pool the "slow way" (row-by-row INSERT-style copy) instead of via **PolyBase** or the **COPY statement** can be 10–100x slower and dramatically more expensive in compute-hours consumed. Interviewers ask about this because it directly tests whether you've actually operated a Synapse warehouse at any real data volume, versus only having read about it.

### WHERE ELSE
- The "provisioned cluster vs. serverless pay-per-query" split shows up everywhere: Databricks SQL Warehouses (classic vs. serverless), Snowflake's virtual warehouses (always a provisioned-and-billed model, notably — Snowflake has no serverless-query-only option analogous to Synapse serverless, a good contrast point for interviews), Amazon Redshift Serverless vs. provisioned clusters, Athena (serverless-query-only, the AWS analogue of Synapse serverless).
- PolyBase/COPY-statement-style bulk loading patterns are conceptually identical to Snowflake's `COPY INTO`, Redshift's `COPY` command, and BigQuery's bulk load jobs — "bypass row-by-row insert, load via bulk-parallel file read" is a universal data-warehousing optimization, not a Synapse quirk.

### HOW — build it step by step

**Step 1 — Copy into the SERVERLESS pool first (cheapest, do this before touching the dedicated pool).**
In ADF Studio (your `adf-learning-dev` factory, not Synapse Studio — proving cross-service integration is the point), create a Linked Service to the Synapse **serverless** SQL endpoint:
Manage → Linked services → **+ New** → search "Azure Synapse Analytics" → Name: `LS_Synapse_Serverless` → **Connect via integration runtime**: AutoResolveIntegrationRuntime → **Account selection method**: enter manually → Fully qualified domain name: `syn-adf-learning-dev-ondemand.sql.azuresynapse.net` (the `-ondemand` suffix is always the serverless endpoint) → Database name: `master` (or a database you create for this) → Authentication: SQL authentication, your Synapse admin creds (or Key Vault reference) → Test connection → Create.

Because serverless SQL pools are primarily a **query-over-files** engine, "copying into" it typically means creating an **external table** over your lake files rather than a true row-by-row load — so for this half of the exercise, instead of a Copy activity, run a **Script activity** from ADF against `LS_Synapse_Serverless` that executes:
```sql
CREATE EXTERNAL DATA SOURCE ds_customers
WITH (LOCATION = 'https://stadflearningdev.dfs.core.windows.net/raw/I2/');

CREATE EXTERNAL FILE FORMAT ff_csv
WITH (FORMAT_TYPE = DELIMITEDTEXT, FORMAT_OPTIONS (FIELD_TERMINATOR = ',', FIRST_ROW = 2));

CREATE EXTERNAL TABLE dbo.ext_customers (
    CustomerId INT, CustomerName VARCHAR(100), Country VARCHAR(50), SignupDate DATE
)
WITH (LOCATION = 'customers/customers.csv', DATA_SOURCE = ds_customers, FILE_FORMAT = ff_csv);
```
This gives you queryable data with **zero data movement and zero warehouse compute cost** — you're billed only per query, based on TB scanned.

**Step 2 — Resume the dedicated pool.**
```bash
az synapse sql pool resume --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning
```
Wait for status `Online` (Portal → Synapse workspace → SQL pools → check status, usually 1–3 minutes).

**Step 3 — Create a Linked Service to the DEDICATED pool** the same way as Step 1, but FQDN without `-ondemand`: `syn-adf-learning-dev.sql.azuresynapse.net`, database `dwpool-adf-learning`. Name it `LS_Synapse_Dedicated`.

**Step 4 — Build a Copy activity using PolyBase (the fast path).**
Author → new pipeline `PL_I5_CopyToSynapseDedicated` → drag **Copy data** → Source: your ADLS dataset pointing at `raw/I2/customers/customers.csv` → Sink: new dataset → Azure Synapse Analytics → Linked service `LS_Synapse_Dedicated` → Table name: `dbo.customers` (let ADF auto-create the table, or pre-create it) → in the Sink tab's **Copy method**, select **PolyBase** (ADF auto-recommends this when source/sink shapes support it) → this is what makes the load parallel and fast instead of row-by-row.

**Step 5 — Debug and verify**, then query the loaded table from Synapse Studio (Develop → new SQL script → `SELECT TOP 10 * FROM dbo.customers`).

**Step 6 — Pause the dedicated pool immediately:**
```bash
az synapse sql pool pause --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning
```

### EDGE CASES & Gotchas
- **PolyBase requires specific staging setup for some source/sink combinations** — when source and sink aren't both directly PolyBase-compatible (e.g., certain on-prem sources via SHIR), ADF needs a "staged copy" through an intermediate Blob/ADLS staging area; the Copy activity's Sink tab will show a "Enable staging" toggle in that case. Not knowing this exists is a common surprise the first time a "should be fast" copy runs slowly, because ADF silently fell back to a slower bulk-insert method instead.
- **Forgetting to pause the dedicated pool is the #1 cost mistake in this entire module** — unlike the serverless SQL DB in I2 which auto-pauses, a Synapse dedicated pool has **no automatic pause** by default; it will run (and bill) indefinitely until you explicitly pause it or configure a scheduled pause via Azure Automation/Logic Apps.
- **Serverless pools cannot be "loaded into" in the traditional sense** — you can technically `CREATE TABLE AS SELECT` (CETAS) to *materialize* query results back out to the lake as new files, but there's no persistent row-store table living inside serverless the way there is in dedicated — conflating the two in an interview answer is a quick tell that you haven't actually used both.
- **Table distribution strategy matters enormously at real scale and is invisible at your practice scale** — with 5 rows, ROUND_ROBIN (the default) vs HASH distribution makes no observable difference; at production scale (millions/billions of rows), choosing the wrong distribution column can cause severe data skew and query slowness. Know that `CREATE TABLE ... WITH (DISTRIBUTION = HASH(ColumnName))` exists and why (join-heavy fact tables usually want HASH distribution on the join key; small dimension tables usually want `REPLICATE`).
- **Cost model confusion is a common interview trap**: serverless SQL pool billing is **per TB scanned by queries**, not per hour, and not related to load frequency; dedicated pool billing is **per hour the pool is in "Online" status**, regardless of whether any query ran during that hour. Confusing these two billing models when asked "how would you estimate cost for this workload" is a quick red flag.

---

## Subtopic 3 — Linked Service to Synapse Analytics

### WHAT
A closer, more mechanical look at the **Linked Service object itself** for connecting *from ADF* (or from another Synapse workspace) *to* a Synapse Analytics workspace/pool — the authentication options available, the difference between connecting to the dedicated vs. serverless endpoint (which you touched briefly in Subtopic 2), and how this Linked Service interacts with Synapse's own workspace-level firewall and Managed Private Endpoint options.

### WHY
Getting the Linked Service wrong is the most common reason a "the pipeline logic is fine but nothing connects" support ticket exists. Understanding the full authentication surface (SQL auth vs. Managed Identity vs. Service Principal) and network surface (public endpoint + firewall rules vs. Managed VNet + Private Endpoint) is what separates "I got a demo working with admin/password" from "I can set this up in a real, governed enterprise environment" — a distinction that matters a lot once security/networking review gets involved in any real project.

### WHERE ELSE
- Every Azure PaaS data service (SQL DB, Cosmos DB, Storage) offers the same three-way authentication choice (key/password, Managed Identity, Service Principal) and the same firewall-vs-private-endpoint network choice — this Linked Service pattern generalizes almost verbatim across the entire Azure data platform, so mastering it here pays off in every other connector you'll ever configure.
- AWS's IAM-role-based service-to-service auth (vs. static access keys) is the direct cross-cloud analogue of "Managed Identity vs. SQL auth" here — the underlying security principle (prefer identity-based auth over static secrets) is universal.

### HOW — build it step by step

**Step 1 — Revisit the two Linked Services from Subtopic 2** (`LS_Synapse_Serverless`, `LS_Synapse_Dedicated`) — both currently use SQL authentication (admin login/password). This is the *quickest to set up* but *least production-appropriate* option. Let's upgrade one to Managed Identity.

**Step 2 — Enable ADF's Managed Identity** (likely already on from earlier modules, but verify): Portal → `adf-learning-dev` → **Identity** (left rail, under Settings) → confirm **System assigned** is **On** → copy the **Object (principal) ID** shown.

**Step 3 — Grant that identity access inside Synapse.** In Synapse Studio → **Manage** → **Access control** → **+ Add** → Role: `Synapse Administrator` (for learning purposes; in production you'd scope this much narrower, e.g., `Synapse SQL Administrator` or a workspace-specific SQL role) → Select member: search for your ADF factory's name (`adf-learning-dev`) — Azure resolves this via the Managed Identity's display name → Apply.

**Step 4 — Also grant SQL-level permission**, since workspace-level RBAC alone doesn't automatically grant SQL query rights on the pool: connect to the dedicated pool via Synapse Studio's SQL script editor as the SQL admin, and run:
```sql
CREATE USER [adf-learning-dev] FROM EXTERNAL PROVIDER;
ALTER ROLE db_datareader ADD MEMBER [adf-learning-dev];
ALTER ROLE db_datawriter ADD MEMBER [adf-learning-dev];
```

**Step 5 — Edit `LS_Synapse_Dedicated` to use Managed Identity.**
ADF Studio → Manage → Linked services → open `LS_Synapse_Dedicated` → change **Authentication type** from "SQL authentication" to **"System Assigned Managed Identity"** → remove the username/password fields entirely → Test connection → Save.

**Step 6 — Re-run `PL_I5_CopyToSynapseDedicated` from Subtopic 2** (resume the pool first!) to confirm it still works with zero credentials stored anywhere in ADF.

### EDGE CASES & Gotchas
- **Managed Identity requires BOTH an Azure RBAC role AND a SQL-level user/role grant** — this two-layer requirement (Subtopic 3, Steps 3 and 4) is the single most common setup mistake; people grant one and assume it's sufficient, then get a confusing "login failed" error that looks like a networking issue but is actually a missing SQL-level `CREATE USER ... FROM EXTERNAL PROVIDER` statement.
- **Serverless and dedicated pools require this SQL user grant separately** — granting access on the dedicated pool's `master`/pool database does not automatically grant access to the serverless endpoint or vice versa; each logical database needs its own `CREATE USER FROM EXTERNAL PROVIDER` statement run against it.
- **Firewall rules apply at the workspace level, not per-pool** — `AllowAzureServices` (0.0.0.0–0.0.0.0) is a broad rule that in real production environments is usually avoided in favor of **Managed VNet + Private Endpoint** connectivity between ADF and Synapse, which removes public internet exposure entirely; know this exists even though your learning-scale setup uses the simpler public-firewall approach for cost/complexity reasons.
- **Service Principal auth is a valid third option** (registering an App Registration, granting it Synapse RBAC + SQL permissions, then using Service-Principal-based auth in the Linked Service) — useful specifically when the calling service *isn't* an Azure resource with its own Managed Identity (e.g., an on-prem process, or a cross-tenant scenario) — Managed Identity is preferred whenever the caller is itself an Azure-hosted resource like ADF.
- **Testing connection succeeding doesn't guarantee query-level permissions are correct** — "Test connection" in the Linked Service UI often only validates network reachability + basic auth, not necessarily that the specific database/schema/table permissions needed by your actual pipeline activities are correctly scoped; always do a real Debug run of the actual Copy/Script activity, not just a green "Connection successful" checkmark, before considering the Linked Service done.

---

## Module I5 Progress Tracker (End of Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Synapse Pipelines vs ADF: overlap and when to use which | ✅ Done |
| 2 | Copy into Synapse dedicated/serverless SQL pool | ✅ Done |
| 3 | Linked service to Synapse Analytics | ✅ Done |
| 4 | REST/HTTP connector patterns for APIs | ⬜ Remaining |
| 5 | Azure Function activity | ⬜ Remaining |
| 6 | Logic Apps integration for approvals/notifications | ⬜ Remaining |
| 7 | Service Bus & Event Grid-triggered pipelines | ⬜ Remaining |
| 8 | Azure SQL / Cosmos DB / Salesforce / SAP connector awareness | ⬜ Remaining |
| 9 | Microsoft Fabric Data Factory awareness & migration path | ⬜ Remaining |

**Resources created so far:** `syn-adf-learning-dev` (Synapse workspace), `dwpool-adf-learning` (DW100c dedicated pool — **currently paused**), serverless SQL pool external table `dbo.ext_customers`, `LS_Synapse_Serverless`, `LS_Synapse_Dedicated` (upgraded to Managed Identity), `PL_I5_CopyToSynapseDedicated`.

⚠️ **Confirm the dedicated pool is paused before you close this session** — run `az synapse sql pool show --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning --query status` and verify it returns `Paused`.

### ➡️ To continue, paste this back to me:

> Continue Module I5, Part 2 of 3. Already covered: Synapse Pipelines vs ADF, Copy into Synapse dedicated/serverless SQL pool, Linked service to Synapse Analytics. Remaining subtopics: REST/HTTP connector patterns for APIs; Azure Function activity; Logic Apps integration for approvals/notifications.
