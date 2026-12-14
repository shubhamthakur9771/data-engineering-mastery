# Module A1 — ADF Fundamentals & Architecture (Part 1 of 2)

## 🏗️ START OF MODULE — Resource Provisioning

A1 is **conceptual + navigational only** — you don't need Databricks, SQL DB, or even a storage account with real data yet. You only need:

| Resource | Needed now? | Cost |
|---|---|---|
| Resource Group `rg-adf-learning` | Yes | Free (RGs are free; you pay for what's inside) |
| Data Factory `adf-learning-dev` | Yes | Free to create; billing only starts on pipeline **runs** (see Cost Control below) |
| Storage account `stadflearningdev` | Not yet | — |
| Databricks / SQL DB | Not yet (I4+/when first needed) | — |

### Exact portal steps to create the Resource Group
1. Azure Portal → search bar → **"Resource groups"** → **+ Create**
2. Subscription: your free-trial/pay-as-you-go subscription
3. Resource group name: `rg-adf-learning`
4. Region: pick one region and **use it for everything in this course** (e.g., `Central India` or `East US` — whichever is closest/cheapest for you) — write it down, you'll need the same region for every future resource to avoid cross-region egress costs
5. Review + Create

### Exact CLI equivalent (if you prefer CLI)
```bash
az group create --name rg-adf-learning --location centralindia
```

### Exact portal steps to create the Data Factory
1. Inside `rg-adf-learning` → **+ Create** → search **"Data Factory"** → Create
2. **Basics tab**:
   - Subscription: same as above
   - Resource group: `rg-adf-learning`
   - Region: same region as your RG
   - Name: `adf-learning-dev` (must be globally unique — if taken, append your initials, e.g. `adf-learning-dev-abc`)
   - Version: **V2** (V1 is legacy, don't use it)
3. **Git configuration tab**: Click **"Configure Git later"** for now — we'll wire up GitHub properly once your repo exists (see Git section below); if you want to do it now instead, choose **GitHub**, authenticate, and point it at the repo you create in the next section, root folder `/`, collaboration branch `main`, publish branch `adf_publish`.
4. **Networking tab**: leave **Public endpoint** selected (Managed VNet is a paid, advanced feature — skip it for learning)
5. **Advanced / Tags**: skip
6. Review + Create → wait for deployment (~1–2 min)

### CLI equivalent
```bash
az datafactory create --resource-group rg-adf-learning --name adf-learning-dev --location centralindia
```

⚠️ **Cost warning**: Creating the factory itself is **free**. You are only billed when pipelines actually **run** (per-activity-run charges, and data-movement DIU-hours if you use Copy Activity). In A1 we won't run any real pipelines yet — we're just exploring the UI — so this module should cost **$0**.

---

## 🌿 Git / GitHub Setup

Since this is your first module, there's nothing to restore yet — you're starting fresh.

### Create the repo (one-time, if you haven't already)
```bash
# On GitHub.com: create a new repo, e.g. "adf-learning" (public or private, your choice)
git clone https://github.com/<your-username>/adf-learning.git
cd adf-learning
mkdir -p modules
git checkout -b main
git push -u origin main
```

### Create this module's feature branch
```bash
git checkout -b feature/A1-fundamentals
```

There's no ARM template, pipeline JSON, or notebook to restore from GitHub yet — A1 doesn't produce publishable pipeline artifacts (it's exploration + a throwaway pipeline for the workspace walkthrough), so we're not connecting Git-mode to ADF Studio yet. We'll do that starting in A2 when you build your first real, savable pipeline.

---

## 📦 Dataset

**Not applicable for A1.** This module is 100% conceptual and UI-navigation — no data movement happens yet. The first dataset is introduced in A2 when you build the first real Copy pipeline.

---

## Subtopic 1 of 11 — What is Azure Data Factory

### 1. WHAT
Azure Data Factory (ADF) is a **cloud-based data integration and orchestration service**. It does not store data and it does not (natively) transform data at the row-by-row engine level the way a database does — it **moves, schedules, and coordinates** data workflows across other services. Think of it as the conductor of an orchestra: it doesn't play an instrument itself, but it tells every other service (Blob Storage, SQL DB, Databricks, Synapse, on-prem SQL Server, SAP, Salesforce, etc.) when to play and in what order.

Concretely, ADF lets you:
- **Copy** data from a source to a destination (Copy Activity)
- **Transform** data at scale using Mapping Data Flows (Spark under the hood) or by triggering external compute (Databricks notebooks, Synapse notebooks, SQL stored procedures, HDInsight, etc.)
- **Orchestrate** multi-step workflows with branching, looping, and error handling (control flow activities)
- **Schedule** all of the above on time-based or event-based triggers

### 2. WHY
Every real company has data scattered across dozens of systems — an on-prem SQL Server for the ERP, Salesforce for CRM, a SaaS billing API, flat files dropped by a partner via SFTP, and a cloud data warehouse where analytics finally happens. Someone has to reliably move data between these systems every night (or every 5 minutes), retry on failure, alert on error, log what happened, and do it without hand-written cron jobs and fragile Python scripts that break silently. ADF exists to be that reliable, auditable, scalable "glue" layer — this is literally the day-to-day job of a data engineer, and it's why ADF (or something like it) sits at the center of almost every Azure data platform.

### 3. WHERE ELSE it applies
- **Retail**: nightly sync of point-of-sale transactions from stores into a central warehouse for BI dashboards
- **Finance**: pulling regulatory reporting data from multiple core banking systems into a compliance data lake
- **Healthcare**: moving HL7/claims data from hospital systems into an analytics platform (with encryption/compliance controls)
- **Manufacturing/IoT**: ingesting sensor telemetry landed in Blob Storage into a lakehouse for predictive maintenance models
- Adjacent services that do a similar orchestration job in other ecosystems: **AWS Glue / Step Functions**, **GCP Cloud Composer (Airflow)**, **open-source Apache Airflow** — if you've used any of those, ADF's pipeline/activity/trigger model will feel very familiar, just with a visual designer layered on top.

### 4. HOW — step by step in the Portal
There's no "build" step for this subtopic yet — it's conceptual. Your hands-on action is the resource provisioning above. To *see* the concept in the portal:
1. Go to `rg-adf-learning` → click `adf-learning-dev`
2. On the **Overview** page, note the **Launch Studio** button — this opens ADF Studio (the actual authoring web app), separate from the Azure portal blade
3. On the left nav of this same portal blade, note **Monitoring**, **Access control (IAM)**, **Tags** — these are Azure-portal-level management, distinct from ADF Studio's own Monitor tab (drawn precisely in subtopic 9)

### 5. EDGE CASES & gotchas
- **Common beginner confusion**: "Does ADF store my data?" — **No.** ADF has no persistent data storage of its own (aside from small operational metadata like pipeline run logs). If you delete an ADF instance, your source and destination data are untouched.
- **Interview question**: *"Is ADF an ETL tool or an ELT tool?"* — Correct answer: **both, and increasingly it's positioned as ELT-first.** ADF can do lightweight in-flight transforms via Mapping Data Flows (ETL-style), but the modern pattern is Extract-Load-Transform: land raw data as-is (Copy Activity) into a lake, then transform downstream with Databricks/Synapse/dbt. Knowing this distinction signals real production experience, not just tutorial-level knowledge.
- **Gotcha**: People often assume ADF runs your transformation code — it doesn't execute Python/Spark itself unless you're using its Data Flow engine (which spins up a managed Spark cluster behind the scenes) or calling out to Databricks. ADF's own compute is for **control flow and data movement**, not general-purpose computation.

---

## Subtopic 2 of 11 — ADF vs Synapse Pipelines vs Fabric Data Factory

### 1. WHAT
These are **three products that share the same underlying pipeline engine and the same visual authoring experience**, but are packaged and billed differently:
- **Azure Data Factory (ADF)**: the standalone, mature product — its own Azure resource, billed per-activity-run/DIU-hour/vCore-hour, used independently of any specific data warehouse.
- **Synapse Pipelines**: the *same* pipeline engine, but embedded **inside Azure Synapse Analytics workspaces**. If your organization has standardized on Synapse as its warehouse/analytics platform, you'd author pipelines inside the Synapse Studio UI instead of a separate ADF instance.
- **Fabric Data Factory**: the newest incarnation, embedded inside **Microsoft Fabric** (Microsoft's unified SaaS analytics platform that also includes Power BI, OneLake, Lakehouses, and Fabric Warehouses). It reuses much of the ADF pipeline concepts but is billed via **Fabric capacity units**, not the ADF consumption meters, and introduces new constructs like **Dataflow Gen2**.

### 2. WHY
Microsoft doesn't want three completely separate teams reinventing "how do I copy data from A to B on a schedule." So they built one core engine and offer it wherever it makes sense for the customer's existing platform choice. As a data engineer, you'll be expected to recognize this: a job posting that says "Synapse Pipelines" or "Fabric Data Factory" experience is **90% transferable** ADF skill, and interviewers will specifically probe whether you understand this is one family of technology, not three unrelated tools.

### 3. WHERE ELSE it applies
- If your company already has a Synapse Analytics workspace for its warehouse, you'd likely never provision a standalone ADF at all — you'd just use the Pipelines hub built into Synapse Studio.
- If your company has adopted Fabric (increasingly common for orgs already on Power BI Premium), you'd author in Fabric Data Factory and land data in **OneLake** instead of a plain storage account.
- This "one engine, several skins" pattern is common across Microsoft's stack — e.g., Power Query exists inside Excel, Power BI, and Fabric Dataflows, using the same M language underneath.

### 4. HOW — step by step (comparison only, nothing to build)
Since you don't have Synapse or Fabric provisioned (and don't need them for this roadmap), this is observational:
1. If you want to *see* the visual similarity without provisioning anything new, search **"Synapse Studio Pipelines hub"** and **"Fabric Data Factory pipeline canvas"** on Microsoft Learn and compare screenshots to your own ADF Studio Author tab once you open it in subtopic 9 — the canvas, activity list, and properties pane are nearly identical.
2. No portal action needed for this course — we're staying on standalone ADF for the entire roadmap.

### 5. EDGE CASES & gotchas
- **Interview trap**: "So Fabric Data Factory replaces ADF?" — **No**, not officially — they coexist, and Microsoft has migration guidance ("Upgrade from Azure Data Factory to Data Factory in Microsoft Fabric") rather than a forced deprecation. Don't say ADF is "being killed" — say it's "one of several surfaces for the same pipeline technology, with Fabric being the newer SaaS-first direction."
- **Gotcha**: Pipeline JSON is *not* 100% portable between the three — some activity types and dataset/linked-service connectors differ (e.g., Fabric leans on OneLake-native connectors). Don't assume you can copy-paste an ARM template from ADF straight into Fabric without adjustment.
- This UI/product landscape moves fast — if you're ever unsure which product a job description or tutorial is really talking about, it's worth confirming current positioning, since Microsoft has been actively investing more in Fabric.

---

## Subtopic 3 of 11 — Core Components: Pipelines, Activities, Datasets, Linked Services, Triggers

### 1. WHAT
These five objects are the entire vocabulary of ADF. Everything you ever build is composed of these:
- **Linked Service**: a **connection string / credential object** — "how do I connect to X" (e.g., a specific Blob Storage account, a specific SQL Server, a specific Databricks workspace). Named `LS_<System>`, e.g. `LS_BlobStorage_Dev`.
- **Dataset**: a **pointer to a specific piece of data** within a linked service — "which file/table/container" (e.g., a specific CSV file path, or a specific SQL table). Named `DS_<Entity>`, e.g. `DS_SalesRaw_CSV`.
- **Activity**: a **single unit of work** — one step, like "copy this dataset to that dataset," "run this stored procedure," "wait 5 seconds," "if this condition, do X."
- **Pipeline**: a **logical grouping of activities** that run in a defined order/dependency chain — the actual "workflow." Named `PL_<Purpose>`, e.g. `PL_IngestSales_Daily`.
- **Trigger**: the thing that **kicks off** a pipeline run — schedule-based, tumbling-window, event-based (e.g., file arrival), or manual. Named `TR_<Purpose>`, e.g. `TR_Daily_2AM`.

### 2. WHY
This separation exists so you can **reuse** connection info and data pointers across many pipelines without re-entering credentials everywhere, and so you can **parameterize** aggressively — e.g., one generic dataset definition can represent "any CSV file in any folder" if you parameterize the file path, and one pipeline can be triggered by five different schedules. In production, this separation is what makes a data platform maintainable: when a password rotates, you update **one Linked Service**, not fifty pipelines.

### 3. WHERE ELSE it applies
This exact "connection → pointer → step → workflow → trigger" decomposition appears (with different names) in nearly every orchestration tool: Airflow has **Connections → Datasets/Assets → Operators/Tasks → DAGs → Schedules**; SSIS has **Connection Managers → Sources/Destinations → Tasks → Packages → Job Schedules**. Learning ADF's version of this pattern transfers directly.

### 4. HOW — step by step in the Portal
Nothing to build yet (that starts A2), but here's exactly where each object lives once you open ADF Studio:
1. Launch Studio → **Manage tab (toolbox icon)** → left sub-menu shows **"Linked services"** and **"Triggers"**
2. **Author tab (pencil icon)** → left sub-menu shows **"Pipelines"**, **"Datasets"**, and **"Data flows"**
3. Inside any pipeline's canvas, the **Activities pane** on the left lists every activity type, grouped by category (Move & Transform, Azure Data Explorer, Batch Service, Databricks, General, HDInsight, Iteration & Conditionals, etc.)

### 5. EDGE CASES & gotchas
- **Common mistake**: hardcoding a file path or table name directly in a pipeline instead of parameterizing the Dataset — this works fine for a tutorial but is exactly what breaks the moment you need the same logic for a second environment (dev/test/prod) or a second table.
- **Interview question**: *"Can one Dataset be used in multiple pipelines?"* — Yes, that's the whole point of separating it from the pipeline. *"Can one Linked Service back multiple Datasets?"* — Also yes (e.g., one Blob Storage Linked Service, many Datasets pointing at different containers/files within it).
- **Naming discipline gotcha**: skipping a consistent prefix convention (`PL_`, `DS_`, `LS_`, `TR_`) is fine in a 3-pipeline sandbox but becomes unmanageable at 200+ objects — this is why the roadmap enforces it from Module A1 onward, even though it feels like overkill right now.

---

## Subtopic 4 of 11 — Integration Runtime (IR) Concept

### 1. WHAT
The **Integration Runtime** is the actual **compute infrastructure** that executes your activities — it's the "muscle" behind the "brain" (the pipeline definition). Every activity that moves or transforms data needs an IR to run on. ADF itself is serverless from your perspective, but under the hood, something has to physically read bytes from a source and write them to a destination — that's the IR's job.

There are three flavors: **Azure IR** (Microsoft-managed, in the cloud), **Self-Hosted IR** (your own on-prem/VM machine), and **Azure-SSIS IR** (a managed cluster specifically for running legacy SSIS packages).

### 2. WHY
Data doesn't always live in the cloud. A huge share of real enterprise data still sits behind a corporate firewall — an on-prem SQL Server, a file share on a local network. ADF needs a way to reach into that private network without you opening it up to the public internet, and it needs a way to control **where** (which Azure region) and **how much compute** is used for cloud-to-cloud movement. The IR abstraction is what makes both possible.

### 3. WHERE ELSE it applies
Every major cloud ETL tool has an equivalent concept: **AWS Glue** has "Glue connections + workers," **Informatica** has "Integration Service nodes," **Fivetran** has "Hybrid Deployment agents" for on-prem sources. The underlying problem — "how does cloud orchestration software reach my private network" — is universal, and the IR is ADF's specific answer.

### 4. HOW — step by step in the Portal
1. Launch Studio → **Manage tab** → **Integration runtimes** in the left menu
2. You'll see one already exists by default: **AutoResolveIntegrationRuntime** — this is a default Azure IR that Microsoft provisions automatically for every factory, with its region set to "Auto Resolve" (it picks the region of your data automatically, or falls back to the factory's region)
3. Click **+ New** to see the three creation options (Azure, Self-Hosted, Azure-SSIS) — for A1, just look, don't create anything yet; a Self-Hosted IR gets built hands-on later in the roadmap when you have an on-prem-style source to demo

### 5. EDGE CASES & gotchas
- **Gotcha**: A dataset/linked service references *a* Linked Service, but which IR actually executes an activity is often decided by the **Linked Service's own IR setting**, not something you pick at the pipeline level each time — beginners frequently look for an "IR" dropdown at the activity level and get confused when it's actually configured back on the Linked Service.
- **Interview question**: *"Why would you need more than the default AutoResolveIntegrationRuntime?"* — Two main reasons: (1) your source/sink is **on-premises or in a private VNet** → need Self-Hosted IR; (2) you need to **force data movement to happen in a specific Azure region** (e.g., for data residency/compliance reasons) rather than letting Azure auto-resolve it → need a manually-configured Azure IR pinned to a region.

---

## Subtopic 5 of 11 — Azure Integration Runtime

### 1. WHAT
The **Azure IR** is the fully-managed, serverless compute Microsoft provides to move and transform data **between publicly-accessible cloud data stores** (or cloud-to-cloud in general). You don't provision VMs or patch anything — you just specify a region (or let it auto-resolve) and optionally a compute size (for Data Flow execution: Core count and compute type — General Purpose, Memory Optimized, Compute Optimized).

### 2. WHY
For the overwhelming majority of cloud-native pipelines (Blob → SQL DB, Data Lake → Synapse, SaaS API → Storage), you want zero infrastructure management — you just want the copy to happen. The Azure IR exists so 90% of use cases require **no IR setup at all** beyond the default one Microsoft gives you for free.

### 3. WHERE ELSE it applies
This is the IR type used for almost the entire remainder of this roadmap (every Basic and most Intermediate modules) — self-hosted and SSIS IRs are comparatively rare in modern cloud-native architectures. It's the direct equivalent of a "serverless compute pool" in Synapse or a "warehouse" in Snowflake — pay-per-use compute with no server to manage.

### 4. HOW — step by step in the Portal
To explicitly create a **named, region-pinned** Azure IR (as opposed to relying on the default AutoResolve one):
1. Launch Studio → **Manage tab** → **Integration runtimes** → **+ New**
2. Select **Azure, Self-Hosted** (this is the parent category) → then choose **Azure**
3. Name it (e.g., `AzureIR-CentralIndia`)
4. **Region**: select your fixed region (matching your RG's region) instead of "Auto Resolve" — this is what pins data movement to a specific location
5. **Data Flow runtime settings** (only relevant once you use Mapping Data Flows, later modules): Compute type (General Purpose / Memory Optimized / Compute Optimized), Core count (minimum is 8, the smallest/cheapest option), and Time to live (TTL — how long the cluster stays warm between runs, to avoid cold-start costs on frequent pipelines; set to 0 for infrequent learning runs to avoid idle billing)
6. Create

For A1, just **observe** this screen rather than creating a new one — the default `AutoResolveIntegrationRuntime` is sufficient and free for everything through at least Module A5.

### 5. EDGE CASES & gotchas
- **Cost gotcha**: The Azure IR itself has no idle cost — you're billed only for DIU-hours *during* Copy Activity execution or vCore-hours *during* Data Flow execution. But if you set a **Data Flow TTL** to keep a cluster warm between runs, you ARE billed for that idle warm time — a very common surprise cost for beginners. Keep TTL at 0 while learning.
- **Interview question**: *"What's a DIU?"* — Data Integration Unit — a blended measure of CPU, memory, and network resource allocation for Copy Activity; more DIUs = faster copy = higher cost per hour but potentially lower cost overall if it finishes faster. You configure DIU count (or leave it on "Auto") in the Copy Activity's **Settings** tab, not on the IR itself.
- **Common mistake**: assuming "Auto Resolve" always picks the cheapest/fastest region — it actually tries to match your **sink's** region, which is usually right but can occasionally place compute somewhere unexpected if source and sink are in different regions; worth checking the Monitor tab's run details (region shown there) if a pipeline runs slower than expected.

---

## 📋 Module A1 Progress Tracker

| # | Subtopic | Status |
|---|---|---|
| 1 | What is Azure Data Factory | ✅ Done |
| 2 | ADF vs Synapse Pipelines vs Fabric Data Factory | ✅ Done |
| 3 | Core components (pipelines, activities, datasets, linked services, triggers) | ✅ Done |
| 4 | Integration Runtime concept | ✅ Done |
| 5 | Azure Integration Runtime | ✅ Done |
| 6 | Self-Hosted Integration Runtime | ⬜ Remaining |
| 7 | Azure-SSIS Integration Runtime | ⬜ Remaining |
| 8 | IR regions and data movement | ⬜ Remaining |
| 9 | ADF Studio: Author, Monitor, Manage tabs | ⬜ Remaining |
| 10 | ADF vs Databricks vs Logic Apps use-case boundaries | ⬜ Remaining |
| 11 | Resource hierarchy (Factory → pipelines/datasets/linked services) | ⬜ Remaining |

**Resources provisioned so far**: `rg-adf-learning`, `adf-learning-dev` (no billable pipeline runs yet — $0 spent)
**Git**: on branch `feature/A1-fundamentals`, nothing committed yet (commit happens at end of Part 2, once the hands-on workspace walkthrough pipeline exists)
