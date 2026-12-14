# Module I4 — Medallion Architecture Orchestration with ADF & Databricks
## Part 1 of 4 — Module Setup, Resources, Git, Dataset, and Subtopics 1–3

> **Purpose of this module:** This is where ADF and Databricks meet. ADF orchestrates, Databricks/Lakeflow transforms, and the medallion structure organizes the result.

---

## 0. MODULE START-OF-MODULE CHECKLIST

### 0.1 New Azure resources needed for I4 (with cost warnings)

I4 is the first module where you need a **real Databricks workspace**, because previous modules (A1–A8, I1–I3) never called out to compute outside ADF's own Copy/Mapping Data Flow engine.

| Resource | Needed now? | Why | Lowest-cost option |
|---|---|---|---|
| `adf-learning-dev` (ADF) | Already exists (from A1) | Orchestrator | N/A — reuse |
| `stadflearningdev` (ADLS Gen2) | Already exists | Landing/bronze/silver/gold containers | N/A — reuse |
| **Azure Databricks workspace** `dbw-adf-learning-dev` | **NEW — provision now** | Runs notebooks/jobs for Bronze→Silver→Gold transforms | **Trial/Premium tier, but stop/terminate the cluster after each session** — Databricks itself has no "free tier" SKU, but the **workspace itself is free to create**; you only pay for compute (DBU + underlying VM) while a cluster is *running*. Use a **Standard_DS3_v2** single-node cluster (smallest general-purpose VM that supports Databricks Runtime) with **autotermination set to 15 minutes**. |
| Databricks **Personal Access Token (PAT)** or **Managed Identity** | Needed for the linked service | Auth from ADF → Databricks | Free (Azure AD auth, no separate cost) |

> ⚠️ **COST WARNING:** Creating the Azure Databricks *workspace* is free. The billable event is **starting a cluster**. Every time you "Debug" or "Trigger now" a pipeline that spins up a **New Job Cluster**, Azure will bill you for the VM + DBUs for as long as that cluster runs (Databricks job clusters typically take 5–8 minutes just to boot before your code even executes — that boot time is billed too).

**Portal steps to provision the Databricks workspace:**

1. Azure Portal → **Create a resource** → search **"Azure Databricks"** → **Create**.
2. **Subscription:** your subscription.
3. **Resource group:** `rg-adf-learning` (reuse existing).
4. **Workspace name:** `dbw-adf-learning-dev`.
5. **Region:** same region as `adf-learning-dev` and `stadflearningdev` (avoid cross-region egress cost/latency).
6. **Pricing tier:** select **Premium** (Trial) if you still have Databricks trial credits, otherwise **Standard** — Standard is sufficient for everything in this module (Premium is only needed for Unity Catalog fine-grained access control / SQL warehouses with certain features, not required for I4's learning objectives).
7. Review + Create → wait ~3–5 minutes for deployment.
8. Once deployed → **Launch Workspace**.

**CLI equivalent (Azure CLI, if you prefer scripting this like your conventions file encourages for reproducibility):**

```bash
az databricks workspace create \
  --resource-group rg-adf-learning \
  --name dbw-adf-learning-dev \
  --location <same-region-as-adf-learning-dev> \
  --sku standard
```

**Inside the Databricks workspace (one-time, do this now):**

1. Go to **Compute** → **Create Cluster**.
2. Name: `cl-i4-interactive`.
3. Policy: **Personal Compute** (if available) or **Unrestricted**.
4. Databricks Runtime: latest **LTS** version (e.g., 14.x LTS) with Spark 3.5.x — avoid Beta runtimes.
5. Node type: **Standard_DS3_v2** (cheapest general-purpose node that still has enough memory for Auto Loader/Delta workloads).
6. Workers: **0** (single-node mode) — for learning, you don't need a multi-node cluster.
7. **Terminate after 15 minutes of inactivity** — set this explicitly. This is your single biggest cost guardrail for this module.
8. Create the cluster, then **immediately click "Terminate"** once it's up — you only needed it to exist so it appears as a selectable "Existing interactive cluster" later; you don't need it running yet.

---

### 0.2 Git / GitHub workflow — start of module

Per your `ADF_Master_Prompt_and_Conventions.md`, every module gets its own feature branch.

```bash
# From your local clone of the ADF-learning repo
git checkout main
git pull origin main

# Create and switch to this module's feature branch
git checkout -b feature/I4-medallion-orchestration

# If any resources from previous modules (I1-I3) were deleted to save cost,
# restore them from what's committed in GitHub:
#   - ARM templates:   /modules/I3-<slug>/arm/*.json  -> re-deploy via:
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/I3-<slug>/arm/ARMTemplateForFactory.json \
  --parameters modules/I3-<slug>/arm/ARMTemplateParametersForFactory.json

#   - Pipeline JSON (if not using ARM-only publish): re-import via ADF Studio
#     Manage > ARM Template > Import, or Git-mode "Publish" if repo is
#     connected directly to the factory's collaboration branch.
#   - Notebook files: copy .py/.ipynb files from
#     /modules/I3-<slug>/notebooks/ back into the Databricks workspace via
#     Workspace > Import.
```

> If this is your **first module using Databricks**, there is nothing to restore for Databricks yet — you're creating the workspace and its notebooks fresh in this module.

---

### 0.3 Dataset decision for I4

**Decision: Option (a) — small inline sample dataset.**

**Why:** The learning objective of I4 is orchestration mechanics (ADF calling Databricks correctly, gating on success, chaining layers) — not big-data volume or complex schema. A tiny, deterministic dataset lets you *see* each layer's transformation with your own eyes in the ADLS browser, and keeps every Databricks job cluster run under 2–3 minutes (cost control).

**Sample dataset — `orders_raw.csv`** (save this as a local file, you'll upload it in the HOW section of subtopic 2):

```csv
order_id,customer_id,order_date,product_sku,quantity,unit_price,country,_ingest_batch
1001,C001,2026-01-05,SKU-100,2,19.99,IN,batch_2026_01_05
1002,C002,2026-01-05,SKU-101,1,49.50,US,batch_2026_01_05
1003,C001,2026-01-06,SKU-102,5,4.25,IN,batch_2026_01_06
1004,,2026-01-06,SKU-100,3,19.99,US,batch_2026_01_06
1005,C003,2026-01-06,SKU-103,-2,12.00,DE,batch_2026_01_06
1006,C004,2026-01-07,SKU-101,1,49.50,IN,batch_2026_01_07
```

Notice the deliberately dirty rows: `order_id 1004` has a **missing `customer_id`**, and `order_id 1005` has a **negative `quantity`**. These exist on purpose so your **Silver-layer data-quality gate** (subtopic 11, Part 4) has something real to catch — you will see rows get quarantined, not just pass through.

---

## 1. SUBTOPIC 1 — Medallion Architecture: ADF's Role as the Ingestion/Orchestration Layer

### 1.1 WHAT
The **medallion architecture** organizes a lakehouse into three progressively-refined zones:

- **Bronze** — raw data, as-landed, schema-on-read, append-only, untransformed (may include bad/dirty rows).
- **Silver** — cleaned, conformed, deduplicated, data-quality-checked, joined with reference data.
- **Gold** — business-level aggregates, star schemas, or curated marts ready for BI/ML consumption.

Within this architecture, **Azure Data Factory is not a transformation engine for this module** — it is the **control-plane / orchestration layer**. ADF's job is to: land files, decide *when* a layer's job should run, *trigger* the compute engine (Databricks) that does the actual transformation, wait for it to finish, check whether it succeeded, and only then move to the next layer.

### 1.2 WHY
In production, teams split "orchestration" from "transformation" for a deliberate reason: **the orchestrator must survive and stay cheap even while the transformation engine is complex, expensive, or changing.** If you hard-code business transformation logic inside ADF Mapping Data Flows (as you did in earlier modules) *and* inside Databricks notebooks, you end up with transformation logic duplicated across two tools with two different debugging experiences. Medallion + ADF-as-orchestrator solves this by giving each tool exactly one job:

- ADF: scheduling, dependency graphs, retries, alerting, parameter passing, cost-aware execution (start compute only when needed, stop it when done).
- Databricks: the actual Spark-scale row-level transformation, quality rules, and incremental logic (Auto Loader, merge/upsert, Lakeflow pipelines).

This separation is also why medallion + ADF/Databricks is the **de facto reference architecture** Microsoft and Databricks jointly publish for enterprise lakehouses — it maps cleanly onto how enterprises actually staff teams (data engineers own notebooks; platform/ops teams own ADF pipelines and scheduling).

### 1.3 WHERE ELSE
- **Retail/e-commerce:** raw POS transactions (Bronze) → deduplicated, currency-normalized sales (Silver) → daily revenue-by-store dashboards (Gold).
- **Healthcare:** raw HL7/FHIR feed dumps (Bronze) → patient-record-conformed, PII-masked data (Silver) → population-health aggregates (Gold).
- **IoT/manufacturing:** raw sensor telemetry (Bronze) → deduplicated, out-of-range-filtered readings (Silver) → hourly equipment-health KPIs (Gold).
- **Adjacent Azure services that play the same "orchestrator" role as ADF:** Azure Synapse Pipelines (literally the same engine, different portal), Microsoft Fabric Data Factory, and — inside Databricks itself — **Lakeflow Jobs**, which can also orchestrate multi-step pipelines *without* ADF at all (you'll compare this directly in subtopic 12, Part 4).

### 1.4 HOW — Building the mental model in ADF Studio (no billable steps yet)
There's no resource to create for this subtopic specifically — it's the blueprint you'll implement in subtopics 2–12. But you should lay out the **folder/container plan** in ADLS right now so every later step has a home:

1. In the Azure Portal, open your **`stadflearningdev`** storage account → **Containers**.
2. Confirm/create these containers (you likely already have `raw` from earlier modules):
   - `raw` (Bronze source landing — files as they arrive)
   - `bronze` (Delta tables, minimally parsed)
   - `silver` (Delta tables, cleaned + quality-gated)
   - `gold` (Delta tables, aggregated)
3. Inside `raw`, create the module-namespaced path: `raw/I4-medallion-orchestration/orders/`.
4. In ADF Studio → **Author** tab, create a new folder: right-click **Pipelines** → **New folder** → name it `I4-medallion-orchestration`. Every pipeline/dataset/linked service you build in this module goes inside this folder, per your naming conventions.

### 1.5 EDGE CASES & GOTCHAS
- **Mistake:** teams put transformation logic *inside* ADF Mapping Data Flows **and** inside Databricks notebooks for the same layer "just in case." This creates two sources of truth. Pick one per layer and document it.
- **Gotcha:** "Bronze" does not mean "untransformed file bytes forever" — in the ADF+Databricks medallion pattern, Bronze is usually already a **Delta table** (schema captured, file format normalized to Parquet/Delta), just not cleaned. The *true* raw bytes live in your `raw` landing zone, which is a distinct concept from "Bronze."
- **Interview question:** *"Where does deduplication belong — Bronze or Silver?"* Correct production answer: Bronze is append-only and may contain duplicates (e.g., a file redelivered by an upstream system); deduplication is a Silver-layer responsibility, because Bronze's job is to be a faithful, replayable copy of what arrived, not a cleaned copy.
- **Limit to know:** there is no Azure-imposed limit on medallion layer count or naming — "Bronze/Silver/Gold" is a **convention**, not an ADF or Databricks feature. Some orgs add a fourth "Platinum" layer for cross-domain golden records. An interviewer may test whether you know this is naming convention, not a platform primitive.

---

## 2. SUBTOPIC 2 — Landing Zone Design & Raw File Ingestion Pipeline

### 2.1 WHAT
The **landing zone** is the first-touch storage location where files arrive from source systems *before* anything reads or interprets them. A **raw file ingestion pipeline** in ADF is the pipeline whose only job is: detect/receive a file, copy it byte-for-byte into a well-organized, immutable path in the landing zone (your `raw` container), and record metadata about the ingestion (batch id, arrival time, source system) — with **zero transformation**.

### 2.2 WHY
Production systems need a landing zone that is **immutable and replayable** because: (1) upstream systems occasionally send corrupted or incomplete files, and you need the *original* bytes to diagnose or reprocess without asking the source system to resend; (2) compliance/audit requirements in regulated industries (finance, healthcare) often mandate keeping an unaltered copy of what was received; (3) if your Bronze transformation logic has a bug, you can **replay** from the landing zone without needing the source system at all — this is the single most valuable disaster-recovery property of the medallion pattern.

### 2.3 WHERE ELSE
- Same pattern used for **EDI/X12 files** in supply chain, **SWIFT messages** in banking, **log file drops** in observability platforms.
- Adjacent services: **Azure Event Grid** can trigger the ADF pipeline the instant a file lands (event-based ingestion) instead of a fixed schedule — you already touched blob-event triggers in earlier modules; this is where that skill reconnects with medallion.

### 2.4 HOW — Step by step in ADF Studio

**Step 1 — Upload the sample file to the landing path (manual, simulating a source system drop):**
1. Azure Portal → `stadflearningdev` → `raw` container → navigate/create folder `I4-medallion-orchestration/orders/2026/01/05/`.
2. **Upload** → select your local `orders_raw.csv` → Upload.
   *(In production this step is done by the source system or an SFTP/Event Grid trigger — you're doing it manually here purely to seed the exercise.)*

**Step 2 — Build `LS_ADLS_stadflearningdev` (if not already present from earlier modules):**
1. ADF Studio → **Manage** → **Linked services** → **+ New**.
2. Search **Azure Data Lake Storage Gen2** → Continue.
3. Name: `LS_ADLS_stadflearningdev`.
4. Connect via: **Account key** (dev-only simplicity) or **Managed Identity** (recommended even in dev, to practice production habits). If Managed Identity: ensure the ADF's system-assigned identity has **Storage Blob Data Contributor** role on `stadflearningdev` (Storage account → Access Control (IAM) → Add role assignment).
5. Test connection → Create.

**Step 3 — Build the ingestion pipeline `PL_I4_land_raw_orders`:**
1. **Author** → right-click `I4-medallion-orchestration` folder → **New pipeline**. Name: `PL_I4_land_raw_orders`.
2. Drag a **Get Metadata** activity onto the canvas, name it `GM_check_file_exists`. Dataset: point it at `DS_raw_orders_csv` (create new dataset → ADLS Gen2 → DelimitedText → linked service `LS_ADLS_stadflearningdev` → path `raw/I4-medallion-orchestration/orders/2026/01/05/orders_raw.csv`). Field list: add **Exists**.
3. Drag an **If Condition** activity, name `IF_file_exists`, connect from `GM_check_file_exists` on **Success**. Expression: `@activity('GM_check_file_exists').output.exists`.
4. Inside the **True** branch: add a **Copy data** activity `CP_land_to_bronze_staging` — source = `DS_raw_orders_csv`; sink = a new dataset pointing at `bronze/I4-medallion-orchestration/orders/_staging/` (still CSV/Parquet at this point — this is the hand-off point to Databricks, not the final Bronze Delta table itself).
5. Add pipeline parameters: `p_batch_date` (string, default `2026-01-05`) so this pipeline is reusable for any day's file instead of hard-coded.
6. **Publish all** (top-left).

### 2.5 EDGE CASES & GOTCHAS
- **Common mistake:** skipping the **Get Metadata + If Condition "file exists" check** and letting Copy Activity fail loudly if the file hasn't arrived yet. In production this causes false-positive pipeline failure alerts every time an upstream file is simply late. Always check existence first and branch gracefully (e.g., skip and let the next scheduled trigger try again, or send a "file late" warning instead of a hard failure).
- **Gotcha:** ADLS Gen2 paths are case-sensitive on Linux-backed storage but the ADF UI won't warn you — a typo'd folder case creates a *new empty path* silently instead of erroring.
- **Quota to know:** Copy Activity throughput is governed by **DIUs (Data Integration Units)** — default is auto (up to 4 DIU for small files like this). For a 300-byte CSV this is irrelevant, but an interviewer may ask you to explain DIU vs the Self-Hosted IR's own CPU/memory limits (SHIR is not used here since ADLS Gen2 is natively reachable by Azure IR).
- **Interview question:** *"Why not have Databricks read directly from the source system and skip ADF's landing-zone copy entirely?"* Correct answer: you *could*, but then you lose ADF's centralized scheduling/retry/alerting and the audit trail of "when exactly did this file arrive," and you couple your transformation code to knowing every possible source-system protocol (SFTP, API, DB) instead of always reading from one consistent landing convention.

---

## 3. SUBTOPIC 3 — Bronze Layer Load Pipeline Pattern

### 3.1 WHAT
The **Bronze load pipeline pattern** is the reusable ADF template that takes whatever landed in the raw zone (subtopic 2) and produces a **Bronze Delta table**: schema captured, file format normalized, minimal metadata columns added (ingestion timestamp, source file name, batch id), but **no business-rule cleaning**.

### 3.2 WHY
Standardizing this as a *pattern* (not a one-off pipeline per source) matters because production lakehouses ingest dozens to hundreds of source feeds, and every one of them needs the same handful of steps (validate arrival → copy → stamp metadata → convert to Delta → trigger downstream). Writing this once as a **parameterized template pipeline** — driven by a metadata table or JSON config, not hard-coded per source — is what separates a maintainable ingestion framework from "50 nearly-identical pipelines that all drifted apart over 2 years." This module builds the *pattern* for one source (`orders`) so you understand the shape before you'd ever templatize it further.

### 3.3 WHERE ELSE
- This exact "land → stamp metadata → Delta-ize" pattern is what **Databricks Auto Loader** was built to automate at scale (you'll connect ADF to Auto Loader directly in subtopic 9, Part 3).
- Same shape appears in **Fivetran/Airbyte-style ELT tools** — they all converge on "raw landing → typed staging table" as step one, regardless of vendor.

### 3.4 HOW — Step by step in ADF Studio
This subtopic is where ADF **hands off to Databricks** for the first time — so you're about to build the piece that subtopic 4 (linked service) and subtopic 5 (Notebook activity) will plug into. For now, structure the *pipeline shape*; you'll wire the actual Databricks activity once the linked service exists.

1. In pipeline `PL_I4_land_raw_orders` (from subtopic 2), after `CP_land_to_bronze_staging` succeeds, you will add a **Databricks Notebook activity** named `DBX_bronze_load_orders` — leave a placeholder **Wait** activity (1 second) here for now if you want to test the pipeline shape before Databricks is wired up; you'll replace it with the real activity in Part 2 of this module.
2. Decide and document the **Bronze table target path now**, since the notebook you'll write in Part 2 needs it: `abfss://bronze@stadflearningdev.dfs.core.windows.net/I4-medallion-orchestration/orders/` as a **Delta** table, partitioned by `order_date` (small cardinality, matches how you'll query it later).
3. Add these **required metadata columns** to your mental schema for the Bronze notebook to add (you'll implement this in Part 2's notebook code):
   - `_ingested_at` (timestamp, when the Databricks job ran)
   - `_source_file` (string, the original CSV filename)
   - `_batch_id` (string, from the `p_batch_date` pipeline parameter, passed through)

### 3.5 EDGE CASES & GOTCHAS
- **Mistake:** applying business rules (like dropping the row with missing `customer_id`) at Bronze load time. This is a Silver-layer job. If you clean at Bronze, you lose the ability to answer "what did the source system actually send us on Jan 6th?" — a question auditors and debugging sessions ask constantly.
- **Gotcha:** if you don't explicitly set a **partition column**, Delta tables on small datasets like this practice file will still work fine, but at production scale an unpartitioned Bronze table becomes a full-table-scan bottleneck for every downstream Silver read. Get the partitioning habit right even on toy data.
- **Interview question:** *"Your Bronze load pipeline ran twice for the same file by accident (retry storm). What do you see in the Bronze table, and how do you prevent damage?"* Correct answer: because Bronze is typically **append-only**, you'd see duplicate rows. Prevention: either (a) make the Bronze write **idempotent** using a Delta `MERGE` keyed on `(_source_file, order_id)` instead of a blind append, or (b) rely on Auto Loader's built-in **exactly-once file-level checkpointing** (subtopic 9) so the same file is never reprocessed twice even on pipeline retries.

---

**End of Part 1.** Continue to **Part 2** for: Databricks linked service (interactive vs job cluster vs SQL warehouse), Databricks Notebook activity, and Databricks Jar/Python activity.

### Module I4 Progress Tracker (after Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Medallion architecture: ADF's role | ✅ Done |
| 2 | Landing zone design & raw ingestion pipeline | ✅ Done |
| 3 | Bronze layer load pipeline pattern | ✅ Done |
| 4 | Databricks linked service (interactive/job/SQL warehouse) | ⬜ Not started |
| 5 | Databricks Notebook activity | ⬜ Not started |
| 6 | Databricks Jar/Python activity | ⬜ Not started |
| 7 | Triggering a Databricks Job/Workflow from ADF | ⬜ Not started |
| 8 | Passing parameters into notebooks | ⬜ Not started |
| 9 | Orchestrating Auto Loader via ADF-triggered notebook | ⬜ Not started |
| 10 | Chaining Bronze→Silver→Gold via Execute Pipeline | ⬜ Not started |
| 11 | End-to-end medallion pipeline with DQ gates | ⬜ Not started |
| 12 | Orchestrating a Lakeflow Declarative Pipeline (DLT) run | ⬜ Not started |

**Continuation instruction to paste back:** *"Continue Module I4, Part 2 of 4 — cover subtopics 4–6 (Databricks linked service, Notebook activity, Jar/Python activity) with the same depth and structure."*
