# Module A1 — ADF Fundamentals & Architecture (Part 2 of 2)

Continuing from Part 1 (subtopics 1–5 covered there). This part covers subtopics 6–11, the hands-on workspace walkthrough, cleanup, Git export, and the Mastery Check.

---

## Subtopic 6 of 11 — Self-Hosted Integration Runtime

### 1. WHAT
The **Self-Hosted IR (SHIR)** is a lightweight agent (a Windows service, technically) that you install on a machine **you control** — an on-prem server, or a VM inside a private Azure VNet — which then acts as a secure bridge between ADF (in the cloud) and data sources that aren't publicly reachable (an on-prem SQL Server, a file share behind a firewall, a private database in a VNet with no public endpoint).

### 2. WHY
Cloud services can't magically reach into your private network. Rather than forcing you to expose an on-prem database to the public internet (a security nightmare), Microsoft lets you install a small outbound-only agent inside your network. The SHIR only makes **outbound** HTTPS calls to Azure (polling for work, sending results) — it never requires an inbound firewall port to be opened. This is a huge production selling point: your security team doesn't have to punch holes in the firewall.

### 3. WHERE ELSE it applies
- Any hybrid-cloud scenario: banks with core systems that legally cannot leave on-prem, manufacturers with SCADA/OT systems on isolated networks, orgs mid-migration to the cloud who still have legacy on-prem data warehouses.
- The same "outbound-only agent" pattern shows up elsewhere: GitHub Actions self-hosted runners, Fivetran's Hybrid Deployment agent, and Azure Arc agents all use this exact security model.

### 4. HOW — step by step in the Portal (reference only — do not install for A1)
You won't install one in this module (no on-prem source exists in this course yet), but here's the exact flow for when you eventually need it:
1. Launch Studio → **Manage tab** → **Integration runtimes** → **+ New** → **Azure, Self-Hosted** → **Self-Hosted**
2. Name it (e.g., `SHIR-OnPrem-Dev`) → Create
3. ADF shows you an **authentication key** (Key1/Key2) and a **download link** for the Integration Runtime installer (a small Windows MSI)
4. On the target machine (your on-prem server or VM): install the MSI, then paste the authentication key when prompted — this registers that machine as a node for this specific IR
5. Back in ADF Studio, the IR's status flips from "Pending" to "Running" once the node checks in
6. Optionally register a **second node on a second machine** for high availability — SHIR supports multiple nodes behind one logical IR name for failover and load balancing

### 5. EDGE CASES & gotchas
- **Cost note**: The SHIR software itself is **free** — you only pay for the VM/server it runs on (if you spin one up in Azure) plus the activity-run charges (typically billed at a *lower* per-run rate than Azure IR, since Microsoft isn't providing the compute).
- **Common production mistake**: installing the SHIR on a machine that also does other heavy work — under load, data movement competes for CPU/RAM with whatever else runs there, causing intermittent slow copies that are hard to diagnose.
- **Interview question**: *"What happens if the SHIR machine goes offline mid-pipeline-run?"* — The activity fails with a timeout/connectivity error; this is exactly why production setups use **multiple nodes** for the same logical SHIR — if one node is down, ADF routes work to another registered node.
- **Gotcha**: The SHIR machine's **outbound firewall rules** must allow HTTPS (443) to specific Microsoft Download Center, Service Bus, and Azure Storage endpoints — a surprisingly common "why won't my SHIR register" support ticket is a corporate proxy blocking one of these silently.
- **Version drift gotcha**: Self-hosted IR nodes need periodic manual/auto updates; a stale SHIR version can silently lose support for newer connectors or Data Flow features — worth checking the installed version against the latest release periodically in production.

---

## Subtopic 7 of 11 — Azure-SSIS Integration Runtime

### 1. WHAT
The **Azure-SSIS IR** is a dedicated, managed cluster of Azure VMs specifically provisioned to **execute existing SQL Server Integration Services (SSIS) packages** in the cloud, without rewriting them. It's a "lift-and-shift" mechanism: if a company has years of legacy SSIS `.dtsx` packages, they can deploy them to the cloud via this IR instead of rebuilding everything as native ADF pipelines.

### 2. WHY
Rewriting hundreds of mature, battle-tested SSIS packages into native ADF pipelines is expensive and risky. The Azure-SSIS IR lets a company **modernize infrastructure (move off on-prem SQL Server hardware) without modernizing the workload itself on day one** — a very common, pragmatic enterprise migration strategy: "lift and shift now, re-architect later."

### 3. WHERE ELSE it applies
Extremely common in large, older enterprises (banking, insurance, government, retail) that built their entire ETL estate on SSIS over the past 15–20 years and can't justify a full rewrite project. You'll see this IR type mentioned constantly in "legacy modernization" job descriptions.

### 4. HOW — step by step in the Portal (reference only — not created in this course; no SSIS packages exist for us to run)
1. Launch Studio → **Manage tab** → **Integration runtimes** → **+ New** → **Azure, Self-Hosted** → **Azure-SSIS**
2. Configure: node size (VM SKU, e.g., Standard_D2_v3 as the smallest practical size), node count (minimum 1 for dev/test, more for prod HA), and edition (Standard vs Enterprise, which unlocks features like CDC components)
3. Configure the **SSISDB catalog** — this requires an Azure SQL Database or Managed Instance to host the SSIS project/package metadata (this is why SQL DB shows up as a prerequisite for this IR type specifically)
4. Deploy — provisioning takes several minutes since it's spinning up actual VMs, unlike the near-instant Azure IR

### 5. EDGE CASES & gotchas
- **Major cost gotcha**: Unlike Azure IR, this is **billed per-node, per-hour, for as long as the IR is running** — regardless of whether a package is actively executing. This is the single most expensive IR type to leave running idle, which is why production guidance is almost universally "start it right before your SSIS batch window, stop it right after" (using a **Web Activity or Azure Function calling the ADF REST API / PowerShell `Start-AzDataFactoryV2IntegrationRuntime` / `Stop-...`** cmdlet on a schedule).
- We will **not provision this IR type in this learning roadmap** (no SQL DB/legacy SSIS packages exist here, and node-hour billing makes it unsuitable for a $0-target sandbox) — this subtopic is knowledge-only, for interview readiness.
- **Interview question**: *"Why does Azure-SSIS IR need a SQL DB, but Azure/Self-Hosted IR doesn't?"* — Because the SSISDB catalog (which stores package definitions, execution logs, and environment variables — the same catalog SSIS on-prem uses) has to live somewhere queryable; ADF's own metadata store isn't exposed for this purpose.

---

## Subtopic 8 of 11 — IR Regions and Data Movement

### 1. WHAT
Every IR (Azure or Self-Hosted) has a **region** associated with it, and every data movement operation has an implicit "where does the compute physically run" answer. For Azure IR, this is either an explicit region you pick or "Auto Resolve" (which infers a region based on your sink dataset's location, or falls back to the factory's own region). For Self-Hosted IR, "region" is really just wherever your physical machine sits — Azure doesn't manage that placement at all.

### 2. WHY
Region choice affects three things that matter in production: **(1) latency/throughput** — moving data within the same region is faster and cheaper than cross-region; **(2) data residency/compliance** — some regulations (GDPR, data localization laws) require certain data to never leave a specific geography, which means you must pin the IR's region explicitly rather than trust Auto Resolve; **(3) egress cost** — Azure charges for data leaving a region to another region, so cross-region copy patterns silently cost more than same-region ones.

### 3. WHERE ELSE it applies
This concept — "make sure compute runs close to your data, and know exactly where it runs for compliance" — is universal in cloud architecture: AWS has region-locked S3 + Lambda patterns, GCP has similar Cloud Storage + Dataflow region alignment. Any regulated industry (health, finance, government) building on any cloud faces this same design decision.

### 4. HOW — step by step in the Portal
1. Launch Studio → **Manage tab** → **Integration runtimes** → click on `AutoResolveIntegrationRuntime` → note the **Region** field shows "Auto Resolve"
2. To verify which region a *specific past run* actually executed in: **Monitor tab** → **Pipeline runs** → click a run → click into the Copy Activity's details → the run details panel shows the **actual IR location used** for that execution — this is the ground truth, more reliable than assuming from the "Auto Resolve" setting alone
3. When creating a Linked Service, note there's no per-Linked-Service region setting — region is entirely an IR-level concern; the Linked Service just references which IR it uses

### 5. EDGE CASES & gotchas
- **Gotcha**: "Auto Resolve" resolving unexpectedly is a real production debugging scenario — if your source is in Region A and your sink is in Region B, Azure IR compute typically runs in the sink's region, but this isn't always obvious from the authoring UI alone; always confirm via the Monitor tab's run details when performance is unexpectedly slow.
- **Interview question**: *"Your company has a GDPR requirement that all data processing must occur within EU regions. What IR configuration would you use?"* — Correct answer: create an **explicitly region-pinned Azure IR** (e.g., West Europe), and reference that IR from every relevant Linked Service — never rely on Auto Resolve for compliance-sensitive workloads.
- **Common mistake**: forgetting that Self-Hosted IR has **no region concept from Azure's side at all** — if compliance requires "data must stay in Germany," and your SHIR machine is physically hosted in a German datacenter, that satisfies the requirement regardless of what region your ADF *factory resource* itself is registered in. Factory region and data-processing region are two different things.

---

## Subtopic 9 of 11 — ADF Studio: Author, Monitor, Manage Tabs

### 1. WHAT
**ADF Studio** is the dedicated web application (separate URL from the Azure Portal) where you actually build, run, and observe everything. It has (as of current Microsoft documentation) a left-hand navigation with: **Home**, **Author** (pencil icon), **Monitor** (speedometer-style icon), and **Manage** (toolbox icon).
- **Author**: where you create and edit Pipelines, Datasets, Data Flows, and (if using Git mode) manage branches — this is your primary "build" workspace.
- **Monitor**: where you observe pipeline runs, trigger runs, and activity runs after they've executed — status, duration, error messages, and a rerun button.
- **Manage** (a.k.a. the "Management Hub"): where you configure everything that isn't a pipeline itself — Linked Services, Integration Runtimes, Triggers, source control (Git) configuration, Global Parameters, and Azure Key Vault-linked credentials.

### 2. WHY
Separating "build," "run history," and "connections/infrastructure" into distinct tabs mirrors how you actually think about a data platform day-to-day: most of your active development time is in Author; most of your on-call/troubleshooting time is in Monitor; and Manage is where you go relatively rarely, mainly during initial setup or when credentials/connections change.

### 3. WHERE ELSE it applies
This author/monitor/manage split is essentially identical in Synapse Studio's Pipelines experience and conceptually mirrors Airflow's DAG-authoring-vs-Airflow-UI-run-history split. Recognizing this pattern helps you navigate any similar orchestration tool quickly.

### 4. HOW — step by step in the Portal (hands-on walkthrough — do this now)
1. Azure Portal → `rg-adf-learning` → `adf-learning-dev` → **Overview** → click **Launch Studio**
2. You land on the **Home** page — note the shortcut tiles: "Ingest" (wizard for quick Copy Activity setup), "Orchestrate" (jumps to Author → new blank pipeline), "Transform data with dataflows," and "Configure SSIS integration runtime"
3. Click the **pencil icon (Author)** in the left rail
   - Expand **Pipelines**, **Datasets**, **Data flows** in the left sub-panel — all empty right now
   - Click **Pipelines → "+" → New pipeline** to open a blank canvas — note the **Activities pane** (left), the **canvas** (center), and the **Properties pane** (right, appears when you click the canvas background — shows Name, Description, Parameters, Variables tabs)
   - Drag any activity (e.g., a **Wait** activity from the "General" category) onto the canvas just to see how it looks — don't configure or publish it yet
4. Click the **toolbox icon (Manage)**
   - Click **Linked services** — currently empty
   - Click **Integration runtimes** — see your default `AutoResolveIntegrationRuntime`
   - Click **Triggers** — currently empty
   - Click **Source control** — this is where Git configuration lives if you skipped it during factory creation
5. Click the **speedometer icon (Monitor)**
   - **Pipeline runs**, **Trigger runs**, **Activity runs** tabs — all empty, since nothing has run yet
   - Note the **Alerts & metrics** sub-section — this is where you'd wire up Azure Monitor alerts for pipeline failures in production

### 5. EDGE CASES & gotchas
- **Gotcha**: Changes made in the Author tab are **not live** until you click **Publish** (top toolbar) — a very common beginner confusion is testing a pipeline via "Debug" (which *does* run unpublished changes) versus triggering it for real (which uses the last *published* version only). We'll hit this directly once we build real pipelines in A2/A3.
- **Interview question**: *"If you delete a trigger from the Manage tab, does that also delete the pipeline it was attached to?"* — No — triggers, pipelines, datasets, and linked services are independent, separately-deletable objects; deleting one doesn't cascade-delete the others (though a pipeline referencing a now-deleted dataset will show a validation error).
- **Common mistake**: browsing in a browser other than Chrome/Edge — Data Factory's visual authoring UI has historically had inconsistent behavior on other browsers, so stick to Chrome or Edge for this entire course.

---

## Subtopic 10 of 11 — ADF vs Databricks vs Logic Apps Use-Case Boundaries

### 1. WHAT
Three Azure services that beginners frequently conflate:
- **ADF**: orchestration + data movement — "move data from A to B, on this schedule, with this dependency chain."
- **Databricks**: a managed Apache Spark platform for **heavy, code-first data transformation and machine learning** at scale — "take this huge dataset and run complex distributed computation on it" (usually in Python/Scala/SQL notebooks).
- **Logic Apps**: a **lightweight, general-purpose workflow/integration automation** service, more oriented toward business-process and SaaS-app integration (e.g., "when a new row is added to a SharePoint list, send a Teams message and create a Salesforce record") rather than large-scale data engineering.

### 2. WHY
Each tool is optimized for a different shape of problem, and using the wrong one causes real production pain: trying to do heavy Spark-scale transformation logic *inside* ADF's own Mapping Data Flows can become slow and hard to unit-test compared to a proper Databricks notebook; trying to use Logic Apps for large data volumes hits throughput/connector limits it wasn't designed for; trying to use Databricks purely as a "run this at 2am" scheduler is massive overkill compared to an ADF trigger. Knowing these boundaries — and being able to justify tool choice — is one of the most common **system design interview questions** for a data engineering role.

### 3. WHERE ELSE it applies
The realistic production pattern almost every company converges on: **ADF orchestrates, Databricks transforms, Logic Apps handles ad-hoc business-process automation/notifications** — e.g., an ADF pipeline's last activity is often literally "call this Databricks notebook" or "call this Logic App to post a Teams alert if the pipeline failed." They're complementary, not competing.

### 4. HOW — step by step
Nothing to build for this subtopic in A1 — it's purely conceptual comparison, reinforced by direct hands-on Databricks orchestration later in the roadmap (Intermediate modules, I4+). For now:
1. Optionally browse the Azure Portal's "Create a resource" search for "Databricks" and "Logic App" just to see they're separate resource types with separate blades — don't create either.

### 5. EDGE CASES & gotchas
- **Interview question**: *"When would you use ADF's own Mapping Data Flow instead of calling out to Databricks?"* — When the transformation logic is relatively simple (joins, filters, aggregations, basic data cleansing) and you want a no-code/low-code visual experience maintained by less Spark-specialized engineers; reach for Databricks when transformations are complex, require custom libraries/ML, need fine-grained performance tuning, or are already maintained as notebooks by a data science team.
- **Gotcha**: Some beginners think Logic Apps and ADF triggers are interchangeable for "starting a pipeline on an event" — they can overlap (e.g., both can react to a Blob Storage event), but Logic Apps shines for **cross-SaaS business process automation** while ADF's native event triggers are usually the simpler, more directly integrated choice purely for "kick off my data pipeline when a file lands."
- **Common mistake**: over-engineering a simple two-step data movement task by routing it through Logic Apps + ADF + a Databricks notebook when a single Copy Activity in ADF alone would have sufficed — a sign of not understanding these boundaries in an interview or in real design review.

---

## Subtopic 11 of 11 — Resource Hierarchy (Factory → Pipelines/Datasets/Linked Services)

### 1. WHAT
The **Data Factory** is the top-level Azure resource (the thing you see in the Azure Portal, with its own resource ID, region, and billing). Everything else — Pipelines, Datasets, Linked Services, Data Flows, Triggers, Integration Runtimes — is a **child object that lives inside exactly one Data Factory**. You cannot share a Pipeline or Dataset across two different Factory instances directly (you'd have to export/import or use Git-based promotion between environments instead).

### 2. WHY
This hierarchy is why environment separation (dev/test/prod) in ADF is typically done via **separate Factory instances** (e.g., `adf-learning-dev`, `adf-learning-test`, `adf-learning-prod`) rather than folders within one Factory — each environment gets its own fully isolated set of pipelines, datasets, and credentials, promoted between environments via **Git + ARM template deployment**, not by copy-pasting objects manually.

### 3. WHERE ELSE it applies
This "one top-level container, everything else nested and non-shareable across containers" pattern matches how most Azure PaaS services work: a Logic App's workflows live inside one Logic App resource; a Function App's functions live inside one Function App resource. Recognizing this pattern helps you correctly reason about environment promotion strategy for almost any Azure service, not just ADF.

### 4. HOW — step by step in the Portal
1. In ADF Studio's **Author** tab, right-click the **Pipelines** folder → **New Pipeline** → name it `PL_WorkspaceWalkthrough_A1` (per your `PL_` convention)
2. Notice: everything you create here — this pipeline, any dataset, any linked service — is scoped entirely to `adf-learning-dev`. If you later create a second factory (e.g., for a "test" environment), none of these objects appear there automatically.
3. This is also visible at the Azure Resource Manager level: run `az resource list --resource-group rg-adf-learning` — you'll see only **one** resource (the Factory itself); pipelines/datasets/etc. are not separate ARM resources — they're sub-objects managed by the Factory's own control plane, which is why they get exported via **"Export ARM template"** as a bundled package, not as individually addressable Azure resources.

### 5. EDGE CASES & gotchas
- **Interview question**: *"How do you promote a pipeline from dev to prod in ADF?"* — Via **Git integration + ARM template deployment** (or Azure DevOps/GitHub Actions CI/CD): the dev factory is Git-connected, changes are committed/PR'd into the collaboration branch, an ARM template is generated (automatically via the `adf_publish` branch, or via CI pipeline), and that template is deployed against the prod factory's resource — never by manually recreating pipelines by hand in the prod UI.
- **Gotcha**: Global Parameters (Manage tab) are the one thing that's still Factory-scoped but *not* pipeline-scoped — they're often the mechanism used to hold environment-specific values (like a storage account name) so the *same* pipeline JSON works unchanged across dev/test/prod, with only the Global Parameter values differing per Factory.
- **Common mistake**: assuming you can "move" a single pipeline from one Factory to another via the UI — there's no such button; the standard mechanism is Git branch + ARM template deployment (or manually copying pipeline JSON via the code view, which is fine for learning but not how production promotion works).

---

## 🖐️ Hands-On: Full Workspace Walkthrough (Practice Target for A1)

You already started this in Subtopic 9 and 11. Complete the full walkthrough now:

1. In ADF Studio → **Home** tab: click each of the four shortcut tiles once (Ingest, Orchestrate, Transform with dataflows, Configure SSIS integration runtime) just to see what wizard/screen each one opens — **cancel out without creating anything** from the Ingest/SSIS wizards, since those would try to provision real objects.
2. In **Author**: create the blank pipeline `PL_WorkspaceWalkthrough_A1`, drag a **Wait** activity onto the canvas, set its "Wait time in seconds" property to `5` in the Properties pane, and click **Debug** (top toolbar) — this runs it live without publishing.
3. Watch it execute in real time in the small run-status panel that appears at the bottom of the canvas — this is a "mini-Monitor" view embedded in Author.
4. Go to **Monitor tab** → **Pipeline runs** → you should now see one Debug run for `PL_WorkspaceWalkthrough_A1` — click into it to see the activity-level detail (start time, duration, status = Succeeded).
5. Go back to **Author**, click **Publish all** (top toolbar) → confirm — this is the first time you've published anything to this factory.
6. In **Manage → Integration runtimes**, confirm you still only see `AutoResolveIntegrationRuntime` (a Wait activity doesn't even require real data-movement IR usage, but confirms the object exists).

This satisfies the Practice Target for A1: **create a factory, explore all three Studio tabs, and run one real (if trivial) pipeline end-to-end** — you've now touched every core concept from this module hands-on.

---

## 🌿 END OF MODULE — Git Export

Export and commit what you built:

1. In ADF Studio, since you're not yet in Git mode, get the pipeline JSON manually: **Author** → click `PL_WorkspaceWalkthrough_A1` → **{ }** (code view icon, top-right of the pipeline canvas) → copy the JSON.
2. On your machine, inside your cloned repo on branch `feature/A1-fundamentals`:
```bash
mkdir -p modules/A1-fundamentals
```
3. Save the copied JSON as `modules/A1-fundamentals/PL_WorkspaceWalkthrough_A1.json`
4. Create a short README for the module:
```bash
cat > modules/A1-fundamentals/README.md << 'EOF'
# Module A1 — ADF Fundamentals & Architecture

Resources: rg-adf-learning, adf-learning-dev (Central India)
Covered: ADF fundamentals, IR types, ADF Studio tabs, resource hierarchy, tool boundaries (Databricks/Logic Apps).
Hands-on artifact: PL_WorkspaceWalkthrough_A1 (single Wait activity, published).
EOF
```
5. Commit and push:
```bash
git add modules/A1-fundamentals/
git commit -m "A1: ADF fundamentals - workspace walkthrough pipeline + notes"
git push -u origin feature/A1-fundamentals
```
6. On GitHub: open a Pull Request from `feature/A1-fundamentals` → `main`, review, and merge.
7. Locally, after merge:
```bash
git checkout main
git pull
git branch -d feature/A1-fundamentals
```

---

## 🧹 END OF MODULE — Cleanup / Pause Steps (Cost Control)

Good news: A1 used **no billable compute** (no Copy Activity, no Data Flow, no SSIS IR, no SQL DB). There is nothing that incurs an ongoing cost to pause. Specifically:
- ❌ Nothing to stop — you have no running compute (Azure IR has no idle charge; you only used a trivial Wait activity debug run)
- ✅ You **can safely leave** `adf-learning-dev` and `rg-adf-learning` exactly as they are — they won't bill you anything while idle
- If you want to be extra cautious anyway, you could delete `PL_WorkspaceWalkthrough_A1` after committing its JSON to Git (since you can always redeploy it from the exported JSON later) — but this is optional, not required, for cost reasons.

**Nothing to provision-then-tear-down this module** — A1 is your only $0-cost module in the entire roadmap; enjoy it before Copy Activities and Data Flows start incurring real (small) charges from A2 onward.

---

## ✅ Mastery Check — Module A1

### Recap of all subtopics covered
1. What is Azure Data Factory
2. ADF vs Synapse Pipelines vs Fabric Data Factory
3. Core components: pipelines, activities, datasets, linked services, triggers
4. Integration Runtime concept
5. Azure Integration Runtime
6. Self-Hosted Integration Runtime
7. Azure-SSIS Integration Runtime
8. IR regions and data movement
9. ADF Studio: Author, Monitor, Manage tabs
10. ADF vs Databricks vs Logic Apps use-case boundaries
11. Resource hierarchy (Factory → pipelines/datasets/linked services)

If any of these feel shaky, re-read that subtopic before moving on — nothing here is skippable, since A2 builds directly on all of it.

### 15 Unseen Scenario-Based Practice Questions (no answers given — self-test first)

1. Your company has an on-prem SQL Server that will never be exposed to the public internet. Which IR type must you use, and why can it work without opening any inbound firewall port?
2. A colleague says "I don't need to learn Synapse Pipelines separately since I know ADF." Is this fully true? What's the nuance?
3. You create a Dataset pointing at a CSV file but haven't created a Pipeline yet. Is this Dataset "doing" anything at this point? Why or why not?
4. What's the difference between what you configure on a Linked Service versus what you configure on the Dataset built on top of it?
5. Your manager asks you to make sure all data processing for a French customer's pipeline happens only within EU Azure regions. Which specific IR setting addresses this, and why is "Auto Resolve" risky here?
6. Why does Azure-SSIS IR require an Azure SQL Database as a prerequisite, but Azure IR and Self-Hosted IR do not?
7. You leave an Azure-SSIS IR running 24/7 in a dev environment "just in case." What's wrong with this from a cost perspective, and what's the standard production fix?
8. In ADF Studio, you make changes to a pipeline in the Author tab, then trigger it via its schedule trigger — but it runs the *old* version of the pipeline. What did you forget to do?
9. Explain, in your own words, why ADF pipelines/datasets are not independently listed when you run `az resource list` against the resource group.
10. Your team wants to promote pipelines from a dev Factory to a prod Factory. Why can't you just "copy" the pipeline objects directly between factories via the UI?
11. A junior engineer built an entire nightly ETL process by chaining together five separate Logic Apps instead of one ADF pipeline. What tool-boundary misunderstanding likely caused this design choice?
12. What's the practical difference between a Dataset and a Linked Service in one sentence each, and why does interview panels commonly ask this?
13. Why is the default `AutoResolveIntegrationRuntime` sufficient for the vast majority of learning and even many production cloud-to-cloud scenarios?
14. If your Self-Hosted IR machine loses internet connectivity for 10 minutes during a scheduled pipeline run, what happens to that run, and how would a production setup mitigate this risk?
15. You're asked in an interview: "Walk me through what happens, end-to-end, from a trigger firing to data landing in a destination." Structure your answer using the five core ADF components from Subtopic 3.

### Practice Target Artifact
You already built it during this module: **`PL_WorkspaceWalkthrough_A1`** — a published pipeline in `adf-learning-dev` containing a single Wait activity, run successfully via Debug and visible in the Monitor tab, with its JSON committed to your GitHub repo under `modules/A1-fundamentals/`.

### ✅ You are ready for Module A2 if...
- You can explain, without notes, what a Linked Service, Dataset, Activity, Pipeline, and Trigger each are and how they relate to each other.
- You can confidently navigate Author, Monitor, and Manage in ADF Studio without hesitating on where a given object lives.
- You understand *why* Azure IR is free-to-idle but Azure-SSIS IR is not, and can explain the cost implication of each.
- You can explain, in one or two sentences, when you'd reach for Databricks or Logic Apps instead of staying purely inside ADF.
- Your `PL_WorkspaceWalkthrough_A1` pipeline is published and its JSON is committed and merged into `main` on GitHub.

---

### ➡️ To start the next module, just paste:
> A2. [module name] — [subtopics, or "all subtopics for this module per the roadmap"]

(No need to re-paste the master prompt or conventions — I'll keep applying them automatically for the rest of the course.)
