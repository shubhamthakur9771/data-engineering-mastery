# Module I8 — Security: Managed Identity, Key Vault & Networking

**Roadmap position:** Intermediate track, Module 8 of 10 (I8)
**Purpose:** Secure the platform the way a real environment requires, not just the way the demo works.
**What you must be able to do by the end:** Replace stored credentials with managed identity + Key Vault, and explain when Managed VNet / Private Endpoints are required.
**Practice Target:** 15 security-configuration scenarios (managed identity, Key Vault, private endpoints).

> Verification note: The click-paths below were checked against current Microsoft Learn documentation (Manage → Managed private endpoints; Manage → Linked services → Azure Key Vault; Integration runtime setup → "Virtual network configuration") as of September 2026. Azure occasionally relabels preview features to GA without notice — if a screen name doesn't match exactly, look one tab over; the underlying concepts below haven't changed.

---

## 0. Git / GitHub Workflow — START

Run these before touching the portal.

```bash
# from your local clone of the repo that holds /modules/<module-code>-<slug>/
git checkout main
git pull origin main

# create and switch to this module's feature branch
git checkout -b feature/I8-security

# create the module folder if it doesn't exist yet
mkdir -p modules/I8-security/{pipeline-json,arm-templates,notebooks,screenshots}
```

**Restoring prior state (if you deleted resources after I7):**
Since Managed Identity is a *property of the Data Factory resource itself* (not something exported in pipeline JSON), if you deleted and recreated `adf-learning-dev` since the last module, its System-Assigned Managed Identity will have a **brand-new Object ID**. Any Key Vault access policies / RBAC role assignments pointing at the old identity are now dead references and must be redone (see Subtopic 2). If you kept ARM templates from I1–I7 in `/modules/*/arm-templates/`, redeploy the factory itself first:

```bash
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/I1-foundations/arm-templates/adf-factory.json
```

Then re-import pipelines/datasets/linked services via **ADF Studio → Manage → ARM Template → Import ARM Template**, pointing at each module's exported template, oldest module first.

---

## 1. New Azure Resources Needed for This Module

| Resource | Needed? | Tier / SKU (lowest cost) | Billable? |
|---|---|---|---|
| Azure Key Vault | **Yes, new** | **Standard** tier (Premium only needed for HSM-backed keys, which you don't need) | Nearly free at this scale — Key Vault charges per 10,000 operations (~$0.03/10k). At student/practice volume this is pennies for the whole module. |
| Azure Data Factory | Already exists (`adf-learning-dev` from I1) | N/A | No new cost |
| ADLS Gen2 storage account | Already exists (`stadflearningdev` from I1) | N/A | No new cost — you'll only toggle its firewall, not recreate it |
| Azure SQL Database | Already exists from earlier module (if not, create **Basic/5 DTU** or serverless **General Purpose, auto-pause 1 hr**) | Basic tier | ⚠️ Billable while running. You'll pause/delete at end of module. |
| Virtual Network (customer-owned VNet) | **Optional** — only if you want to practice the "bring your own VNet" pattern for Self-Hosted IR; **not required** for Managed VNet, since Managed VNet is a Microsoft-hosted VNet you don't provision | N/A if skipped | Free (VNets themselves are free; you only pay for VMs/gateways inside them, which we won't add) |

### 1.1 Provisioning steps

**Create the Key Vault (Portal):**
1. Portal → search "Key Vault" → **+ Create**
2. **Subscription:** your subscription → **Resource group:** `rg-adf-learning`
3. **Key vault name:** `kv-adflearningdev` (must be globally unique — append initials/digits if taken)
4. **Region:** same region as `adf-learning-dev` (reduces latency and avoids cross-region egress)
5. **Pricing tier:** **Standard**
6. Next: **Access configuration** tab → **Permission model:** select **Azure role-based access control (RBAC)** (not the legacy Vault access policy model — RBAC is what current Microsoft guidance recommends and what you'll use in Subtopic 2 and 3)
7. Next: **Networking** tab → for now leave **Public access: All networks enabled** (you'll lock this down in Subtopic 8–10 once Managed VNet is live; locking it down first would block you from creating secrets)
8. **Review + create** → **Create**

**CLI equivalent:**
```bash
az keyvault create \
  --name kv-adflearningdev \
  --resource-group rg-adf-learning \
  --location <same-region-as-adf> \
  --sku standard \
  --enable-rbac-authorization true
```

⚠️ **Cost warning:** Key Vault itself has no monthly base fee — you only pay per operation and (if you enable it later) per secret-rotation execution via Event Grid/Automation. Safe to leave running between sessions; it will not bill you meaningfully while idle.

⚠️ **Cost warning (SQL DB):** if you provision a new Azure SQL DB for this module's AAD-auth practice, use **Basic (5 DTU, ~$5/month prorated to pennies/hour)** or **Serverless Gen5 1 vCore with auto-pause after 60 min**. Either way — **pause or delete it at the end of this module** (Section 5 below).

No Databricks, Synapse, or self-hosted-IR VM resources are needed for I8 — those come later in your roadmap (I4+ for Databricks, per your conventions file).

---

## 2. Datasets for Hands-On Practice

**Option (a) — inline sample dataset.** I8 is about *plumbing and access control*, not data transformation, so a tiny dataset is enough to prove that a pipeline can move data end-to-end using managed identity instead of stored keys. Using the same 12-row CSV across every security test also makes it obvious when a *failure* is caused by security config (auth/network) rather than data shape.

Save this as `customers_small.csv` and upload it to `raw/I8-security/input/customers_small.csv` in your `stadflearningdev` container:

```csv
CustomerID,FirstName,LastName,Country,SignupDate
1,Asha,Rao,India,2024-01-14
2,Wei,Chen,China,2024-01-15
3,Maria,Silva,Brazil,2024-01-16
4,John,Smith,USA,2024-01-17
5,Fatima,Noor,UAE,2024-01-18
6,Liam,O'Brien,Ireland,2024-01-19
7,Sara,Kim,South Korea,2024-01-20
8,Tom,Nguyen,Vietnam,2024-01-21
9,Elena,Popova,Russia,2024-01-22
10,Carlos,Gomez,Mexico,2024-01-23
11,Priya,Patel,India,2024-01-24
12,David,Cohen,Israel,2024-01-25
```

**Upload steps:**
1. Portal → `stadflearningdev` → **Containers** → `raw` (create if missing) → create folder path `I8-security/input/`
2. **Upload** → select the CSV → Upload

**Why option (a) and not a public dataset:** the learning objective this module is *"can this pipeline authenticate and reach the store,"* not *"can this pipeline transform interesting data."* A 12-row file makes every pipeline run near-instant, so you can iterate quickly through 15+ security scenarios without waiting on large copy jobs.

---

## 3. Subtopics

Each subtopic follows: **WHAT → WHY → WHERE ELSE → HOW (exact clicks) → EDGE CASES & gotchas.**

---

### 3.1 System-Assigned vs User-Assigned Managed Identity

**WHAT:**
A Managed Identity is an identity in Azure AD (Microsoft Entra ID) that Azure automatically manages for a resource, so that resource can authenticate to other Azure services *without any credential ever being stored in your pipeline, linked service JSON, or code*. **System-assigned (SA-MI)** is created and destroyed with the Data Factory itself — 1:1 lifecycle, cannot be reused elsewhere. **User-assigned (UA-MI)** is a standalone Azure resource you create independently, then *attach* to one or more Data Factories (or other resources) — it survives even if you delete the factory, and can be shared across many factories.

**WHY:**
In production you almost never want to type a password, connection string, or SAS token into a linked service. Credentials get committed to Git by accident, leaked in logs, or simply expire and break pipelines at 2 AM. A managed identity removes the credential entirely — Azure AD issues short-lived tokens behind the scenes. UA-MI specifically exists because System-assigned identities die with the resource: if you tear down and recreate a Data Factory (blue/green deployments, DR failover, dev/test recreation), every RBAC grant and Key Vault access policy pointing at the old SA-MI's Object ID becomes orphaned and must be re-granted. A UA-MI, provisioned once and attached to the new factory, keeps all downstream permissions intact.

**WHERE ELSE:**
The exact same SA-MI vs UA-MI decision applies to Azure Functions, App Service, Logic Apps, Azure VMs, AKS pods (workload identity), and Synapse workspaces. Any Azure resource that calls another Azure service should use managed identity over stored secrets wherever the target supports Azure AD auth (Storage, Key Vault, SQL, Synapse, Service Bus, Event Hubs, etc.). In multi-factory enterprise landscapes (dev/test/prod factories, or dozens of factories per business unit), a single UA-MI per environment tier is a very common pattern so that RBAC is granted once and every factory inherits it.

**HOW (exact steps):**

*System-assigned (already exists by default on every Data Factory since v2):*
1. ADF Studio → **Manage** (toolbox icon, left rail) → **Identity** section (under "Security" heading, or directly labeled **Managed identities** depending on portal version)
2. You'll see **System assigned managed identity** already toggled **On** — Azure created this automatically when `adf-learning-dev` was provisioned in Module I1.
3. Copy the **Object ID** shown here — you will paste this into Key Vault / Storage / SQL role assignments in later subtopics.
4. Alternatively via Azure Portal: `adf-learning-dev` resource → left menu **Identity** → **System assigned** tab → confirms **Status: On**, shows **Object (principal) ID**.

*User-assigned (create a new one for this module):*
1. Portal → search "Managed Identities" → **+ Create**
2. **Resource group:** `rg-adf-learning` → **Region:** same as factory → **Name:** `id-adflearningdev-uami`
3. **Review + create** → **Create**
4. Go to `adf-learning-dev` → left menu **Identity** → tab **User assigned** → **+ Add** → select `id-adflearningdev-uami` → **Add**
5. Back in ADF Studio → **Manage → Identity**, confirm the UA-MI now appears alongside the SA-MI. You now have *both* attached; you choose per-linked-service which one to authenticate with.

CLI equivalent:
```bash
az identity create --name id-adflearningdev-uami --resource-group rg-adf-learning
az datafactory identity assign --resource-group rg-adf-learning --factory-name adf-learning-dev \
  --identity-type SystemAssigned,UserAssigned \
  --user-assigned <resource-id-of-id-adflearningdev-uami>
```

**EDGE CASES & gotchas:**
- Deleting and recreating a Data Factory **always** issues a new SA-MI Object ID — every place you granted that identity access (Key Vault, Storage IAM, SQL contained user) silently breaks and must be redone. This is the #1 reason production teams standardize on UA-MI.
- A Data Factory can have **both** SA-MI and multiple UA-MIs simultaneously — but each individual linked service must be explicitly configured to use *one specific* identity type; it does not automatically try all of them.
- Interviewers commonly ask: *"your factory got recreated by a Terraform apply and pipelines started failing auth errors overnight — why?"* — answer: SA-MI Object ID changed, downstream RBAC/access-policy grants are now stale.
- UA-MI has its own **quota**: an identity can be assigned to a large but finite number of resources per subscription; at massive multi-factory scale this occasionally needs planning.
- Free tier note: Managed identities themselves are **free** — no cost for either SA-MI or UA-MI.

---

### 3.2 Key Vault Linked Service & Secret Referencing

**WHAT:**
An **Azure Key Vault linked service** is a special linked service type in ADF that doesn't connect to a data store — it connects to a *vault*, so that any other linked service (Storage, SQL, etc.) can pull a password/connection-string/SAS-token secret from Key Vault at runtime instead of having that secret typed directly into the linked service's JSON.

**WHY:**
Even with managed identity handling *authentication* for many services, some connectors (on-prem SQL Server, third-party SaaS APIs, FTP servers) only support username/password or API-key auth — there is no Azure AD identity to use. For those, Key Vault referencing is the next-best security posture: the secret lives in one centrally audited, access-controlled, rotatable vault, and ADF's linked service JSON only ever contains a *reference* (vault URL + secret name), never the value itself. This also means your exported ARM templates and Git-committed pipeline JSON are safe to commit — no secret leaks into source control.

**WHERE ELSE:**
Databricks secret scopes backed by Key Vault use an identical pattern. Azure Functions, App Service, and AKS (via Secrets Store CSI driver) all support "reference, don't embed" secret patterns backed by Key Vault. This is a universal Azure security pattern, not ADF-specific.

**HOW (exact steps):**
1. First, create a test secret in the vault: Portal → `kv-adflearningdev` → **Objects → Secrets** → **+ Generate/Import** → **Name:** `sql-admin-password` → **Value:** (a throwaway test password) → **Create**
2. Grant your factory's identity access to *read* secrets (do this now so Subtopic 3 also has context — full RBAC detail is in Subtopic 3): `kv-adflearningdev` → **Access control (IAM)** → **+ Add → Add role assignment** → Role: **Key Vault Secrets User** → **Members** tab → **Assign access to: Managed identity** → **+ Select members** → Managed identity type: **Data Factory** → select `adf-learning-dev` → **Review + assign**
3. In ADF Studio → **Manage → Linked services → + New**
4. Search **"Azure Key Vault"** → select it → **Continue**
5. **Name:** `LS_KeyVault_AdfLearningDev`
6. **Connect via integration runtime:** AutoResolveIntegrationRuntime (default)
7. **Azure subscription:** select from dropdown (or "Enter manually" and paste the vault's DNS name)
8. **Key vault name:** `kv-adflearningdev`
9. **Test connection** → should succeed once the RBAC role from step 2 has propagated (can take 1–5 minutes)
10. **Create**
11. Now edit any *other* linked service (e.g., a SQL Server linked service using SQL auth) → on the **Password** field, you'll see two radio-style options: **Azure Key Vault** vs **Data Factory** (plaintext, avoid this). Choose **Azure Key Vault** → **AKV linked service:** `LS_KeyVault_AdfLearningDev` → **Secret name:** `sql-admin-password` → leave **Secret version** blank (blank = always fetch latest version at runtime)

**EDGE CASES & gotchas:**
- If you get `"Caller was not found on any access policy"` — you're mixing the **legacy access-policy model** with an RBAC role assignment (or vice versa). Check which **Permission model** the vault is set to (Vault access policy vs Azure RBAC) under **Access configuration**, and grant access using the matching mechanism.
- Not every linked service field supports Key Vault referencing — check the specific connector's documentation; most first-party connectors (Storage, SQL, Blob, ADLS) support it for the password/key/SAS-token field, but some newer or niche connectors may only support full-connection-string-in-AKV mode, not per-field.
- Leaving **Secret version** blank fetches the *latest* version at every pipeline run — this is what enables zero-downtime rotation (Subtopic 9). Pinning a specific version defeats that and is a common production mistake auditors flag.
- Test Connection can fail for up to a few minutes after granting RBAC due to Azure AD role-assignment propagation delay — don't assume the config is wrong; wait and retry.
- Interview question: *"Why use a Key Vault linked service instead of just giving ADF's managed identity direct RBAC on the SQL server?"* — answer: because SQL Server auth (username/password) has no Azure AD identity concept for *some* legacy or non-Azure targets; Key Vault is the fallback for anything that can't do pure managed-identity auth.

---

### 3.3 RBAC Roles for Data Factory (Contributor, Data Factory Contributor)

**WHAT:**
Azure Role-Based Access Control (RBAC) governs *who can do what to the Data Factory resource itself* (create/edit/delete/publish pipelines, view monitoring, trigger runs) — this is separate from *what the Data Factory's managed identity can do to other resources* (covered in 3.1–3.2). Two built-in roles matter most here: **Contributor** (broad — can manage almost any resource type in the scope, including deleting the whole factory) and **Data Factory Contributor** (narrow — scoped specifically to `Microsoft.DataFactory/factories` actions: create/edit pipelines, datasets, linked services, triggers, and monitor runs, but cannot, for example, delete a resource group or manage unrelated resources).

**WHY:**
Least-privilege access control. Giving every data engineer subscription-level **Contributor** means anyone on the team could accidentally delete a storage account, VNet, or another team's SQL server. **Data Factory Contributor**, scoped narrowly to the factory resource, lets engineers do their day job (author/publish/monitor pipelines) without holding a blast-radius-large role. In enterprise environments this separation is often an audit/compliance requirement (SOC 2, ISO 27001 access-review controls).

**WHERE ELSE:**
Every Azure service has this same two-tier pattern: a generic **Contributor** role at RG/subscription scope, plus a **service-specific Contributor role** scoped to just that resource type (e.g., **Storage Blob Data Contributor**, **SQL DB Contributor**, **Key Vault Data Contributor**). Recognizing and using the narrow, service-specific role instead of the broad one is a core Azure security-review skill applicable everywhere, not just ADF.

**HOW (exact steps):**
1. Portal → `adf-learning-dev` resource → left menu **Access control (IAM)** → **+ Add → Add role assignment**
2. **Role** tab → search **"Data Factory Contributor"** → select → **Next**
3. **Members** tab → **Assign access to: User, group, or service principal** → **+ Select members** → search a test user/group (or your own account for practice) → **Select**
4. **Review + assign**
5. To see the difference, repeat with **Role: Contributor** scoped to `rg-adf-learning` (Resource Group level, not the factory) via `rg-adf-learning` → **Access control (IAM)** → **+ Add role assignment** — notice this grants control over *every* resource in the RG (storage, Key Vault, SQL, the factory), not just the factory.
6. Practice checking effective access: `adf-learning-dev` → **Access control (IAM)** → **Check access** → search the user → confirms exactly which roles apply and at what scope.

**EDGE CASES & gotchas:**
- **Data Factory Contributor does NOT grant Key Vault, Storage, or SQL data-plane access.** A user with only this role can *author* a linked service that references a Key Vault secret, but the pipeline will still execute using the *factory's managed identity*, not the user's own identity — so the user doesn't need (and shouldn't have) direct data-plane RBAC on those stores just to build pipelines.
- Publishing via **Git mode** requires additional permissions on the underlying repo (GitHub/Azure DevOps) *and* often a separate `Microsoft.DataFactory/factories/publish/action` — teams sometimes forget the repo-side permission and get confused when portal RBAC looks correct but publish still fails.
- **Reader** role lets someone view pipelines/monitoring but not edit or trigger — useful for stakeholders/auditors.
- A very common real-world mistake: granting **Owner** (even broader than Contributor — includes RBAC management itself) to a data engineer "just to get things working" instead of diagnosing the actual missing permission. Interviewers like probing this because it signals whether you understand least-privilege vs. "throw Owner at it."
- Custom RBAC roles can be built (JSON definition with specific `Microsoft.DataFactory/factories/*` actions) when even Data Factory Contributor is too broad — e.g., allow trigger/monitor but not delete pipelines.

---

### 3.4 Azure AD Authentication for SQL / Synapse

**WHAT:**
Instead of SQL Server's native username/password auth ("SQL authentication"), **Azure AD authentication** lets Azure SQL Database / Azure SQL Managed Instance / Synapse SQL pools authenticate callers using Azure AD identities — including a Data Factory's managed identity. In the ADF linked service, this shows up as an **Authentication type** of **System Assigned Managed Identity** or **User Assigned Managed Identity** on the Azure SQL Database / Synapse linked service, instead of **SQL Authentication**.

**WHY:**
Removes SQL passwords entirely for the most common target — your data warehouse. Passwords are static, get shared over Slack, and don't rotate automatically; Azure AD tokens are short-lived and centrally revocable (disable the identity, access is instantly gone everywhere). It also enables uniform auditing: every login shows up as the *actual* Azure AD principal (e.g., "adf-learning-dev") in SQL audit logs, rather than a shared generic SQL login that could be anyone.

**WHERE ELSE:**
Synapse dedicated/serverless SQL pools, Azure SQL Managed Instance, and even on-prem SQL Server (via Azure AD auth extended through Arc) all support the same pattern. Power BI, Azure Functions, and App Service connecting to SQL should use the identical approach.

**HOW (exact steps):**
1. **Set an Azure AD admin on the SQL server first** (one-time, per SQL logical server): Portal → your SQL server (e.g., `sql-adflearningdev`) → left menu **Settings → Microsoft Entra ID (Azure AD)** → **Set admin** → choose your own AAD user or an AAD group (recommended: a group, so admin rights survive personnel changes) → **Save**
2. **Create a contained database user mapped to ADF's managed identity** — run this in the target database (via SSMS, Azure Data Studio, or the Query Editor in-portal, connected **as the AAD admin**, not SQL auth):
   ```sql
   CREATE USER [adf-learning-dev] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [adf-learning-dev];
   ALTER ROLE db_datawriter ADD MEMBER [adf-learning-dev];
   ```
   (Use the exact **name of your Data Factory** — that's how Azure AD auth resolves the managed identity by display name inside SQL.)
3. In ADF Studio → **Manage → Linked services → + New** → search **"Azure SQL Database"** → Continue
4. **Name:** `LS_SQL_AdfLearningDev`
5. **Account selection method:** Enter manually (or select from subscription)
6. **Server name / Database name:** fill in
7. **Authentication type:** change from default **SQL Authentication** to **System Assigned Managed Identity** (or **User Assigned Managed Identity** if you want to use the UA-MI from Subtopic 1 — an extra dropdown appears to pick which one)
8. **Test connection** → **Create**

**EDGE CASES & gotchas:**
- The `CREATE USER ... FROM EXTERNAL PROVIDER` step is **per database**, not per server — if you have 5 databases on one logical server, you repeat this 5 times.
- The bracketed name in `CREATE USER [name] FROM EXTERNAL PROVIDER` must **exactly match** the Data Factory's resource name (for SA-MI) — a common gotcha is renaming the factory later and forgetting the SQL user mapping now points at a name that no longer resolves cleanly.
- If using **User-assigned** identity, the `CREATE USER` name must match the **UA-MI resource's name**, not the factory's name.
- Only an **Azure AD admin** login (not `sa` or another SQL-auth login) can run `FROM EXTERNAL PROVIDER` statements — this trips people up constantly.
- **Synapse serverless SQL pools** have some Azure AD auth nuances/limitations vs dedicated pools — check current docs per your specific pool type before assuming full parity.
- Interview question: *"managed identity SQL auth pipeline suddenly fails with login errors after a factory rename — why?"* — the contained DB user is bound by name; renaming the factory doesn't rename the DB user, and depending on how the rename was done, the identity resolution can break.

---

### 3.5 Managed Virtual Network for Data Factory

**WHAT:**
A **Managed Virtual Network (Managed VNet)** is a Microsoft-hosted, ADF-dedicated virtual network — you don't provision or manage the VNet's subnets/NSGs yourself. When enabled on an **Azure Integration Runtime**, all activities running on that IR execute *inside* this managed network, which is a prerequisite for using **Managed Private Endpoints** (Subtopic 6) to reach PaaS data stores privately.

**WHY:**
Without Managed VNet, an Azure IR's compute runs in a Microsoft-managed *multi-tenant* network shared with other customers' IRs — outbound traffic to your storage/SQL still goes over the **public endpoint** of those services (even if authenticated via managed identity, the network path is public internet/Microsoft backbone, not a private one). For workloads governed by data-residency or network-isolation compliance requirements (finance, healthcare, government), "authenticated but over a public endpoint" is not enough — the requirement is often "must never traverse a public IP path at all." Managed VNet + Managed Private Endpoints closes that gap without you having to stand up and operate your own VNet, gateway, and peering topology.

**WHERE ELSE:**
Synapse Analytics workspaces offer the identical "Managed VNet" concept for its own Spark/SQL pools. The general pattern — "let the platform host a network for you so you get isolation without operational VNet management" — also appears in Azure Machine Learning's managed VNet and Databricks' "secure cluster connectivity."

**HOW (exact steps):**
1. ADF Studio → **Manage → Integration runtimes → + New**
2. Choose **Azure, Self-Hosted** → **Continue** → select **Azure** → **Continue**
3. **Name:** `IR_ManagedVNet_AdfLearningDev`
4. Under **Virtual network configuration**, select **Enable**
   *(Note: this option only appears at IR **creation** time — you cannot retrofit Managed VNet onto your existing default `AutoResolveIntegrationRuntime`; you must create a new Azure IR with it enabled and repoint linked services at the new IR.)*
5. Leave region as **Auto Resolve** or pin to a specific region matching your data stores (pinning is required if you plan to use Managed Private Endpoints to resources in a specific region for lowest latency)
6. **Create**
7. Provisioning the managed VNet itself takes a few minutes the *first time* any Azure IR with VNet enabled is created in a factory — subsequent Managed Private Endpoints reuse the same managed VNet.
8. On existing linked services (Storage, SQL, etc.), edit them → **Connect via integration runtime** → switch from `AutoResolveIntegrationRuntime` to `IR_ManagedVNet_AdfLearningDev` so their traffic actually uses the isolated network.

**EDGE CASES & gotchas:**
- **One Managed VNet per Data Factory**, created lazily the first time you enable it on an Azure IR — you cannot have multiple separate managed VNets in one factory.
- Managed VNet is a **factory-wide, one-way decision in practice**: once resources are wired through it, unwinding back to the public multi-tenant IR means recreating linked services/pointing back to `AutoResolveIntegrationRuntime`.
- Enabling Managed VNet does **not** by itself block public traffic — you still need to either (a) route only through Managed Private Endpoints to reach targets privately, and/or (b) lock down the targets' own firewalls (Subtopic 8) to reject public traffic. Managed VNet is the *road*; Managed Private Endpoints + target firewalls are what actually *enforces* the private-only path.
- **Interactive authoring** (needed for previewing data / testing connections while building in ADF Studio) requires extra configuration/TTL on a VNet-enabled IR and can add latency the first time you open a linked service for editing — don't mistake this for a broken connection.
- Cost: Managed VNet itself doesn't add a separate SKU charge, but activities running through it can have **slightly higher startup/cold-start latency** than the plain multi-tenant IR — expect a warm-up delay per pipeline run.
- Common interview question: *"Does enabling Managed VNet automatically make my pipeline traffic private?"* — No. It only makes it *possible* to be private via Managed Private Endpoints; public network access to the target store must also be explicitly disabled to actually prevent public-path traffic.

---

### 3.6 Managed Private Endpoints

**WHAT:**
A **Managed Private Endpoint** is a private endpoint that ADF creates and hosts *inside its own Managed VNet* (Subtopic 5), connecting privately to a specific PaaS resource (Storage account, SQL server, Key Vault, etc.) via **Azure Private Link**. Traffic from ADF activities to that resource then flows over Microsoft's private backbone network with a private IP, never touching the public internet path.

**WHY:**
This is the concrete mechanism that turns "Managed VNet exists" into "my data traffic is actually private." It also solves connectivity to PaaS resources that have **public network access fully disabled** — without a private endpoint, a fully-locked-down storage account or SQL server would be *completely unreachable* from ADF, managed identity or not.

**WHERE ELSE:**
The exact same Private Link mechanism underlies private endpoints for App Service, Azure Functions, Cosmos DB, Azure Cognitive Services, and virtually every major PaaS service — "Managed Private Endpoint" is just ADF's *hosted, self-service* flavor of the general Private Link pattern (contrast with Subtopic 7, "customer-managed" private endpoints in your own VNet).

**HOW (exact steps):**
1. Prerequisite: an Azure IR with Managed VNet enabled must already exist (Subtopic 5).
2. ADF Studio → **Manage → Managed private endpoints → + New**
3. Choose the target service tile — e.g., **Azure Blob Storage** (for `stadflearningdev`) → **Continue**
4. **Azure subscription** → select → **Storage account name:** `stadflearningdev` → **Create**
5. This creates a **pending** private endpoint connection request on the storage account side.
6. **Approve it:** Portal → `stadflearningdev` → left menu **Networking → Private endpoint connections** → find the pending request from `adf-learning-dev` → select it → **Approve** → add optional description → **Yes**
   *(If the storage account and factory are in the same Azure AD tenant and you have sufficient RBAC, ADF Studio may show the connection as auto-approved — but always verify on the storage account side.)*
7. Repeat **Manage → Managed private endpoints → + New** for **Azure SQL Database** and for **Azure Key Vault**, approving each on the respective resource's **Private endpoint connections** blade.
8. Back in each relevant linked service (Storage, SQL, Key Vault), confirm **Connect via integration runtime** is set to the VNet-enabled IR — this is what routes traffic through the managed private endpoint rather than the public path.

**EDGE CASES & gotchas:**
- **Approval is a separate manual (or policy-automated) step** on the *target* resource — creating the Managed Private Endpoint request in ADF does not automatically grant connectivity until approved.
- Each Managed Private Endpoint connects to **one specific resource** (not a whole resource type) — five storage accounts need five separate Managed Private Endpoints if all five must be reached privately.
- For **Storage accounts specifically**, note there are separate "sub-resource" targets (blob, dfs/ADLS Gen2, queue, table, file) — you must select the correct sub-resource matching what your linked service actually talks to (Blob vs ADLS Gen2 endpoints are different sub-resources even on the same account).
- If the target resource's **Private endpoint connections list is full** or its network access policy restricts approvals, the request will sit **Pending** indefinitely — a classic "why is my pipeline timing out" support case that's actually just an unapproved private endpoint.
- DNS matters: once a private endpoint is approved, DNS resolution for that resource's FQDN must resolve to the **private IP**, not the public one. ADF's own Managed VNet handles this automatically via Microsoft-managed private DNS zones, but if you also access the same resource from elsewhere (e.g., a VM in your own VNet), you'd need your own Private DNS Zone linked to your VNet — a very common exam/interview trip-up.
- Cost: Private Link/Private Endpoint billing is by the hour the endpoint exists **plus** data processed through it — small in a learning context, but in production this is a real line item worth knowing about when someone asks "why did our networking bill go up."

---

### 3.7 Private Link for ADLS / SQL

**WHAT:**
This subtopic is about understanding **Private Link as the underlying Azure networking primitive** — distinct from "Managed Private Endpoint" (Subtopic 6), which is ADF's own *hosted* consumer of Private Link. You can also create a **customer-managed private endpoint**: a private endpoint object that lives in **your own VNet** (not ADF's managed one) and points at ADLS/SQL, typically used when a **Self-Hosted Integration Runtime** runs on a VM inside that VNet, or when other services in your own network (VMs, App Service with VNet integration, AKS) also need private access to the same store.

**WHY:**
Distinguishing "Managed Private Endpoint" from "customer VNet private endpoint" matters because they solve overlapping but not identical problems: Managed Private Endpoints only serve ADF's own Managed VNet-hosted IR activities. If you also have a Self-Hosted IR on a VM, or other apps needing private access to the same ADLS/SQL, you provision a **regular private endpoint in your own VNet** pointing at the same resource — both can coexist, targeting the same storage account/SQL server from two different network contexts.

**WHERE ELSE:**
This "hosted platform PE vs bring-your-own-VNet PE" duality shows up in Synapse (Managed VNet PEs) vs Databricks (VNet injection with your own private endpoints), and in Azure Machine Learning (managed VNet vs customer VNet compute).

**HOW (exact steps — customer-VNet-side private endpoint, for contrast with Subtopic 6):**
1. Prerequisite: you have (or create) your own VNet with a dedicated subnet for private endpoints, e.g., `vnet-adflearning` / subnet `snet-privateendpoints`.
2. Portal → `stadflearningdev` (or your SQL server) → **Networking → Private endpoint connections → + Private endpoint**
3. **Resource group / Region:** match your VNet's region
4. **Name:** `pe-stadflearningdev-blob`
5. **Resource type:** `Microsoft.Storage/storageAccounts` → **Resource:** `stadflearningdev` → **Target sub-resource:** `blob` (or `dfs` for ADLS Gen2 hierarchical namespace access)
6. **Networking** tab → **Virtual network:** `vnet-adflearning` → **Subnet:** `snet-privateendpoints`
7. **DNS** tab → leave **Integrate with private DNS zone: Yes** so Azure auto-creates/links `privatelink.blob.core.windows.net` (or the matching zone) to your VNet
8. **Review + create** → **Create** (this one **self-approves** immediately since you own both sides, unlike the manual approval in Subtopic 6 across resource boundaries)

**EDGE CASES & gotchas:**
- A Managed Private Endpoint (Subtopic 6) and a customer-VNet private endpoint (this subtopic) are **billed and approved separately** even when pointing at the exact same target resource — don't assume creating one satisfies the other.
- Forgetting the **Private DNS Zone** integration on a customer-VNet private endpoint is the single most common cause of "the private endpoint exists but my VM still resolves the public IP" — always verify with `nslookup <resource>.blob.core.windows.net` from inside the VNet; it should return a `10.x.x.x`/`172.x.x.x`/`192.168.x.x` private address.
- Interview-favorite distinction to be able to state clearly: *"Managed Private Endpoint = ADF-hosted, lives inside ADF's Managed VNet, only serves ADF's own Azure IR activities. Private Endpoint (plain) = lives in a VNet you own, serves any resource in that VNet (VMs, Self-Hosted IR, App Service, etc.)."*

---

### 3.8 Firewall & Network Rules for Connected Stores

**WHAT:**
Independent of any private endpoint, most Azure PaaS data stores (Storage, SQL, Key Vault) have their own **network access control** settings: **Public network access** (Enabled for all networks / Disabled / Enabled from selected virtual networks and IP addresses), **firewall IP allow-rules**, **VNet service endpoint rules**, and a **"Allow trusted Microsoft services" / "Allow Azure services on the trusted services list"** toggle.

**WHY:**
Private endpoints control *how* traffic can reach a resource privately — but they don't, by themselves, stop the resource from *also* accepting public traffic unless you separately restrict its firewall. A resource with a private endpoint approved **and** "Public network access: Enabled for all networks" left on is still fully reachable from the open internet by anyone with credentials — the private path is additive, not exclusive, unless you explicitly disable public access.

**WHERE ELSE:**
Every PaaS data service in Azure (Cosmos DB, Azure Cache for Redis, Azure Database for PostgreSQL/MySQL, Synapse, Event Hubs) has an equivalent firewall/network-rules blade following this same "allow all / selected networks / disabled" pattern — knowing this pattern once means recognizing it everywhere.

**HOW (exact steps):**

*Storage account firewall:*
1. Portal → `stadflearningdev` → **Networking** (or **Security + networking → Networking**) → **Firewalls and virtual networks** tab
2. Set **Public network access** to **Enabled from selected virtual networks and IP addresses**
3. Under **Virtual networks**, if you have a customer VNet with a service endpoint, add it (**+ Add existing virtual network**); this is a *different, older* mechanism than private endpoints (VNet Service Endpoints extend the VNet's identity to the resource's firewall, still using a public IP path but restricted to that VNet's traffic) — for I8 you can leave this section empty since you're using true private endpoints instead.
4. Under **Firewall**, optionally add your current workstation's public IP so you (as a human, outside any VNet) can still browse/test in the portal.
5. Toggle **Exception: Allow Azure services on the trusted services list to access this storage account** to **On** if other first-party Azure services (not going through a private endpoint) need access — read the exact scope of "trusted services" before relying on it; it's narrower than "any Azure resource."
6. **Save**

*SQL server firewall:*
1. Portal → your SQL logical server → **Networking**
2. **Public network access:** Disabled (once your private endpoint from Subtopic 6/7 is confirmed working) or **Selected networks**
3. Under **Firewall rules**, toggle **Allow Azure services and resources to access this server** — ⚠️ this is a broad "any Azure tenant's resource" allow, not scoped to just your factory; production teams typically turn this **off** and rely on private endpoints instead.
4. Add specific client IP rules only if you need direct SSMS/Azure Data Studio access from a known public IP.

**EDGE CASES & gotchas:**
- **Order of operations matters**: disable public network access on a target **before** confirming the private endpoint fully works, and you'll lock yourself out of testing via the portal Query Editor or Test Connection using AutoResolveIntegrationRuntime. Sequence: (1) create Managed VNet IR, (2) create + approve Managed Private Endpoint, (3) verify a pipeline works over the VNet IR, (4) *then* disable public access.
- "Allow Azure services and resources to access this server/storage" sounds scoped but is **not scoped to your subscription or tenant** — it means *any* Azure customer's resource, anywhere, could theoretically reach the firewall layer (still requires valid credentials to actually authenticate, but it removes the network barrier). Security reviewers flag this toggle constantly.
- VNet Service Endpoints vs Private Endpoints are commonly confused: Service Endpoints keep the resource's public IP but restrict *which VNets'* traffic is allowed to reach it; Private Endpoints give the resource a *private IP inside your VNet* entirely. Private Endpoints are the stronger, currently-recommended control.
- Locking down a Key Vault's network access can accidentally **block the Azure Portal itself** from letting you manage secrets via the UI unless you also allow your own IP or enable the **"Allow trusted Microsoft services to bypass this firewall"** exception (Key Vault has its own version of this toggle, separate from Storage's).

---

### 3.9 Secrets Rotation Considerations

**WHAT:**
Planning for how a secret stored in Key Vault (SQL password, API key, etc.) gets **replaced with a new value periodically** — either manually, on a schedule, or automatically — without breaking running pipelines.

**WHY:**
Static secrets that never rotate are a standing security liability: the longer a credential lives unchanged, the larger the window an attacker (or a departed employee, or a leaked log) has to exploit it. Compliance frameworks (PCI-DSS, SOC 2, many internal InfoSec policies) commonly *mandate* rotation intervals (e.g., 90 days) for any non-managed-identity credential. Since ADF's Key Vault referencing (Subtopic 2) fetches the **latest version** of a secret at runtime by default, rotation can be nearly zero-downtime *if designed correctly* — but only if nobody pinned a specific secret version anywhere.

**WHERE ELSE:**
Identical rotation planning applies to API keys used in Databricks secret scopes, Azure Function app settings backed by Key Vault references, and any CI/CD pipeline secret. The "never pin a version, always resolve latest" principle is universal secret-management hygiene.

**HOW (exact steps / practices to configure):**
1. **Set an expiration date on the secret** so it's visibly flagged as due for rotation: `kv-adflearningdev` → **Secrets** → `sql-admin-password` → **New Version** (when rotating) → set **Set expiration date** to a specific future date.
2. **Enable Key Vault diagnostic logging** so you can audit every read/write: `kv-adflearningdev` → **Monitoring → Diagnostic settings → + Add diagnostic setting** → check **AuditEvent** → send to a Log Analytics workspace (skip this in a pure learning sandbox if you don't have a workspace yet — just know it's the production practice).
3. **Configure an Event Grid subscription for "Secret Near Expiry"** so an automation (Logic App / Function) can rotate the secret automatically before it expires: `kv-adflearningdev` → **Events** → **+ Event Subscription** → **Event type:** `Secret Near Expiry` → point at a webhook/Function/Logic App that generates a new password (or rotates a SQL login's password) and writes a **new version** of the secret.
4. In ADF, **always leave "Secret version" blank** on the Key Vault reference (already done in Subtopic 2) — this is the single configuration choice that makes rotation transparent to pipelines; the next pipeline run after rotation simply picks up the new version automatically.
5. Practice a manual rotation now: create a **New Version** of `sql-admin-password` with a different dummy value, then re-run a pipeline that references it and confirm (via activity output / linked service test) that it picked up the new value without you touching the linked service.

**EDGE CASES & gotchas:**
- If a pipeline is **actively mid-run** when a secret rotates, most connectors will use whatever token/connection was already established for that run — rotation is safe *between* runs, but rotating a credential that a very long-running activity is actively using can still cause an in-flight failure depending on the connector's re-auth behavior. Plan rotations during low-traffic windows for very long pipelines.
- Managed identity effectively **sidesteps this whole subtopic** for services that support it (Storage, SQL via AAD auth) — there is no static secret to rotate at all. This is one of the strongest arguments for preferring managed identity over Key Vault + password wherever a connector supports it; rotation-by-design isn't just "well managed," it's "not needed."
- Rotating the **Key Vault linked service's own credential is a non-issue** since it, too, uses ADF's managed identity to reach the vault — there's no vault-access secret to rotate.
- A common production incident: someone pins a **specific secret version** in a linked service "just to be safe" during testing, forgets to remove the pin, and then rotation silently does nothing for that linked service while every other pipeline correctly picks up the new value — a confusing, hard-to-spot inconsistency. Always search your factory's exported ARM templates for `secretVersion` fields before rotating in production.

---

### 3.10 Data Exfiltration Protection (Approved Public Endpoints)

**WHAT:**
A set of controls that prevent a *compromised or malicious pipeline* from copying your organization's data **out** to an attacker-controlled destination — even if that destination is a legitimate-looking public Azure endpoint (someone else's storage account, a personal Key Vault, etc.). The core mechanism in ADF is: once your Azure Integration Runtime is configured with a Managed VNet and **"Allow public network access from data factory" is disabled**, that IR can *only* reach destinations you've explicitly approved via Managed Private Endpoints (Subtopic 6) — any attempt to create a linked service pointing at an un-approved public endpoint is blocked outright.

**WHY:**
Managed identity and network isolation so far have protected *inbound* trust (who can reach your data) — data exfiltration protection is about *outbound* trust: preventing your own trusted, authenticated pipeline compute from being used (by an insider threat, a supply-chain-compromised custom activity, or a misconfigured pipeline) to copy sensitive data to an external destination. This is a distinct, commonly-overlooked threat model from "is my storage account locked down" — it's "can my Data Factory's own compute be used against me."

**WHERE ELSE:**
The identical concept ("deny all egress except explicitly approved destinations") is the foundation of **NSG deny-by-default + allow-list** rules on VNets generally, **egress firewall allow-listing** in AKS/Databricks clusters, and DLP (Data Loss Prevention) policies in Microsoft Purview / Microsoft 365. "Default-deny outbound, explicit-allow only" is a foundational zero-trust networking principle far beyond ADF.

**HOW (exact steps):**
1. Prerequisite: Managed VNet + at least one approved Managed Private Endpoint already configured (Subtopics 5–6).
2. ADF Studio → **Manage → Integration runtimes** → select your VNet-enabled IR (`IR_ManagedVNet_AdfLearningDev`) → **Edit**
3. Find **"Allow public network access from data factory"** (or similarly labeled network isolation toggle within the IR's virtual network configuration) → set to **Disabled**
4. **Save/Apply**
5. Test the control: attempt to create a *new* linked service pointing at some public endpoint you have **not** approved a Managed Private Endpoint for (e.g., a different, unrelated storage account) while using this IR → confirm the connection fails / is blocked, proving that only your approved destinations (Storage `stadflearningdev`, SQL, Key Vault) are reachable.
6. Separately, at the **Data Factory resource level itself** (not just the IR), you can also restrict **inbound** management-plane access: Portal → `adf-learning-dev` → **Networking** → **Public network access:** Disabled, requiring a private endpoint to `adf-learning-dev` itself for anyone authoring pipelines — this is a stronger, org-wide control usually reserved for production factories, not a dev/learning factory, since it would also block your current ADF Studio browser access unless you're on a VPN/ExpressRoute into that VNet.

**EDGE CASES & gotchas:**
- Disabling public network access on the IR is an **all-or-nothing switch for that IR** — every linked service using it must already have an approved path (Managed Private Endpoint or same-VNet resource); flipping it on prematurely breaks every pipeline still pointed at public endpoints.
- This control does **not** protect against exfiltration via legitimate, *already-approved* destinations misused maliciously (e.g., someone with pipeline-author rights copying sensitive data to a folder in the *same* approved storage account that a different, less-trusted team can read) — that's a data-governance/RBAC-within-the-target problem, not something network isolation alone solves.
- Enabling this at the **Data Factory resource level** (step 6) is a much bigger decision than at the IR level — it affects every human trying to author pipelines via ADF Studio in a browser, and typically requires those humans to be on a private network path themselves (VPN/ExpressRoute/Azure Bastion) — don't casually enable this on a factory you still actively develop in from home Wi-Fi.
- Interview question: *"You've locked down Managed VNet egress to only approved endpoints — is your data 100% safe from exfiltration now?"* — correct answer: *No* — it stops network-level exfiltration to unapproved destinations, but a privileged pipeline author could still misuse an *approved* destination, or exfiltrate via non-network channels (e.g., writing sensitive values into activity output logs that get exported). Defense in depth (RBAC + logging + DLP + network isolation together) is the real answer, not any single control.

---

## 4. Mastery Check

### 4.1 Recap — subtopics covered in this module

1. ✅ System-assigned vs user-assigned managed identity
2. ✅ Key Vault linked service & secret referencing
3. ✅ RBAC roles for Data Factory (Contributor, Data Factory Contributor)
4. ✅ Azure AD authentication for SQL/Synapse
5. ✅ Managed Virtual Network for Data Factory
6. ✅ Managed Private Endpoints
7. ✅ Private Link for ADLS/SQL
8. ✅ Firewall & network rules for connected stores
9. ✅ Secrets rotation considerations
10. ✅ Data exfiltration protection (approved public endpoints)

All 10 subtopics from your roadmap for I8 are covered above — nothing was silently dropped.

### 4.2 Practice Target — the artifact to build

Build one mini-project pipeline, `PL_I8_SecurityShowcase`, that:
- Copies `customers_small.csv` from `stadflearningdev` (ADLS Gen2, accessed via **managed identity**, no stored key) into a table in your Azure SQL DB (accessed via **Azure AD / managed identity auth**, no SQL password stored in the linked service)
- Routes through an Azure Integration Runtime with **Managed VNet enabled**
- Reaches both stores exclusively via **Managed Private Endpoints**
- Has **public network access disabled** on both the storage account and SQL server
- References at least one secret (pick anything you like — e.g., a notification webhook URL) via the **Key Vault linked service**, with **no pinned secret version**

Then document, in your module README, which of the 15 scenario questions below your build actually demonstrates, and which you can only answer conceptually (not every scenario needs a literal build — some are "explain what you'd do").

### 4.3 15 Unseen Scenario-Based Practice Questions

*(No answers shown — self-check against the subtopics above.)*

1. Your Data Factory was redeployed via a Terraform pipeline last night, and this morning every pipeline using Key Vault secret referencing fails. What's the most likely root cause, and how would you fix it going forward?
2. A teammate wants to give a new hire the ability to author and publish pipelines, but not the ability to delete the storage account or SQL server in the resource group. Which built-in role do you assign, and at what scope?
3. You need one identity that survives factory recreation and can be shared across three separate Data Factories (dev, test, prod) for a shared downstream API key. Which identity type, and why?
4. A SQL connector in a legacy on-prem system only supports username/password — no Azure AD auth available. What's your recommended secure-credential pattern?
5. Your storage account has a Managed Private Endpoint approved and working, but a security scan flags it as "still publicly accessible." What did you likely forget to configure?
6. Explain the difference between a Managed Private Endpoint and a "regular" (customer-VNet) private endpoint, and give one scenario where you'd need both simultaneously.
7. You enabled Managed VNet on a new Azure IR but pipelines are still routing over the public internet path to your storage account. What step is missing?
8. A compliance auditor asks: "How do you rotate the SQL Database password without pipeline downtime?" Walk through your answer.
9. Your organization requires that Data Factory's own compute can never be used to copy data to any destination outside an approved list, even by an authorized pipeline author. Which specific control addresses this, and at what layer (IR vs factory resource) would you typically apply it?
10. You granted "Data Factory Contributor" to a data engineer, but they report they still can't get a linked service to connect to Key Vault when testing in ADF Studio. What's the likely missing piece?
11. A new SQL Managed Instance needs to be reached from ADF's Managed VNet using a private endpoint, but there's also a Self-Hosted IR on a VM in your own VNet that needs to reach the same instance. How many private endpoints do you need, and why?
12. What's the practical difference between "VNet Service Endpoints" and "Private Endpoints" for a storage account firewall, and which is currently the stronger recommended control?
13. You disabled public network access on your Data Factory resource itself (not just the IR). What operational consequence should you expect for developers authoring pipelines from home?
14. Someone pinned a specific secret version in a linked service six months ago "just for testing." The secret was rotated last week per policy. What's likely to happen to that specific linked service, and how would you detect this class of problem across a whole factory?
15. An interviewer asks you to justify, in one sentence each, why you'd prefer managed identity over Key Vault-stored credentials wherever possible, and why Key Vault still matters even in a managed-identity-first environment. What do you say?

### 4.4 "You are ready for the next module if…" checklist

- [ ] You can explain, without notes, the difference between SA-MI and UA-MI and state a concrete production reason to choose UA-MI.
- [ ] You have successfully replaced at least one linked service's stored password with a Key Vault secret reference, with no pinned version.
- [ ] You have successfully replaced at least one linked service's SQL authentication with Azure AD / managed identity authentication, including having run the `CREATE USER ... FROM EXTERNAL PROVIDER` statement yourself.
- [ ] You can state the exact sequencing risk of disabling public network access before verifying a private path works, and why order matters.
- [ ] You can distinguish, out loud, "Managed Private Endpoint" from "customer-VNet Private Endpoint" from "VNet Service Endpoint" — three different things people conflate.
- [ ] You can answer, without guessing, whether network isolation alone protects against data exfiltration by an authorized insider (it does not — you should be able to explain why).
- [ ] Your `PL_I8_SecurityShowcase` pipeline runs successfully end-to-end using only managed identity + Key Vault + Managed VNet + Managed Private Endpoints, with public access disabled on both target stores.

If any box is unchecked, revisit that subtopic before moving to **I9** on your roadmap.

---

## 5. Git / GitHub Workflow — END

**Export from ADF Studio:**
1. **Manage → ARM Template → Export ARM Template** → download the zip → extract `arm_template.json` and `arm_template_parameters.json`
2. Save into `modules/I8-security/arm-templates/`
3. If you're using **Git mode** publish instead of manual export, just ensure your ADF Studio Git configuration is pointed at the `feature/I8-security` branch and use **Publish** from the UI, which commits `factory/*.json`, `pipeline/*.json`, `linkedService/*.json`, `dataset/*.json`, and `integrationRuntime/*.json` directly into your repo's `adf_publish`-adjacent branch structure.
4. Take screenshots of: the Managed VNet IR configuration screen, the approved Managed Private Endpoint connections list (on both the storage account and SQL server sides), and the Key Vault RBAC role assignment — save into `modules/I8-security/screenshots/`.
5. Write/update `modules/I8-security/README.md` summarizing what was built, referencing the Mastery Check recap above.

```bash
git add modules/I8-security/
git commit -m "I8: managed identity, Key Vault referencing, Managed VNet + private endpoints, AAD SQL auth"
git push origin feature/I8-security
```

**PR / merge steps:**
```bash
# open a PR from feature/I8-security into main via GitHub UI or CLI:
gh pr create --base main --head feature/I8-security \
  --title "I8: Security - Managed Identity, Key Vault & Networking" \
  --body "Implements PL_I8_SecurityShowcase per module I8 practice target. See modules/I8-security/README.md."
```
Review the diff yourself, confirm no plaintext secrets were accidentally committed (search the diff for `password`, `connectionString`, `accountKey` literal values before merging), then merge via **Squash and merge** into `main`, and delete the feature branch.

---

## 6. Cleanup / Pause Steps (Cost Control)

Run these **every time you stop working** on this module, not just at the very end:

| Resource | Action | Command / Steps |
|---|---|---|
| Azure SQL Database (if newly created for this module and not Serverless auto-pause) | **Pause** (Serverless) or scale down | Portal → SQL DB → toolbar **Pause**, or `az sql db update --auto-pause-delay 60` to ensure auto-pause is on |
| Azure Key Vault | Leave running — negligible idle cost | No action needed |
| Managed VNet / Managed Private Endpoints | Leave configured — no separate idle charge beyond the small Private Link hourly + data-processed fee while pipelines aren't running | No action needed, but review before extended idle periods in a paid subscription |
| Storage account test data | Optional — delete the `I8-security` folder if you want a clean slate for future re-runs | `az storage blob delete-batch --account-name stadflearningdev --source raw --pattern "I8-security/*"` |
| Test SQL table/data | Drop the practice table if you don't need it for I9 | `DROP TABLE dbo.CustomersSmall;` (only if not needed downstream) |
| Any temporary AAD test users/groups created for RBAC practice | Remove if truly throwaway | Portal → Microsoft Entra ID → Users/Groups → delete test accounts |

⚠️ Double-check the SQL Database specifically — this is the one resource in this module that bills continuously if left running on a non-serverless tier. Everything else (managed identity, RBAC, Key Vault, Managed VNet, private endpoints) has no meaningful idle cost and is safe to leave configured between sessions.

---

*End of Module I8. Paste back: "Continue with I9" when ready, or ask me to confirm the I9 subtopic list from your roadmap before we start.*
