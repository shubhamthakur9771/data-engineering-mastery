# Module A2 — Linked Services, Integration Runtime & Datasets
## Part 3 of 3 (FINAL)

**Part 3 covers subtopics 11–15:** Key Vault-backed secrets in linked services, Self-hosted IR installation & registration, IR sharing across factories, Dataset concept & schema, Parameterized datasets — then closes out the full Module A2 Mastery Check.

---

## 0. Before You Start Part 3

### 0.1 Git branch check

Still the same branch as Parts 1–2:

```bash
git branch --show-current
# should print: feature/A2-linked-services-ir-datasets
```

If you closed your terminal or switched branches:

```bash
git checkout feature/A2-linked-services-ir-datasets
```

No new branch for Part 3 — it's the final part of the same module, same eventual single PR into `main` covering all 15 subtopics.

### 0.2 New Azure resources required for Part 3

| Resource | Needed for | Cost note | When to create |
|---|---|---|---|
| Azure Key Vault, `kv-adf-learning-dev`, **Standard tier** | Subtopic 11 | ⚠️ **Billable, but trivially so.** Standard tier Key Vault has no monthly base fee — you pay per **operation** (secret get/set/list), priced per 10,000 operations at a fraction of a cent. A learning module's worth of secret reads/writes (tens of operations) costs effectively $0.00 in any realistic sense, but it is technically a metered resource, not a flat free-tier item like storage. | Now — needed before Subtopic 11 |
| A Windows/Linux VM (or your own laptop) to install the Self-hosted Integration Runtime | Subtopic 12 | ✅ **Free** if you use your own laptop (recommended — this is what most learners do). If you instead spin up an Azure VM purely to host the IR, that VM's compute is billable per hour it runs and is **not required** for this module — we default to "install on your own machine." | Now, no Azure resource needed if using your own machine |
| None for subtopics 13–15 | — | IR sharing, dataset concept, and parameterized datasets are configuration on top of resources you already have | N/A |

**Cost control rule carried over from Parts 1–2:** Key Vault's per-operation cost is real but negligible at this scale — I'll still flag it explicitly per the rule, but you do not need to "pause" a Key Vault the way you pause SQL DB compute; there's no idle charge to avoid. The one thing to actually clean up at the end of Part 3 is the Self-hosted IR node if you don't want it running as a background service on your machine indefinitely (steps included at the end).

### 0.3 Dataset for Part 3

No new dataset needed for subtopics 11–13 (Key Vault and IR topics are connection/infrastructure mechanics, not data shape). Subtopics 14–15 (Dataset concept & Parameterized datasets) reuse `raw/A2/employees.csv` in `stadflearningdev` from Part 1, plus we'll add one more tiny file to demonstrate parameterization meaningfully:

**New file for Subtopic 15 — `raw/A2/departments.csv`** (same shape as `employees.csv`, different content, so a single parameterized dataset can point at either):

```csv
dept_id,dept_name,location
101,Engineering,Hyderabad
102,Finance,Mumbai
103,Sales,Bengaluru
```

Save this as `departments.csv` and upload it into `raw/A2/` in `stadflearningdev` alongside `employees.csv` (same container/path pattern as Part 1: Storage Browser → `raw` container → `A2` folder → Upload).

---

## Subtopic 11 — Key Vault-Backed Secrets in Linked Services

### 1. WHAT we are doing
Creating an **Azure Key Vault** and reconfiguring a Linked Service (the ADLS Gen2 one from Part 1, using Account Key auth) so that instead of the key living inside the Linked Service's own JSON definition, the Linked Service **references a secret stored in Key Vault** — ADF fetches the secret at runtime rather than having it baked into the pipeline's configuration or exported ARM template.

### 2. WHY we are doing it
This closes the exact gap flagged repeatedly across Parts 1–2: a credential typed directly into a Linked Service form is stored in that Linked Service's JSON, which means it's stored in your **Git repo** the moment you publish via Git-mode, and in your **ARM template export** the moment you export one — plaintext, in version control, forever (or until someone scrubs history, which is its own painful exercise). Key Vault breaks this by making the Linked Service JSON contain only a **pointer** ("go ask this Key Vault for the secret named X") rather than the secret itself. Rotating the underlying key/password becomes a **one-place change** — update the secret in Key Vault, every Linked Service referencing it picks up the new value on its next run, zero pipeline redeployment, zero hunting through dozens of Linked Services. This is considered a non-negotiable production practice, not a nice-to-have — most enterprise Azure governance policies (Azure Policy definitions) actively **block** publishing a Linked Service with an inline secret in regulated environments.

### 3. WHERE ELSE it applies
- Azure Key Vault is a **shared secret store for the whole platform**, not ADF-specific — App Service, Functions, AKS, and Azure DevOps pipelines all pull secrets/certificates/connection strings from the same vault pattern.
- The equivalent in AWS is **Secrets Manager** (or Parameter Store's SecureString tier); in GCP it's **Secret Manager**. "Never let application config hold a raw secret — have it hold a reference to a vault instead" is a universal cloud pattern, not an Azure quirk.
- You'll see this same vault referenced again the moment you reach Databricks (mounting ADLS via a Key-Vault-backed secret scope) and Synapse (linked services there use an identical Key Vault reference pattern) later in your roadmap.

### 4. HOW to build it step by step

**Step 1 — provision the Key Vault:**
1. Portal → **Create a resource** → search "**Key Vault**" → Create.
2. Resource group: `rg-adf-learning`. Key vault name: `kv-adf-learning-dev` (must be globally unique — append initials/digits if taken).
3. Region: same region as `adf-learning-dev` and `stadflearningdev`, to avoid cross-region latency and egress.
4. Pricing tier: **Standard**.
5. **Access configuration tab**: choose **Azure role-based access control (RBAC)** (the modern, recommended permission model — the older "Vault access policy" model still exists but RBAC is what current Microsoft guidance defaults to).
6. Review + create.

**Step 2 — grant yourself permission to add secrets (RBAC vaults deny everyone by default, including the vault's own creator):**
1. Portal → `kv-adf-learning-dev` → **Access control (IAM)** → **+ Add** → **Add role assignment**.
2. Role: **Key Vault Secrets Officer** (lets you create/read/manage secrets; avoid the broader **Key Vault Administrator** role unless you specifically need to manage access policies too).
3. Assign access to: **User, group, or service principal** → select your own signed-in account.
4. Review + assign. (Same propagation-delay caveat as every IAM step in this module — wait a minute or two before testing if it doesn't work instantly.)

**Step 3 — add the storage account key as a secret:**
1. Get the key: Portal → `stadflearningdev` → **Access keys** → copy **key1**.
2. Portal → `kv-adf-learning-dev` → **Objects** → **Secrets** → **+ Generate/Import**.
3. Name: `stadflearningdev-key1` (descriptive, no spaces — Key Vault secret names allow only alphanumerics and hyphens).
4. Value: paste the storage key.
5. Leave activation/expiration dates blank for now (in production, setting an **expiration date** on the secret plus an alert is a common practice — flagged as an edge case below). Create.

**Step 4 — grant ADF's Managed Identity permission to *read* this secret (not the same as your own permission from Step 2):**
1. Portal → `kv-adf-learning-dev` → **Access control (IAM)** → **+ Add** → **Add role assignment**.
2. Role: **Key Vault Secrets User** (read-only — the correct least-privilege role for a consumer like ADF; do not grant Secrets Officer here).
3. Assign access to: **Managed identity** → **+ Select members** → type **Data Factory (V2)** → select `adf-learning-dev`.
4. Review + assign.

**Step 5 — create an ADF Linked Service pointing at the Key Vault itself (a Linked Service to the vault is a prerequisite before any other Linked Service can reference secrets from it):**
1. ADF Studio → Manage → Linked services → **+ New** → search "**Azure Key Vault**" → Continue.
2. Name: `LS_KeyVault_kvadflearningdev`.
3. Azure subscription → select subscription → **Key vault name**: `kv-adf-learning-dev` (dropdown, auto-fills the vault URI).
4. Test connection → Create.

**Step 6 — reconfigure the ADLS Gen2 Linked Service to pull its key from the vault instead of holding it inline:**
1. Manage → Linked services → open `LS_ADLS_stadflearningdev` (the Account Key version from Part 1).
2. **Authentication method**: still **Account key**, but change **Account key** sub-field from "Enter manually" to **Azure Key Vault**.
3. **AKV linked service**: select `LS_KeyVault_kvadflearningdev`.
4. **Secret name**: `stadflearningdev-key1`.
5. Leave **Secret version** blank to always use the latest version (explained in edge cases below).
6. Test connection → Save. Notice the Linked Service JSON (View in code editor, top-right `{ }` icon) now shows a `AzureKeyVaultSecretReference` object instead of the raw key — this is the artifact that's actually safe to commit to Git.

### 5. EDGE CASES & gotchas
- **A Key-Vault-referencing Linked Service still needs its own identity to authenticate to the vault** — this is the recursive part that confuses beginners: "if secrets live in the vault to avoid storing credentials, how does ADF authenticate *to the vault itself* without a credential?" Answer: the `LS_KeyVault_...` Linked Service authenticates using ADF's system-assigned Managed Identity by default (no separate secret needed) — this is exactly why Subtopic 10 (Managed Identity) was taught immediately before this one; Key Vault integration is the payoff of understanding Managed Identity, not an unrelated topic.
- **Leaving "Secret version" blank vs. pinning a specific version** is a real production trade-off, not a minor detail: blank means "always fetch whatever is currently the latest version" (convenient — rotate the secret in the vault and every pipeline picks it up automatically on next run) versus pinning an exact version GUID (safer against an *unexpected* bad rotation breaking pipelines silently, but means you must manually update the Linked Service to adopt a new version — defeating much of the "rotate in one place" benefit). Most teams leave it blank and rely on testing before rotating production secrets.
- **RBAC propagation + a second, distinct kind of permission confusion**: people who succeed at Step 2 (their own access) sometimes forget Step 4 (ADF's Managed Identity access) is a *separate* grant to a *separate* identity — "I can see the secret in the Portal" does not mean "ADF's Linked Service can read the secret," because your own login and ADF's Managed Identity are two different security principals.
- **Secret expiration dates**: production Key Vault secrets commonly have an expiration date set specifically so Azure Monitor/Key Vault alerting can warn the team days before a credential goes stale — an un-alerted silent expiry is one of the most common real-world causes of a 2am pipeline failure page. We skipped setting one here for simplicity, but know it's standard practice.
- **Interview question**: "Where does the actual secret value live once you've configured Key Vault-backed authentication, and what exactly gets committed to source control?" — Strong answer: the secret value lives only inside Key Vault; the Linked Service JSON (and therefore whatever gets committed to Git via ADF's Git-mode publish, and whatever appears in an exported ARM template) contains only the vault's URI and the secret's *name* — a reference, never the value itself. Being able to say precisely what crosses the "safe to commit" boundary is a strong signal.

---

## Subtopic 12 — Self-Hosted Integration Runtime (IR) Installation & Registration

### 1. WHAT we are doing
Installing the **Self-hosted Integration Runtime (SHIR)** — a small Microsoft-provided Windows service/agent — on a machine you control (your laptop, for this module), and registering it with `adf-learning-dev` so ADF can use that machine as a bridge to reach data that **Azure's own network cannot reach directly**: on-premises file shares, an on-prem SQL Server behind a corporate firewall, or any data store not exposed to the public internet.

### 2. WHY we are doing it
Every Linked Service you've built so far (subtopics 2–7, Part 1–2) used the **Azure Integration Runtime (AutoResolveIntegrationRuntime)** — a fully-managed, serverless compute layer Microsoft runs for you inside Azure's network, with zero installation. That works perfectly for cloud-to-cloud connections (ADLS, Blob, Azure SQL, Synapse, Databricks — all reachable from Azure's network). It **cannot** reach anything sitting inside a private on-prem network with no public endpoint, because Azure's managed compute has no network path in. The Self-hosted IR solves this by being **software installed inside that private network** (or with a network path into it), acting as ADF's outbound agent: it makes an *outbound* connection from inside the private network out to the Azure ADF service (no inbound firewall rule needs to be opened on the corporate side — a major reason this pattern is broadly accepted by corporate network/security teams), and then executes the actual data movement locally, shipping only the resulting data (not raw credentials) back through that channel.

### 3. WHERE ELSE it applies
- This exact "install a small outbound-only agent inside a private network to bridge it to a cloud control plane" pattern reappears constantly: **Azure Arc** (bringing on-prem/multi-cloud servers under Azure management), **Azure Migrate** appliances, **on-premises data gateways for Power BI/Power Automate/Logic Apps** (literally a sibling product built on similar plumbing), and AWS's **Systems Manager (SSM) Agent** or **Storage Gateway** serve the same architectural purpose in their respective ecosystems.
- Any time you hear "hybrid cloud connectivity" or "on-prem to cloud data integration" in an interview or job description, this is the concrete mechanism being referred to.

### 4. HOW to build it step by step

**Step 1 — create the Self-hosted IR object inside ADF (register the *intent* before installing software):**
1. ADF Studio → Manage → **Integration runtimes** → **+ New**.
2. Choose **Azure, Self-Hosted** → **Self-Hosted**.
3. Name: `IR_SelfHosted_A2_local` (per your `IR_` naming pattern).
4. Create.
5. You'll land on a screen showing **two authentication keys** (Key1 and Key2) and a **manual setup** section with a download link for the Integration Runtime installer — copy **Key1** now, you'll need it in Step 3.

**Step 2 — download and install the IR agent on your machine:**
1. Click the **"Click here to download and install Integration Runtime"** link on that same screen (or go directly to the Microsoft Download Center and search "Microsoft Integration Runtime").
2. Run the downloaded `.msi` installer (Windows only — the Self-hosted IR agent is Windows-only; if you're on Mac/Linux, you'd install it inside a Windows VM, which is a real limitation worth knowing).
3. Accept the license, install with default options.

**Step 3 — register the installed agent using the key from Step 1:**
1. After install, the **Microsoft Integration Runtime Configuration Manager** app opens automatically (or launch it from the Start menu).
2. Paste **Key1** into the registration box → **Register**.
3. Wait for it to confirm connectivity and node registration — this can take a minute as it establishes the outbound channel to Azure.
4. Back in ADF Studio → Manage → Integration runtimes, refresh — `IR_SelfHosted_A2_local` should now show status **Running**, with your machine listed as a registered **node**.

**Step 4 — (demonstration only — no real on-prem source in this learning setup) confirm the IR can be selected in a Linked Service:**
1. Manage → Linked services → open (or start creating) a File System-type Linked Service ("**File System**" connector, which is specifically for on-prem/local file paths).
2. Under **Connect via integration runtime**, the dropdown now includes `IR_SelfHosted_A2_local` alongside `AutoResolveIntegrationRuntime` — select it.
3. You don't need to complete or save this Linked Service for real (there's no genuine on-prem source to point at in this learning environment) — the goal of this step is purely to see the Self-hosted IR appear as a selectable compute option, confirming registration worked end-to-end. Cancel out without saving if you don't want a half-configured Linked Service left behind.

### 5. EDGE CASES & gotchas
- **The Self-hosted IR is a real, standing process on your machine** — unlike every other resource in this module, it isn't "in Azure" at all; it's software running locally that will keep running (and periodically phoning home to Azure) until you stop it. This is why the Part 3 cleanup section below includes explicit steps to stop/uninstall it, distinct from the usual "pause the Azure resource" cleanup pattern.
- **High availability in production**: a single Self-hosted IR node is a single point of failure — if that machine reboots, loses network, or has Windows Update kick it offline mid-pipeline-run, every pipeline depending on it fails. Production setups register **multiple nodes** (2–4 machines) against the **same** Self-hosted IR object for automatic failover and load-balanced throughput — worth knowing exists even though this module uses one node.
- **Version drift**: the IR agent auto-updates by default, but some regulated environments disable auto-update and manually control IR version upgrades on a schedule — an out-of-date IR version is a real, surprisingly common cause of mysterious connector failures ("this worked last month") that an experienced engineer checks early.
- **Outbound-only, but not port-free**: despite needing no *inbound* firewall rule, the Self-hosted IR still requires specific **outbound** ports/domains (HTTPS 443 to `*.frontend.clouddatahub.net` and related Microsoft endpoints) to be allowed through the corporate firewall/proxy — in real enterprise environments, getting this whitelisted by a network security team is often the single slowest step in setting up hybrid connectivity, not the software install itself.
- **Interview question**: "Why does the Self-hosted IR only need outbound connectivity, and why does that matter to a security team?" — Strong answer: the IR agent initiates the connection *from* the private network *to* Azure (like a browser visiting a website), so no inbound port needs to be opened on the corporate firewall — inbound rules are the higher-risk attack surface security teams are most reluctant to open, so an outbound-only design is what makes hybrid ADF connectivity broadly acceptable to enterprise network security policy in the first place.

---

## Subtopic 13 — Integration Runtime Sharing Across Factories

### 1. WHAT we are doing
Configuring a Self-hosted IR that's already registered in one Data Factory (the "host" factory — `adf-learning-dev`, where the physical node lives) to be **shared and linked into a second Data Factory** (a "linked" factory) via an IR Linked Type, so the second factory can use the same physical on-prem connectivity without installing a second agent.

### 2. WHY we are doing it
Installing and registering the Self-hosted IR agent (subtopic 12) is genuinely operational overhead — someone has to find a machine, install software, manage its lifecycle, keep it patched. In a real organization with multiple Data Factories (very common: separate dev/test/prod factories, or separate factories per business unit, all sharing one corporate network), re-installing a brand-new physical IR node for every single factory that needs to reach the same on-prem SQL Server would be wasteful duplication of both infrastructure and ongoing maintenance. IR sharing lets **one physical node, registered once in one "host" factory, serve multiple "linked" factories** — each linked factory gets its own logical IR reference (so it can be governed/monitored/permissioned independently) while the underlying compute and network path is shared.

### 3. WHERE ELSE it applies
- This is directly relevant to the dev/test/prod factory topology you'll build later in your roadmap (typically around the Intermediate/Capstone modules once CI/CD is introduced) — a single Self-hosted IR node commonly serves all three environment factories rather than tripling physical infrastructure.
- The same "one physical resource, multiple logical consumers with independent permissions" idea reappears with **Azure Private Endpoints** (one endpoint can serve multiple consuming resources under Private Link) and with **shared Azure Databricks workspaces** accessed by multiple pipelines/teams.

### 4. HOW to build it step by step

*(Note: this subtopic genuinely requires a second Data Factory to demonstrate end-to-end. Per the cost-control rule, we will not provision a second full Data Factory purely for this demo — ADF's control-plane cost is effectively $0 at rest, but creating and then cleanly deleting an entire second factory just to prove one sharing screen works is disproportionate for a learning module. Instead, this section teaches the exact click path precisely, so you recognize and can execute it immediately if/when a second factory exists later in your roadmap — e.g., when you build a separate prod factory.)*

**On the host factory (`adf-learning-dev`, where `IR_SelfHosted_A2_local` is physically registered):**
1. Manage → Integration runtimes → open `IR_SelfHosted_A2_local`.
2. Go to the **Sharing** tab.
3. Click **+ Grant permission to another Data Factory**.
4. Select the target ("linked") factory from the subscription/resource-group picker (e.g., a hypothetical `adf-learning-prod`).
5. Grant. This creates a **Resource ID** for the shared IR and grants the linked factory's own Managed Identity the RBAC role **Contributor** (or a scoped custom role) on the host factory — this permission grant is what actually authorizes the sharing, not just a UI toggle.

**On the linked factory (the second, consuming factory):**
1. Manage → Integration runtimes → **+ New** → **Azure, Self-Hosted** → **Self-Hosted**.
2. Name it (its own local name, can differ from the host's name — e.g., `IR_Shared_from_dev`).
3. Choose **"Linked Self-Hosted"** as the setup type (rather than "manual setup" with an install/key, which is subtopic 12's flow).
4. Paste the **Resource ID** generated on the host factory in the previous step.
5. Create — this factory now has a fully functional Self-hosted IR reference with **zero new software installed anywhere**; every pipeline run routed through it actually executes on the physical node registered back in the host factory.

### 5. EDGE CASES & gotchas
- **Sharing is a permission grant, not a copy** — there is still only **one physical IR node** doing real work; the linked factory is granted the right to dispatch jobs to it. If that physical machine goes offline, **every** factory sharing it is affected simultaneously — sharing reduces infrastructure duplication but concentrates the single-point-of-failure risk described in subtopic 12 across more consumers, which is exactly why the "multiple nodes for HA" practice from subtopic 12 matters even more once sharing is in play.
- **The host factory must remain untouched/existing for the linked reference to keep working** — deleting the host factory, or revoking the sharing grant, breaks every linked factory's shared IR immediately; this is a real operational dependency to document (a common real audit finding is "nobody remembers which factory secretly owns the shared IR everyone depends on").
- **Sharing works across subscriptions and even across Azure AD tenants** (with the appropriate cross-tenant permission grant), which is genuinely useful in large enterprises with a central "platform team" factory hosting shared connectivity infrastructure consumed by many business-unit factories — a pattern worth naming by its actual purpose ("hub-and-spoke IR") if it comes up in an interview.
- **Interview question**: "Your company has dev, test, and prod Data Factories, all needing to reach the same on-prem SQL Server. How many Self-hosted IR nodes/installations do you need, and how would you structure it?" — Strong answer: install/register the physical node(s) once against **one** factory (commonly a dedicated "shared services" factory or the lowest environment), then use IR sharing to grant the other factories (test, prod) a linked reference to that same IR — avoiding redundant installs while still giving each environment's factory its own governance boundary; for production resilience, register 2+ physical nodes against the host factory for failover, shared by all linked factories.

---

## Subtopic 14 — Dataset Concept & Schema

### 1. WHAT we are doing
Creating a **Dataset** object in ADF — a named, reusable definition of **a specific piece of data at a specific location**, described in terms of (a) which Linked Service it lives in, (b) the exact path/table/container within that store, and (c) its **schema** (column names and data types, for tabular data). Concretely: creating `DS_ADLS_employees_csv`, pointing at `LS_ADLS_stadflearningdev`, path `raw/A2/employees.csv`, with its column schema imported.

### 2. WHY we are doing it
A **Linked Service answers "which store, and how do I authenticate to it?"** — but says nothing about *which specific file or table* inside that store, or what shape that data has. A **Dataset answers "which specific object inside that store, and what does it look like structurally?"** This separation is deliberate and central to ADF's whole design: the same Linked Service (e.g., `LS_ADLS_stadflearningdev`) can back **many different Datasets** (one per file/table you care about), and the same Dataset can be **reused across many different pipeline activities** (a Copy Activity's source, a Data Flow's source, a Lookup activity, a ForEach's iteration source) without redefining "where is this data and what does it look like" every single time. Datasets are also where **schema drift** first becomes visible — if a source file's columns change, the Dataset's stored schema is the reference point ADF (and you, debugging) compares against.

### 3. WHERE ELSE it applies
- The Linked-Service-vs-Dataset separation mirrors a pattern you'll see in nearly every serious data platform: **connection string vs. table definition** in a database ORM, **data source vs. table** in Power BI, **catalog vs. table** in Databricks Unity Catalog / Hive Metastore. "Separate the *how do I connect* concern from the *what specific object and shape* concern" is a fundamental, transferable data-engineering design principle, not an ADF quirk.
- You'll build many more Datasets across the rest of your roadmap — every Copy Activity, Data Flow, and Lookup in every future module has a source and/or sink Dataset behind it.

### 4. HOW to build it step by step

**Create the Dataset:**
1. ADF Studio → **Author** (pencil icon, left rail) → **Datasets** → hover → **+** → **New dataset**.
2. Search/select "**Azure Data Lake Storage Gen2**" → Continue.
3. Format: **DelimitedText** (CSV) → Continue.
4. Name: `DS_ADLS_employees_csv`.
5. **Linked service**: select `LS_ADLS_stadflearningdev` (or the Key-Vault-backed / Managed-Identity version from earlier subtopics — any of them work identically here, since Datasets don't care *how* the Linked Service authenticates, only *that* it can).
6. **File path**: browse or type — container `raw`, directory `A2`, file `employees.csv`.
7. **First row as header**: checked (matches the CSV's actual structure).
8. **Import schema**: choose **From connection/store** — ADF will connect using the Linked Service and read the file's header row + sample rows to infer column names and data types automatically.
9. OK/Create.

**Inspect and understand the schema tab:**
1. With `DS_ADLS_employees_csv` open, go to the **Schema** tab.
2. You'll see each column (e.g., `emp_id`, `name`, `department`, `salary` — matching whatever columns your Part 1 `employees.csv` actually had) with an inferred **type** (String, Int64, etc.).
3. Note you can **manually edit** a column's type here if the auto-inferred type is wrong (a very common real need — e.g., a zip code column inferred as Int64 that should really be treated as String to preserve leading zeros).
4. Go to the **Connection** tab to see the file path fields are currently **hardcoded** (static text, not parameters) — this is the exact limitation Subtopic 15 fixes.

### 5. EDGE CASES & gotchas
- **Schema is a snapshot, not a live contract** — "Import schema" reads the file's structure **once**, at the moment you click it, and stores that structure in the Dataset definition. If the underlying file later gains/loses/renames a column, the Dataset's stored schema does **not** automatically update — this is the single most common real-world cause of a pipeline silently dropping a new column or erroring on a missing one ("schema drift"), and it's precisely why Data Flows have an explicit "Allow schema drift" toggle you'll meet in a later module.
- **DelimitedText (CSV) Datasets are schema-*optional* at the Dataset level** — you *can* leave schema empty and let a downstream Copy Activity do a schema-agnostic pass-through copy; binary/CSV copy activities often don't strictly need it. **Data Flows and typed sinks (like Azure SQL) generally do need it** for column mapping — knowing which activities actually require a populated schema versus which tolerate an empty one is a real, frequently-tested distinction.
- **A Dataset without a Linked Service cannot exist** — the dropdown is mandatory; this is the concrete proof that the Linked-Service/Dataset relationship is a hard dependency, not just a logical grouping — deleting a Linked Service that's still referenced by a Dataset will block the deletion (or break the Dataset) until you repoint or remove the dependent Dataset first.
- **Interview question**: "You have five different pipelines all reading five different files from the same ADLS container. How many Linked Services and how many Datasets do you need, minimum?" — Strong answer: **one** Linked Service (one connection definition to the storage account is sufficient regardless of how many files you read from it) and **five** Datasets (one per distinct file/shape, since each Dataset names one specific object) — demonstrating you understand that Linked Services scale with *distinct stores*, while Datasets scale with *distinct objects/shapes*, not with pipeline count.

---

## Subtopic 15 — Parameterized Datasets

### 1. WHAT we are doing
Rebuilding the Dataset concept from Subtopic 14 so that instead of hardcoding one specific file path (`raw/A2/employees.csv`), the Dataset exposes **parameters** — e.g., `p_folder` and `p_filename` — and the file path is built dynamically from those parameters (`@dataset().p_folder/@dataset().p_filename`). One Dataset object, `DS_ADLS_A2_generic_csv`, can then represent `employees.csv`, `departments.csv`, or any future file in `raw/A2/` simply by being called with different parameter values at pipeline runtime — no new Dataset object needed per file.

### 2. WHY we are doing it
Without parameterization, every new file you ever want to touch requires a **brand-new Dataset object** — for a real pipeline that processes, say, 40 daily-landing vendor files with identical structure, that's 40 near-identical Dataset objects cluttering the factory, each needing separately maintained schema/path settings, and each requiring a manual edit (and redeployment) the moment the naming convention changes. Parameterized Datasets collapse this to **one Dataset, reused N times** — a single ForEach activity in a pipeline can loop over a list of filenames and pass each one into the *same* Dataset's parameters on each iteration. This is one of the highest-leverage patterns in all of ADF: it's the direct mechanism that makes **metadata-driven pipelines** (pipelines that read a control table to decide what to process, rather than being hardcoded per file) possible — a pattern you'll build formally later in your roadmap (Intermediate modules), but the Dataset-level parameterization taught here is the prerequisite building block.

### 3. WHERE ELSE it applies
- The identical concept exists as **table-valued parameters / dynamic connection strings** in traditional ETL tools (SSIS's "Package Configurations," Informatica's parameter files) and as **Jinja templating in dbt models** or **Airflow's Jinja-templated file paths** — "don't hardcode the object you're touching; parameterize it and drive it from a loop or config table" is a cross-tool ETL/ELT fundamental.
- You will reuse this exact `DS_ADLS_A2_generic_csv`-style parameterized Dataset pattern in essentially every future module involving Copy Activities or Data Flows over multiple files — it is not an A2-only technique.

### 4. HOW to build it step by step

**Create the parameterized Dataset:**
1. Author → Datasets → **+** → **New dataset** → **Azure Data Lake Storage Gen2** → Continue → **DelimitedText** → Continue.
2. Name: `DS_ADLS_A2_generic_csv`.
3. **Linked service**: `LS_ADLS_stadflearningdev`.
4. **File path**: for now, type any placeholder path just to get past the creation wizard (e.g., `raw/A2/employees.csv`) — you'll replace it with parameter expressions in the next steps.
5. First row as header: checked. **Import schema**: **None** for now (a fully generic Dataset intentionally has **no fixed schema**, since it must represent multiple differently-shaped-or-not files — schema, if needed, gets handled per-activity downstream instead).
6. OK/Create.

**Add parameters to the Dataset:**
1. With `DS_ADLS_A2_generic_csv` open, go to the **Parameters** tab.
2. **+ New**: name `p_folder`, type **String**, default value `A2` (optional default, useful so the Dataset "just works" if a caller forgets to pass a value during manual testing).
3. **+ New**: name `p_filename`, type **String**, no default (forces callers to always supply it deliberately).

**Wire those parameters into the actual file path:**
1. Go to the **Connection** tab.
2. Click into the **Directory** field → it now shows an "Add dynamic content" option (the little `fx`/lightning icon) → click it.
3. Build the expression: `@concat('raw/', dataset().p_folder)` — this references the Dataset's own parameter via the `dataset()` function.
4. Click into the **File name** field → Add dynamic content → `@dataset().p_filename`.
5. Save.

**Test it manually with two different files (proving one Dataset now serves both):**
1. Open `DS_ADLS_A2_generic_csv` → click **Preview data** (top toolbar) — it will prompt you to fill in `p_folder` and `p_filename` for this ad-hoc preview.
2. Enter `p_folder = A2`, `p_filename = employees.csv` → OK — you should see `employees.csv`'s rows.
3. Repeat Preview data with `p_filename = departments.csv` — same Dataset, same click path, now shows `departments.csv`'s rows instead. This is the concrete proof the parameterization is working: **zero new Dataset objects were created**, yet two structurally-different files were both successfully addressed.

### 5. EDGE CASES & gotchas
- **`@dataset()` vs `@pipeline()` is a very common early mix-up**: inside a **Dataset's** own dynamic-content expressions, you reference the Dataset's own parameters with `dataset().paramName`; inside a **pipeline's** activity settings (e.g., a Copy Activity's source Dataset properties panel), you pass values *into* those same Dataset parameters using `pipeline().parameters.someName` or hardcoded/expression values — the Dataset doesn't know or care where the value came from, it only exposes `dataset().paramName` internally. Confusing which function applies at which layer is one of the single most common ADF beginner errors and a frequent interview probe.
- **A schema-less generic Dataset shifts schema responsibility downstream** — since `DS_ADLS_A2_generic_csv` intentionally has no fixed schema, any Data Flow or typed sink using it will need either "Allow schema drift"/dynamic schema handling, or a per-run schema import step — parameterized Datasets trade "one object handles many files" for "you must handle shape variability explicitly elsewhere," which is a genuine design trade-off worth being able to articulate, not a free lunch.
- **Parameter defaults are a debugging convenience, not a production safety net** — a default value on `p_folder` makes manual Preview-data testing painless, but in a real pipeline you should treat every parameterized Dataset as requiring **explicit** values passed from the calling pipeline/activity; silently falling back to a default in production (e.g., if an upstream ForEach's item value expression has a bug) can cause a pipeline to quietly process the wrong file rather than fail loudly — some teams deliberately leave parameters without defaults specifically to force an explicit failure instead of a silent wrong-file read.
- **Interview question**: "Why would you build one parameterized Dataset instead of ten separate Datasets for ten similarly-shaped files, and what's the trade-off?" — Strong answer: one parameterized Dataset dramatically reduces object sprawl and maintenance burden (one place to fix a path-pattern bug, not ten), and is the enabling building block for metadata-driven/ForEach-loop pipelines that scale to files you haven't even seen yet at design time — the trade-off is you typically give up a fixed, imported schema at the Dataset level and must handle structural variability (or confirm structural sameness) explicitly downstream instead.

---

## Module A2 Progress Tracker — FINAL

| # | Subtopic | Status |
|---|---|---|
| 1 | Linked service concept | ✅ Done (Part 1) |
| 2 | ADLS Gen2 linked service | ✅ Done (Part 1) |
| 3 | Blob Storage linked service | ✅ Done (Part 1) |
| 4 | Azure SQL DB / Managed Instance linked service | ✅ Done (Part 1) |
| 5 | Synapse Analytics linked service | ✅ Done (Part 1) |
| 6 | Azure Databricks linked service | ✅ Done (Part 2) |
| 7 | REST / HTTP linked service | ✅ Done (Part 2) |
| 8 | Authentication: Account Key & SAS token | ✅ Done (Part 2) |
| 9 | Authentication: Service Principal | ✅ Done (Part 2) |
| 10 | Authentication: Managed Identity | ✅ Done (Part 2) |
| 11 | Key Vault-backed secrets in linked services | ✅ Done (Part 3) |
| 12 | Self-hosted IR installation & registration | ✅ Done (Part 3) |
| 13 | IR sharing across factories | ✅ Done (Part 3) |
| 14 | Dataset concept & schema | ✅ Done (Part 3) |
| 15 | Parameterized datasets | ✅ Done (Part 3) |

**All 15 subtopics complete. Module A2 is done.**

---

## MODULE A2 — MASTERY CHECK

### Full Recap (self-check nothing was skipped)

1. **Linked service concept** — the "connection definition" layer: where data/compute lives + how ADF authenticates to it.
2. **ADLS Gen2 linked service** — hierarchical-namespace-aware storage connector; base storage for the whole module.
3. **Blob Storage linked service** — flat-namespace storage connector; contrasted against ADLS Gen2.
4. **Azure SQL DB / Managed Instance linked service** — relational source/sink; connection string + server/database fields.
5. **Synapse Analytics linked service** — dedicated/serverless SQL pool connectivity for warehouse-scale workloads.
6. **Azure Databricks linked service** — compute (not storage) connector backing Notebook/Python/JAR activities.
7. **REST / HTTP linked service** — generic API connectivity; base URL + auth type + relative-path pattern.
8. **Authentication: Account Key & SAS token** — simplest/broadest vs. scoped/time-limited storage auth; both are static bearer secrets.
9. **Authentication: Service Principal** — Azure AD app identity + RBAC role assignment; authentication vs. authorization distinction.
10. **Authentication: Managed Identity** — zero-credential, platform-managed Azure AD identity; the production default wherever supported.
11. **Key Vault-backed secrets in linked services** — Linked Services hold references, not secrets; Managed Identity authenticates to the vault itself.
12. **Self-hosted IR installation & registration** — outbound-only local agent bridging Azure to on-prem/private networks.
13. **IR sharing across factories** — one physical IR node, multiple factories granted a logical reference to it via RBAC.
14. **Dataset concept & schema** — names a specific object inside a Linked Service's store + its (snapshot) schema.
15. **Parameterized datasets** — one Dataset object serving many files/tables via `dataset()`-scoped parameters.

If any of these fifteen one-line summaries doesn't ring a bell, go back to that subtopic's full explanation (Part 1 for 1–5, Part 2 for 6–10, Part 3 for 11–15) before moving to A3.

### 10–15 Unseen Scenario-Based Practice Questions (no answers shown)

1. A colleague hardcodes a SQL Managed Instance password directly into a Linked Service and publishes via Git-mode. Six months later a security audit flags it. Walk through exactly what's exposed, where, and the two-Linked-Service change needed to fix it properly.
2. You need to copy from an on-prem SQL Server that has no public endpoint. Which IR type is mandatory, and what's the very first object you'd create in ADF Studio before installing anything?
3. Your dev, test, and prod Data Factories all need to reach the same on-prem file share. Design the minimum-infrastructure IR setup across all three factories.
4. A Service Principal's "Test connection" succeeds in the Linked Service form, but the first real pipeline run fails with an authorization error. List two plausible causes and how you'd distinguish between them.
5. You rotate a storage account's Account Key in the Portal. Which of your Module A2 Linked Services break immediately, and which keep working without any change? Explain why for each.
6. Explain, in one sentence each, the difference in what a Linked Service "knows" versus what a Dataset "knows."
7. You have 30 vendor CSV files landing daily in `raw/vendor/<vendor_name>/data.csv`, all with the same 6 columns. Design the minimum number of Dataset objects needed and name the parameter(s) you'd expose.
8. A parameterized Dataset's `p_filename` parameter has no default value. A ForEach activity calling it has a bug in its item expression, resulting in an empty string being passed. What happens, and why might a team prefer this over giving the parameter a default like `"unknown.csv"`?
9. Rank Account Key, SAS token, Service Principal, and Managed Identity from least to most production-appropriate for an Azure-to-Azure connection, and justify the ranking in one sentence each.
10. You need a REST Linked Service to hit an internal API that also happens to sit behind a corporate firewall with no public endpoint. Which two subtopics from this module must you combine to make this work?
11. What specifically breaks a Dataset's stored schema out of sync with reality, and which ADF feature (mentioned but not built in this module) exists specifically to handle that mismatch gracefully?
12. Two Data Factories, `adf-shared-services` and `adf-prod`, need to share one Self-hosted IR node physically installed once. Walk through exactly which factory does the granting and which does the linking, and what artifact is passed between them.
13. Explain why a Key-Vault-backed Linked Service still needs Managed Identity (or another credential) configured somewhere, rather than "no credential anywhere at all."
14. You're asked in an interview: "When would you NOT use Managed Identity even though the connector supports it?" Give a concrete scenario.
15. A generic parameterized Dataset was built with **no** imported schema. A Data Flow later needs to reference specific column names from files it points at. What must happen before that Data Flow can safely use typed column transformations?

### Practice Target — Mini-Pipeline / Artifact to Build

Per your roadmap's Practice Target ("20–25 linked-service/dataset setup exercises across 5+ connector types"), build and keep the following as your A2 practice artifact:

- **At least 5 distinct Linked Services**, covering at least 5 connector types: ADLS Gen2, Blob Storage, Azure SQL DB, Synapse, and REST (Databricks optional if you skipped provisioning it) — spread across at least 3 different auth methods (Account Key/SAS, Service Principal, Managed Identity) plus the Key-Vault-backed variant.
- **The Self-hosted IR**, registered and showing status **Running**.
- **At least 3 Datasets**: `DS_ADLS_employees_csv` (fixed schema), and `DS_ADLS_A2_generic_csv` (parameterized, tested against both `employees.csv` and `departments.csv`), plus one more Dataset of your choice against a different Linked Service (e.g., a SQL table Dataset against your Azure SQL DB Linked Service) to round out the 20–25 exercise count across setup + testing + reconfiguration reps.
- Take a screenshot of the **Manage → Linked services** list view and the **Manage → Integration runtimes** list view showing everything green/running — this is your evidence artifact for the module, to include in the README when you export.

### "You're Ready for A3 If..." Checklist

- [ ] You can explain, without notes, the difference between a Linked Service and a Dataset in one sentence each.
- [ ] You can name all four Azure storage/DB auth methods covered and rank them by production-appropriateness with a reason.
- [ ] You can explain why a Managed-Identity-authenticated Linked Service still needs an IAM role assignment step.
- [ ] You can explain, from memory, why the Self-hosted IR only needs outbound connectivity.
- [ ] You can explain what IR sharing actually shares (and what it doesn't).
- [ ] You've successfully built and Preview-tested a parameterized Dataset against **two different files** without creating a second Dataset object.
- [ ] Your `LS_ADLS_stadflearningdev` Linked Service currently authenticates via Key Vault reference, not an inline key.
- [ ] All 15 subtopics in the Progress Tracker above are checked off, and you could re-answer at least 10 of the 15 practice questions above without looking back at the explanations.

If all of the above are true, you're ready to move to **A3** in your roadmap.

---

## Git / GitHub Export & Commit Steps (whole Module A2)

**1. Export what changed in ADF Studio (if not already using continuous Git-mode publish):**
- ADF Studio → **Manage** → **ARM template** → **Export ARM template** → download the zip. This captures every Linked Service, Dataset, and Integration Runtime JSON built across all three parts.
- Alternatively, if your factory is already Git-mode connected, every save in ADF Studio already wrote the JSON into your repo's ADF-managed folder (typically `/adf-artifacts` or similar, depending on how Git integration was configured) — confirm via `git status` that new/changed files are present locally.

**2. Organize into your repo's module folder structure:**

```bash
mkdir -p modules/A2-linked-services-ir-datasets/{linked-services,datasets,integration-runtimes,screenshots}
# Move/copy exported ARM template JSON and any manually-saved Linked Service / Dataset JSON
# into the matching subfolders above.
```

**3. Add a module README:**

```bash
cat > modules/A2-linked-services-ir-datasets/README.md << 'EOF'
# Module A2 — Linked Services, Integration Runtime & Datasets

Covers all 15 subtopics per roadmap: linked service concept through parameterized
datasets, across ADLS Gen2, Blob, Azure SQL DB, Synapse, Databricks, and REST
connectors, four auth methods (Account Key, SAS, Service Principal, Managed
Identity) plus Key Vault-backed secrets, Self-hosted IR install + sharing, and
both fixed-schema and parameterized Datasets.

See Part 1, Part 2, Part 3 teaching transcripts for full WHAT/WHY/WHERE/HOW/EDGE
CASES detail per subtopic.
EOF
```

**4. Commit and push:**

```bash
git add modules/A2-linked-services-ir-datasets/
git commit -m "A2: linked services, IR, datasets — all 15 subtopics complete"
git push origin feature/A2-linked-services-ir-datasets
```

**5. Open the PR and merge:**
- Open a Pull Request from `feature/A2-linked-services-ir-datasets` into `main`.
- PR title: `Module A2 — Linked Services, Integration Runtime & Datasets`.
- PR description: paste the Progress Tracker table above as your completion evidence.
- After review (self-review is fine solo), merge into `main`, then delete the feature branch:

```bash
git checkout main
git pull origin main
git branch -d feature/A2-linked-services-ir-datasets
git push origin --delete feature/A2-linked-services-ir-datasets
```

---

## Final Cleanup / Pause Steps (Section 5 — do this before you stop working)

- **Self-hosted IR**: if you don't want it running as a background service on your laptop indefinitely, open **Microsoft Integration Runtime Configuration Manager** → **Stop** the service, or fully uninstall via Windows **Add or remove programs** → "Microsoft Integration Runtime." (Leaving it running is harmless and free, but it does mean your laptop is a live, network-reachable node until you stop it — many learners prefer to stop it between sessions.)
- **Key Vault**: no idle cost to pause — nothing to do here beyond normal hygiene (don't leave secret values pasted in unsaved notes).
- **Databricks workspace** (if provisioned in Part 2): confirm Compute tab shows no active clusters — job clusters self-terminate, so this should already be true.
- **SQL DB / Synapse** (from Part 1, if still provisioning them): Serverless SQL DB auto-pauses; Synapse serverless SQL pool has no idle cost — same guidance as Parts 1–2.
- **Storage account** `stadflearningdev`: no action needed — Blob/ADLS storage has no compute to pause, only a small per-GB storage cost for the tiny CSVs you've uploaded (negligible).

---

**Module A2 is complete.** Paste your next roadmap module (A3) whenever you're ready to continue.
