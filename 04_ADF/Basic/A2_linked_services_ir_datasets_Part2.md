# Module A2 — Linked Services, Integration Runtime & Datasets
## Part 2 of 3

**Part 2 covers subtopics 6–10:** Azure Databricks linked service, REST/HTTP linked service, Authentication (Account Key & SAS token), Authentication (Service Principal), Authentication (Managed Identity).

---

## 0. Before You Start Part 2

### 0.1 Git branch check

You should still be on the branch from Part 1. Confirm:

```bash
git branch --show-current
# should print: feature/A2-linked-services-ir-datasets
```

If you closed your terminal or switched branches since Part 1:

```bash
git checkout feature/A2-linked-services-ir-datasets
```

No new branch is needed — Part 2 is still Module A2, same feature branch, same eventual PR into `main`.

### 0.2 New Azure resources required for Part 2

| Resource | Needed for | Cost note | When to create |
|---|---|---|---|
| Azure Databricks workspace, **Standard tier**, no always-on cluster | Subtopic 6 | ⚠️ **Workspace creation is free.** Cost only appears when a **cluster** is running — billed per **DBU (Databricks Unit)** on top of the underlying Azure VM cost. A single-node `Standard_DS3_v2` cluster with **auto-termination set to 10–15 minutes** run just long enough to test the linked service will cost a small fraction of a dollar. We will not create a cluster in this subtopic at all — you only need the *workspace* to exist to build the linked service form; the cluster question is deferred to Intermediate module I4+ per your roadmap. | Now, workspace only — no cluster |
| None for subtopics 7–10 | — | Auth methods and the REST connector are configuration changes on top of resources you already have (`stadflearningdev`, and optionally the SQL DB/Synapse from Part 1 if still running) | N/A |

**Cost control rule carried over from Part 1:** every linked service in this part can be fully built and field-tested without incurring new cost beyond what's noted above. I'll flag the one place (Databricks cluster) where you could accidentally create a running, billable resource, and tell you explicitly not to yet.

### 0.3 Dataset for Part 2

No new dataset needed. Subtopics 6–10 are about **connection and authentication mechanics**, not new data shapes — you'll keep reusing `raw/A2/employees.csv` in `stadflearningdev` from Part 1 as the target object when a subtopic needs something concrete to point at (e.g., testing a Service Principal's read access).

---

## Subtopic 6 — Azure Databricks Linked Service

### 1. WHAT we are doing
Creating a Linked Service that lets ADF attach to an **Azure Databricks workspace** as a form of **compute**, not storage. Unlike every linked service in Part 1 (which all describe *where data lives*), this one describes *where a notebook or JAR/Python script runs*. In pipelines, this Linked Service backs the **Databricks Notebook**, **Databricks Python**, and **Databricks JAR** activities — ADF hands off execution to a Databricks cluster and waits for the result.

### 2. WHY we are doing it
ADF's native Data Flow / Copy Activity engine is good at orchestration and simple transforms, but it is **not** a general-purpose compute engine for heavy, custom, or ML-adjacent transformation logic. Production pipelines commonly follow the pattern: ADF **orchestrates** (triggers, dependencies, retries, monitoring) while **Databricks executes** (the actual PySpark/Scala transformation code). This linked service is the bridge between those two layers — arguably the single most important connector in a modern Azure lakehouse stack, and directly relevant to the PySpark/Databricks skills you're separately building.

### 3. WHERE ELSE it applies
- The exact "orchestrator calls out to a separate compute cluster and polls for completion" pattern also appears with **ADF → Azure Batch**, **ADF → HDInsight**, and **ADF → Synapse Spark pools** — Databricks is simply the most common choice in real estates today.
- Outside Azure, **Airflow → EMR/Databricks operators** and **Step Functions → EMR** follow the identical separation-of-concerns design.
- Within Databricks itself, once you reach Unity Catalog topics later in your roadmap, you'll see this same workspace object referenced again from Synapse and from Power BI's Databricks connector — the workspace is a hub many tools point at.

### 4. HOW to build it step by step

**Provisioning the Databricks workspace (workspace only, no cluster):**
1. Portal → **Create a resource** → search "**Azure Databricks**" → Create.
2. Resource group: `rg-adf-learning`. Workspace name: `dbw-adf-learning-dev`.
3. **Pricing tier: Standard** (Premium adds RBAC/ACL features you don't need yet at A2; Trial is time-limited and not worth the constraint for a multi-week roadmap).
4. Region: same as your other resources.
5. Review + Create. Workspace creation itself provisions a managed resource group behind the scenes (named something like `databricks-rg-dbw-adf-learning-dev-xxxxx`) — this is normal Databricks behavior, not a mistake; do not manually delete objects inside that managed RG.
6. **Do not click "Launch Workspace" and create a cluster yet.** The linked service form below can be completed and tested using a **token-based auth** path that doesn't require a running cluster to *save* — though a full "Test connection" that actually round-trips does need compute, which is where the auto-terminating cluster note in section 0.2 applies.

**Generate a Databricks Personal Access Token (needed for the linked service's simplest auth path):**
1. Launch Workspace → top-right user icon → **User Settings**.
2. **Developer** tab → **Access tokens** → **Generate new token**.
3. Comment: `adf-a2-linked-service`. Lifetime: set a short expiry (e.g., 30 days) rather than "no expiration" — treat long-lived tokens as a security smell even in a learning environment; it's a habit worth building now.
4. Copy the token **immediately** — Databricks shows it exactly once and never again.

**Linked Service:**
1. ADF Studio → Manage → Linked services → **+ New**.
2. Search "**Azure Databricks**" → select → Continue.
3. Name: `LS_Databricks_dbwadflearningdev`.
4. **Databricks workspace**: choose **From Azure subscription** → select `dbw-adf-learning-dev`.
5. **Select cluster**: choose **New job cluster** for now (this is the pattern that spins compute up only for the duration of a triggered job and tears it down after — the cost-appropriate default for learning and for most production batch pipelines; "Existing interactive cluster" is the alternative you'd use for shared/always-on development clusters, which you don't need yet).
6. **Cluster version**: pick the latest **LTS** Databricks Runtime shown (avoid non-LTS versions for anything beyond quick experiments — LTS runtimes get longer support windows, which matters once you're not just learning but maintaining something).
7. **Cluster node type**: pick the smallest available (often `Standard_DS3_v2` or similar, region-dependent) — this is a job cluster so it only runs for the activity's duration, but smallest-available still minimizes even that short cost.
8. **Python version**: 3 (default).
9. **Workers**: set to a **Fixed** count of **1** (not autoscaling) — a single worker is enough to prove connectivity; autoscaling ranges are an Intermediate-tier cost/performance topic.
10. **Authentication type**: **Access Token** → paste the token generated above.
11. Test connection → Create.

### 5. EDGE CASES & gotchas
- **"New job cluster" vs "Existing interactive cluster" is a cost and behavior decision, not just a dropdown.** A job cluster costs money **only while a pipeline activity that uses it is actually running**, then terminates automatically. An existing interactive cluster, if left running, bills continuously whether or not ADF happens to be using it at this exact moment — a very common way learners and even junior engineers get surprised by a bill. Default to job clusters unless you have a specific, deliberate reason to share a warm interactive cluster across many quick activities.
- **Personal Access Tokens are tied to the user who created them.** If that person leaves the team or their account is disabled, every Linked Service using their token breaks silently at the next run — this is exactly why subtopic 9 (Service Principal) and subtopic 10 (Managed Identity) exist as more production-appropriate alternatives; PAT auth is the "get it working today" method, not the "leave it running for years" method.
- **Cluster startup latency**: a new job cluster typically takes **several minutes** to spin up before your notebook/script even starts executing — don't mistake this for a hung pipeline. This is one of the most common "why is my Databricks activity stuck at 'queued'" questions from people new to the connector.
- **Interview question**: "Why would you use ADF to call Databricks instead of just scheduling the notebook directly inside Databricks Jobs?" — Answer: ADF gives you a single orchestration plane across *all* your data sources and sinks (SQL, Synapse, REST APIs, file drops), unified monitoring/alerting, and dependency chaining across activities that aren't Databricks-only (e.g., "wait for this file to land in ADLS, then trigger this notebook, then load the result into Synapse") — Databricks Jobs alone can't express cross-system dependencies like that.
- **Region/VNet gotcha**: if your Databricks workspace is deployed into a **VNet-injected** configuration (not the case in this simple setup, but common in enterprise environments), `AutoResolveIntegrationRuntime` may not have network line-of-sight, same class of problem as the SQL Managed Instance note in Part 1 — another situation where Self-hosted or Managed VNet IR (subtopic 12) becomes necessary.

---

## Subtopic 7 — REST / HTTP Linked Service

### 1. WHAT we are doing
Creating a Linked Service that lets ADF call an arbitrary **HTTP or REST API endpoint** as a data source (or, less commonly, a sink via certain activities). This is the connector you reach for when data doesn't live in a "real" database or file store but has to be **pulled from a web API** — SaaS platforms, internal microservices, public data APIs, webhooks-adjacent polling endpoints.

ADF actually has two closely related connectors here: **"REST"** (built with API pagination/JSON handling in mind) and **"HTTP"** (more generic, often used for simply downloading a file over HTTP/HTTPS, e.g., a public CSV). They look similar but are chosen for slightly different jobs.

### 2. WHY we are doing it
An enormous share of real-world source systems are not databases you get direct access to — they're third-party SaaS products (Salesforce, HubSpot, Stripe, weather/finance data providers) that only expose a REST API. Being fluent with this connector is often the difference between "I can only pipeline data that's already sitting in a nice Azure-native store" and "I can pipeline data from anything with an API," which is most of the real world.

### 3. WHERE ELSE it applies
- Same underlying skill (constructing headers, handling pagination, managing auth tokens) transfers directly to **Power Automate HTTP actions**, **Postman/API testing generally**, **Python `requests`-based ETL scripts**, and **Airflow's `SimpleHttpOperator`**.
- Many "official" Azure connectors for named SaaS products (e.g., some CRM connectors) are themselves just pre-built wrappers around this same REST pattern — understanding REST/HTTP linked services means you can always fall back to "build it manually" when a nicer pre-built connector doesn't exist for a given SaaS product.

### 4. HOW to build it step by step

**No new resource needed** — we'll point this at a free public REST API for testing rather than standing up anything billable. Use `https://jsonplaceholder.typicode.com/users` (a well-known, free, no-auth-required test API that returns sample JSON user records) purely to prove connectivity mechanics; in a real job you'd swap in your actual vendor's endpoint here.

1. Manage → Linked services → **+ New**.
2. Search "**REST**" → select the **REST** tile → Continue.
3. Name: `LS_REST_JsonPlaceholder` (naming convention note: since this isn't one of your fixed core systems, name it after the *system it targets*, same rule as always).
4. **Base URL**: `https://jsonplaceholder.typicode.com`.
5. **Authentication type**: **Anonymous** (this specific test API needs no auth; production APIs almost always need one of the methods in subtopics 8–10, most commonly here it'd be an **API Key** passed as a header, or **OAuth2 Client Credentials** — both configurable in this same dropdown, just not needed for this specific test target).
6. Leave **Enable server certificate validation**: **checked** (default) — only ever uncheck this for a known internal/self-signed-cert test system, never for a real external API; disabling it accepts *any* certificate, including a fraudulent one.
7. Test connection → Create.

**Separately, try the HTTP connector on the same-ish idea, to see the difference:**
1. Manage → Linked services → **+ New** → search "**HTTP**" → select the plain **HTTP** tile → Continue.
2. Name: `LS_HTTP_PublicFileDemo`.
3. **Base URL**: any direct file URL you want to demo downloading, e.g. a public raw CSV link.
4. Authentication type: **Anonymous**.
5. Test connection → Create.

### 5. EDGE CASES & gotchas
- **REST vs HTTP connector choice**: use **REST** when you're calling a JSON API and need ADF to help with pagination (`nextLink`/`nextPageUrl` handling) or need to POST a request body to *retrieve* data (some APIs require this). Use **HTTP** when you're essentially just downloading a file (CSV, JSON, XML, binary) from a static or semi-static URL — HTTP is the simpler, more "download-a-file" oriented of the two, REST is the more "interact-with-an-API" oriented of the two.
- **Pagination is the #1 real-world REST headache**: this Linked Service only establishes the connection; pagination logic itself is configured later on the **Dataset** or inside the **Copy Activity's** REST-specific settings (`AbsoluteUrl`, `pagination rules`). Don't expect the Linked Service form alone to "solve" pagination — that's a subtopic you'll meet again at the Dataset/Activity level, not here.
- **Rate limiting**: production REST APIs frequently throttle (HTTP 429 responses). ADF's Copy Activity has retry/backoff settings at the *activity* level (not the linked service level) — know that this exists as a separate configuration surface so you don't go hunting for a "retry" setting inside the linked service form itself.
- **Timeout gotcha**: the default connection timeout on this connector is short relative to some slow internal APIs — a REST/HTTP linked service that "test connects" fine but fails intermittently in a running pipeline is very often a timeout or throttling issue, not an auth issue; this is a very common real-world debugging trap for people new to this connector.
- **Interview question**: "How would you pull data from an API that requires an OAuth2 bearer token that expires every hour?" — Answer: configure the REST linked service's Authentication type as **OAuth2 Client Credentials** (token URL, client ID/secret) so ADF automatically fetches and refreshes the token itself, rather than trying to hand-manage a token that would go stale — this is the correct production answer, and hand-rolling token refresh logic in a pipeline is a sign of not knowing the connector has this built in.

---

## Subtopic 8 — Authentication: Account Key & SAS Token

### 1. WHAT we are doing
A closer look at the **two simplest, credential-based authentication methods** available on storage-related connectors (ADLS Gen2, Blob Storage, and a few others): **Account Key** (the full master key to the entire storage account) and **SAS token** (Shared Access Signature — a scoped, time-limited, permission-limited token). You already used Account Key in Part 1 without dwelling on it; this subtopic is about understanding what you actually did and when SAS is the better choice.

### 2. WHY we are doing it
Choosing between these two is a real, everyday security decision, not a technicality: an **Account Key** grants **full read/write/delete access to every container in the entire storage account, forever, until manually rotated** — it is the "master key to the building." A **SAS token** can be scoped to a **specific container or even a specific blob**, a **specific set of permissions** (e.g., read-only, no delete), and a **specific expiry window** (e.g., valid for 7 days) — it is a "temporary keycard to one room." Knowing when to reach for which is a baseline security competency expected of any data engineer.

### 3. WHERE ELSE it applies
- The exact same key-vs-scoped-token pattern exists in **AWS** (root/IAM access keys vs. STS temporary credentials or pre-signed URLs) and **GCP** (service account keys vs. signed URLs).
- SAS tokens specifically are also how you'd grant a **third party** (an external vendor, a Power BI report, a one-off script someone outside your team runs) temporary, narrowly-scoped access to your data without ever handing them your account key — a pattern you'll reuse constantly outside of ADF too.

### 4. HOW to build it step by step

**Recreate the ADLS Gen2 linked service from Part 1, this time using SAS instead of Account Key, so you can compare both side by side:**

1. First, generate a SAS token scoped narrowly, so the exercise reflects real practice:
   - Portal → `stadflearningdev` → left nav **Security + networking → Shared access signature**.
   - **Allowed services**: check only **Blob** (uncheck File/Queue/Table — narrow the blast radius to only what you need).
   - **Allowed resource types**: check **Container** and **Object** (uncheck **Service** unless you specifically need account-level operations).
   - **Allowed permissions**: for this read-only demo, check only **Read** and **List** (uncheck Write/Delete/Add/Create — this is the entire point of SAS: grant exactly what's needed, nothing more).
   - **Start and expiry date/time**: set expiry to a **short, deliberate window** (e.g., 7 days out) — never default to a far-future expiry out of laziness.
   - **Allowed protocols**: **HTTPS only** (never allow HTTP for a credential-bearing URL).
   - Click **Generate SAS and connection string**.
   - Copy the **SAS token** value (starts with `?sv=...`) — this is what you'll paste into ADF, not the full connection string.
2. Manage → Linked services → **+ New** → search "**Azure Data Lake Storage Gen2**" → Continue.
3. Name: `LS_ADLS_stadflearningdev_SAS` (naming convention note: append a suffix like `_SAS` when you deliberately keep multiple linked services to the same system with different auth methods for comparison/learning purposes — in real production you'd typically keep just one, but seeing both side by side here is the point of this subtopic).
4. **Authentication method**: **SAS URI**.
5. **SAS URL**: paste the full container URL, e.g. `https://stadflearningdev.blob.core.windows.net/raw` + the SAS token you copied (ADF's form typically has you either paste the combined URL or splits it into Account URL + SAS token depending on Studio version — follow whichever fields the form currently shows; if it changed since this course was written, both fields are clearly labeled).
6. Test connection → Create.

### 5. EDGE CASES & gotchas
- **A SAS token is a bearer credential just like a password** — if it leaks (committed to git, pasted in a public forum, logged in plaintext), anyone holding it has exactly the permissions you granted until expiry, no further authentication needed. Never commit a raw SAS token or Account Key to your GitHub repo — this is exactly why your conventions file's Key Vault-backed-secrets pattern (subtopic 11) exists, and why ARM template parameters for these should always be marked `SecureString`.
- **Account Key rotation breaks every Account-Key-based linked service simultaneously** — there is no "grace period" default; the old key stops working the moment you regenerate it (Azure gives you two keys, Key1/Key2, specifically so you can rotate one while the other still works during a transition — using this two-key rotation pattern properly is itself a common interview question).
- **SAS token expiry is a "silent time bomb" if forgotten**: a pipeline that's worked fine for months can suddenly start failing purely because a SAS token quietly expired — always document/track SAS expiry dates somewhere visible (this exact operational pain is another reason production teams increasingly prefer Managed Identity, subtopic 10, which has no token to expire at all).
- **Interview question**: "When would you choose SAS over Managed Identity, given Managed Identity has no credential to leak or expire at all?" — Fair answer: SAS is still useful for **cross-tenant** access (sharing data with an external organization that can't be given a Managed Identity in your tenant) or for granting access to **non-Azure clients** (an on-prem script, a partner's non-Azure system) that have no concept of Azure AD identity at all. Managed Identity only works for Azure-AD-aware, same/trusted-tenant callers.

---

## Subtopic 9 — Authentication: Service Principal

### 1. WHAT we are doing
Configuring a Linked Service to authenticate using an **Azure AD Service Principal** — essentially a "non-human user account" registered in Azure Active Directory (via an **App Registration**), with its own **Client ID**, **Client Secret** (or certificate), and explicitly granted **role assignments** (e.g., "Storage Blob Data Reader" on a specific storage account) rather than a blanket account-wide key.

### 2. WHY we are doing it
Service Principals are the traditional, still very widely used **production-grade** authentication pattern for automated systems (as opposed to a human logging in interactively). Unlike Account Key/SAS (which are secrets tied to the *resource*), a Service Principal is an **identity** tied to Azure AD, which means you get: fine-grained **RBAC role assignments** (read-only on exactly one container, if you want), **centralized audit logging** of exactly which identity did what in Azure Monitor/Activity Log, and the ability to **revoke access instantly** by removing a role assignment without needing to rotate a shared key that other things might also depend on.

### 3. WHERE ELSE it applies
- Service Principals are the standard automated-identity pattern across **all** of Azure, not just storage — Terraform, Azure CLI scripts, GitHub Actions/Azure DevOps CI/CD pipelines, and Databricks-to-Azure-resource access all commonly authenticate as a Service Principal.
- The equivalent concept in **AWS** is an **IAM Role** (assumed by a service, not a human), and in **GCP** it's a **Service Account** — nearly identical design, different vendor terminology. Learning this pattern in ADF transfers almost one-to-one to those platforms.

### 4. HOW to build it step by step

**Register the Service Principal (App Registration) — this is a no-cost Azure AD operation:**
1. Portal → **Microsoft Entra ID** (formerly Azure Active Directory) → **App registrations** → **+ New registration**.
2. Name: `sp-adf-learning-dev`.
3. Supported account types: **Accounts in this organizational directory only** (single tenant — correct default unless you specifically need multi-tenant).
4. Redirect URI: leave blank (not needed for this non-interactive, service-to-service use case).
5. Register.
6. On the app's Overview page, copy and save the **Application (client) ID** and **Directory (tenant) ID** — you'll need both for the linked service form.
7. Left nav → **Certificates & secrets** → **+ New client secret** → description `adf-a2-sp-secret` → expiry: choose a short-ish window (e.g., 6 months — treat "never expires" as a security anti-pattern here too) → Add.
8. **Copy the secret's Value column immediately** — like the Databricks token, it's shown once only.

**Grant this Service Principal actual access (it has an identity now, but zero permissions until you assign a role):**
1. Portal → `stadflearningdev` storage account → left nav **Access control (IAM)** → **+ Add** → **Add role assignment**.
2. Role: **Storage Blob Data Reader** (read-only — matches the least-privilege principle used in the SAS example too; grant `Storage Blob Data Contributor` only if this identity genuinely needs to write).
3. Assign access to: **User, group, or service principal** → search and select `sp-adf-learning-dev`.
4. Review + assign.

**Linked Service:**
1. Manage → Linked services → **+ New** → search "**Azure Data Lake Storage Gen2**" → Continue.
2. Name: `LS_ADLS_stadflearningdev_SP`.
3. **Authentication method**: **Service Principal**.
4. **Service principal ID**: paste the Application (client) ID.
5. **Service principal key**: paste the client secret value.
6. **Tenant**: paste the Directory (tenant) ID.
7. Test connection → Create. (If it fails, the near-universal cause is the role assignment from the IAM step not having propagated yet — Azure RBAC changes can take a couple of minutes to take effect; wait and retry before assuming the credentials themselves are wrong.)

### 5. EDGE CASES & gotchas
- **Registering an App and granting it a role are two completely separate steps** — this trips up almost everyone the first time. Creating the App Registration gives you an *identity with no permissions at all*; without the IAM role assignment step, the Service Principal can authenticate successfully (prove "I am who I say I am") but every actual data operation will fail with an authorization error, not an authentication error — know the difference when debugging ("who are you" succeeded, "what are you allowed to do" failed).
- **Least privilege matters here more than with Account Key/SAS** because Service Principals are the pattern real production teams actually rely on long-term — always grant the **narrowest role** ("Storage Blob Data Reader" on one container via a scoped role assignment, not a subscription-wide "Contributor") that satisfies the pipeline's actual need. Over-privileging a Service Principal is a common, real security finding in cloud audits.
- **Client secret expiry is the same silent-time-bomb risk as SAS token expiry** — but worse in production because Service Principals often back *many* linked services and pipelines at once, so an expired secret can cause a cascading multi-pipeline outage on one bad morning. Certificate-based auth (instead of a client secret) is the more advanced, longer-lived alternative some teams use specifically to avoid this — worth knowing exists even though we used a secret here for simplicity.
- **Interview question**: "What's the difference between authentication and authorization, and how does that map to Service Principal setup in Azure?" — Answer: authentication is "proving who you are" (client ID + secret + tenant, checked by Azure AD); authorization is "what you're allowed to do" (the RBAC role assignment, checked by the target resource, e.g., the storage account). Being able to state this crisply, with the two-step App Registration + Role Assignment process as the concrete example, is a strong signal in an interview.

---

## Subtopic 10 — Authentication: Managed Identity

### 1. WHAT we are doing
Configuring a Linked Service to authenticate using ADF's own **System-Assigned Managed Identity** — an Azure AD identity that Azure **automatically creates and manages for the Data Factory resource itself**, with **no client secret, no client ID/tenant to configure, and no credential of any kind for you to generate, store, or rotate**.

### 2. WHY we are doing it
This is the **most production-recommended** authentication method for Azure-to-Azure connections wherever it's supported, precisely because it eliminates the entire class of problems seen in subtopics 8 and 9: no key to leak, no secret to expire, nothing to rotate, nothing to accidentally commit to git. Microsoft's own security guidance, and most real engineering teams' internal standards, treat "use Managed Identity wherever the connector supports it" as the default instruction, falling back to Service Principal only when Managed Identity genuinely isn't supported (e.g., cross-tenant scenarios), and falling back to Account Key/SAS only for legacy or non-Azure-AD-aware systems.

### 3. WHERE ELSE it applies
- Managed Identity is a **platform-wide Azure feature**, not ADF-specific — Azure Functions, App Service, Logic Apps, Azure VMs, and Synapse pipelines can all be given a Managed Identity and authenticate to other Azure resources the exact same way.
- The equivalent pattern in AWS is an **EC2 Instance Profile / IAM Role attached to a resource** (no access keys baked into the instance); in GCP it's a **Service Account attached directly to a Compute Engine instance or Cloud Function**. This "the platform itself has an identity, no stored secret required" pattern is considered current best practice across all three major clouds.

### 4. HOW to build it step by step

**Step 1 — confirm/enable ADF's Managed Identity (it's usually on by default, but verify):**
1. Portal → your Data Factory `adf-learning-dev` → left nav **Managed identities** (or, in some Portal layouts, under **Settings**).
2. Confirm **System assigned** is **On**. If it's off, switch it on and Save.
3. Note the **Object (principal) ID** shown here — this is ADF's own identity in Azure AD, distinct from any human user or the Service Principal you made in subtopic 9.

**Step 2 — grant that identity a role on the target resource (identical pattern to subtopic 9, just a different identity being granted access):**
1. Portal → `stadflearningdev` storage account → **Access control (IAM)** → **+ Add** → **Add role assignment**.
2. Role: **Storage Blob Data Reader**.
3. Assign access to: **Managed identity** → **+ Select members** → Managed identity type: **Data Factory (V2)** → select `adf-learning-dev`.
4. Review + assign.

**Linked Service:**
1. Manage → Linked services → **+ New** → search "**Azure Data Lake Storage Gen2**" → Continue.
2. Name: `LS_ADLS_stadflearningdev_MI`.
3. **Authentication method**: **System Assigned Managed Identity**.
4. Notice there is **no Client ID, no secret, no tenant field to fill in at all** — that absence is the entire point of this method.
5. Test connection → Create.

### 5. EDGE CASES & gotchas
- **"Test connection succeeds" can still fail minutes later on first real pipeline run** if the IAM role assignment hasn't finished propagating — same propagation-delay caveat as subtopic 9, but people are more surprised by it here because there's no credential to double-check, so the instinct to "just re-check the password" doesn't apply; the fix is simply to wait a few minutes and retry.
- **System-Assigned vs User-Assigned Managed Identity**: this subtopic used **System-Assigned** (tied 1:1 to this specific Data Factory, deleted automatically if the factory is deleted). A **User-Assigned** Managed Identity is a standalone Azure resource that can be **shared across multiple Data Factories/services** and persists independently — relevant once you're managing multiple factories (dev/test/prod) and want one consistent identity with consistent role assignments across all of them, rather than re-doing role assignments for each factory's own system identity. Not needed at your current single-factory learning stage, but a very fair interview topic.
- **Not every connector supports Managed Identity.** Non-Azure systems (a third-party REST API, an on-prem SQL Server) have no concept of Azure AD identity at all, so Managed Identity simply isn't an option there — Service Principal or Account Key/SAS/basic-auth remain necessary for those. Know this boundary so you don't waste time hunting for a Managed Identity option on a connector that structurally can't offer one.
- **Interview question**: "Rank Account Key, SAS, Service Principal, and Managed Identity from least to most production-appropriate for an Azure-to-Azure connection, and justify it." — Strong answer: Account Key (full access, static, easily leaked) → SAS (scoped and time-limited, but still a bearer secret that can leak and will eventually expire) → Service Principal (AD-backed identity with RBAC and audit trail, but still has a rotatable secret) → Managed Identity (AD-backed identity, RBAC, audit trail, **and zero credential to manage at all**) — with the caveat that Managed Identity is only usable when both sides of the connection are Azure-AD-aware, which is why Service Principal remains necessary for cross-tenant or non-Azure-AD scenarios.

---

## Module A2 Progress Tracker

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
| 11 | Key Vault-backed secrets in linked services | ⬜ Not started (Part 3) |
| 12 | Self-hosted IR installation & registration | ⬜ Not started (Part 3) |
| 13 | IR sharing across factories | ⬜ Not started (Part 3) |
| 14 | Dataset concept & schema | ⬜ Not started (Part 3) |
| 15 | Parameterized datasets | ⬜ Not started (Part 3) |

**Cleanup reminder before you stop for now:**
- If you created the Databricks workspace and only ever used "New job cluster" (never launched an interactive cluster), there is nothing running to pause — job clusters self-terminate. Confirm this under Databricks workspace → **Compute** tab — it should show no active clusters.
- The SAS token and Service Principal secret you generated in subtopics 8–9 are not billable, but treat them as live credentials: don't paste them anywhere outside the ADF forms and your (git-ignored, never-committed) local notes.
- SQL DB/Synapse from Part 1: same guidance as given at the end of Part 1 — Serverless SQL DB auto-pauses on its own; Synapse serverless SQL pool has no idle cost.

Mastery Check, recap, practice questions, and the final "you're ready for A3 if..." checklist will still appear at the end of **Part 3**, once subtopics 11–15 are covered — not before.

## Continuation instruction

Paste this back to me when ready:

> Continue Module A2, Part 3 of 3 — cover subtopics 11–15: Key Vault-backed secrets in linked services, Self-hosted IR installation & registration, IR sharing across factories, Dataset concept & schema, Parameterized datasets. Follow the same WHAT/WHY/WHERE/HOW/EDGE CASES structure, same depth, same cost-control and naming-convention rules as Parts 1 and 2. Then close out the full Module A2 Mastery Check (recap of all 15 subtopics, 10–15 unseen scenario-based practice questions, the practice-target mini-pipeline/artifact instructions, and the "ready for A3 if..." checklist), plus the git export/commit/PR steps for the whole module.
