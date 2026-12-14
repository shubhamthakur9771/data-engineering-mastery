# D1. Databricks Platform Fundamentals & Compute

**Target audience:** You already know PySpark and Azure Data Factory (ADF). This guide takes you from "comfortable with Spark code" to "fluent in the Databricks *platform*" — enough for real 2‑YOE data engineering work **and** the Databricks Certified Data Engineer Professional exam.

**Format used for every subtopic:**
- **What** — the concept, in plain language
- **Why** — the problem it solves
- **Where else / how it relates** — links to PySpark, ADF, or other D‑topics you'll study later
- **How to do it** — Databricks Free Edition steps + local PySpark/Jupyter equivalent (or theoretical explanation if it's a paid-tier-only feature)
- **Edge cases / gotchas** — the stuff that trips people up in real projects and in the exam
- **Exam angle** — what the Databricks Data Engineer Professional exam likes to test here

> ⚠️ **About "Databricks Free Edition"**: Since late 2024, Databricks offers a genuinely free **Free Edition** (serverless-only, no credit card, replaced the old time-limited "Community Edition"). It gives you serverless compute, Unity Catalog, notebooks, Jobs, DLT (now called Lakeflow Declarative Pipelines), and SQL warehouses — but **no classic all-purpose/job clusters you configure yourself, no cluster policies you author, no admin console for account-level settings, and no multi-workspace/metastore administration**. Wherever a feature needs classic clusters or account-admin access, this guide tells you explicitly and gives you the local PySpark equivalent so the *concept* still sticks.

---

## 0. Mental Model First: What Even *Is* Databricks?

**What:** Databricks is a managed platform built around Apache Spark (plus Delta Lake, Unity Catalog, MLflow, and orchestration) that runs on top of a cloud provider (AWS, Azure, GCP). Azure's flavor is literally called **Azure Databricks** — a first-party Azure service.

**Why it exists:** Running Spark yourself means provisioning VMs, installing Spark, managing YARN/Kubernetes, patching, securing, monitoring — undifferentiated heavy lifting. Databricks abstracts all of that into "click compute, write code."

**Where else this connects:**
- If you've used **ADF**, think of Databricks as replacing the "compute" that ADF's *Databricks Notebook activity* or *Mapping Data Flow* (Spark under the hood) calls out to. ADF = orchestrator; Databricks = the heavy compute + storage engine. In modern Azure architectures, ADF (or Azure Data Factory's cousin, **Azure Synapse Pipelines**, or increasingly **Databricks Workflows itself**) triggers a Databricks job/notebook as an activity.
- Plain PySpark on your laptop = same Spark APIs, but you manage the "cluster" (which is just your one machine) and there's no Unity Catalog, no collaborative notebooks, no managed Delta optimizations like auto-compaction.

**Two control planes (important, testable):**
- **Control Plane** — Databricks-managed (in Databricks' own cloud account): workspace UI, notebooks source, job scheduler, cluster manager APIs, Unity Catalog metadata.
- **Data Plane** — lives in *your* cloud account (your Azure subscription): the actual VMs (clusters), and by default your data in cloud storage (ADLS Gen2/S3/GCS). This separation is why Databricks can say "your data never leaves your cloud account" for classic compute. Serverless compute uses a Databricks-managed data plane instead (with strong isolation), which is *why* Free Edition can offer compute without you touching cloud infra at all.

**Edge case:** People confuse "workspace" with "account." A **Databricks Account** (account console, account-admin level) can own **multiple workspaces** (e.g., dev/test/prod workspaces, one per region). Free Edition gives you one workspace tied to a personal account with limited account-console access.

---

## 1. Databricks Workspace Layout

### What
The **Workspace** is the web UI you land in after login. Key left-sidebar areas:

| Area | Purpose | ADF analogy |
|---|---|---|
| **Workspace / Home / Repos** | Folder tree holding notebooks, files, folders (like a file system for code) | ADF "Author" pane's pipeline/dataset tree |
| **Catalog** | Unity Catalog browser — catalogs → schemas → tables/views/volumes/functions | ADF Linked Services + Datasets combined, but it's a real governed catalog |
| **Workflows** | Jobs, Lakeflow (Delta Live) Pipelines, job runs, triggers | ADF Pipelines + Triggers |
| **Compute** | Clusters, SQL warehouses, pools, policies | Azure equivalent: your own VM/Databricks cluster config; ADF has no true analog (ADF's Integration Runtime is the closest — the "compute" ADF uses) |
| **Marketplace / Delta Sharing** | Data sharing across orgs | No ADF analog; closer to Azure Data Share |
| **SQL Editor / Dashboards / Alerts / Queries** | BI-style querying on SQL warehouses | Power BI / Synapse SQL analog |
| **Machine Learning / Experiments (MLflow)** | Model tracking | No ADF analog |
| **Settings / Admin console** | User/group management, account settings (full version needs account-admin) | Azure AD / IAM analog |

### Why
Databricks unifies **code (notebooks/Repos)**, **data (Catalog)**, **compute (clusters/warehouses)**, and **orchestration (Workflows)** in one pane of glass — this is the "Lakehouse Platform" pitch: one platform instead of Data Factory + Databricks + separate BI tool + separate governance tool.

### Where else
- Notebooks in Workspace ≈ your local `.ipynb` files in Jupyter, except they're **stored server-side**, versionable via Git, and shareable/co-editable live (like Google Docs).
- The **Catalog** explorer replaces manually tracking `abfss://...` paths the way you might in ADF linked services.

### How to do it
- **Free Edition:** Fully available — sidebar looks identical to paid tiers for Workspace, Catalog, Workflows, SQL Editor. Admin console is restricted (no account-level billing/user provisioning UI beyond your own single-user setup).
- **Local Jupyter:** There's no "workspace" concept — it's literally your OS folder structure. Mentally map: `~/projects/my_pipeline/notebooks/` ≈ a Databricks Workspace folder; a local `data/` folder with parquet/csv ≈ your Catalog (minus governance).

### Edge cases
- Workspace folders have **two roots**: your personal `Users/<you>@x.com/` (private by default) and `Shared/` or `Workspace/Shared` (team-visible). New joiners often save critical pipelines under their personal folder — if that user is deactivated, dependent jobs can break (permissions cascade). **Best practice: production assets live in `Shared/` or better, a Git folder tied to a service principal, never a personal folder.**
- Folder names and notebook names support Unicode/spaces, but **industry convention** is `snake_case` or `kebab-case` with numeric prefixes for ordering, e.g. `01_bronze_ingest_orders.py`, `02_silver_clean_orders.py`.

### Exam angle
Professional exam expects you to know *where* an artifact should live for a well-governed production pipeline (Git folder + Shared, not personal Workspace folder), and the control-plane/data-plane split conceptually.

---

## 2. Unity Catalog (UC) Metastore Overview

### What
**Unity Catalog** is Databricks' centralized governance layer for data & AI assets. Hierarchy (memorize this — it's tested constantly):

```
Metastore (one per region, account-level)
 └── Catalog                     (like a "database of databases")
      └── Schema (= database)    (same word Spark/Hive uses for "database")
           └── Table / View / Volume / Function / Model
```

So a fully qualified object name is **3-level**: `catalog.schema.table` — e.g. `retail_prod.sales.orders_silver`. This is a *huge* departure from plain Hive metastore's 2-level `database.table`.

### Why
Before UC, each workspace had its own **Hive Metastore** (siloed), permissions were per-workspace and coarse (table ACLs bolted on), and there was no single audit trail or lineage across workspaces. UC gives you:
- **One metastore per region**, attached to many workspaces → consistent governance across dev/test/prod workspaces.
- **Fine-grained access control**: GRANT/REVOKE SQL statements down to catalog/schema/table/row/column level.
- **Automatic lineage** (table → table, column → column) captured from Spark/SQL execution.
- **Centralized audit logs** of every query/access.
- **Volumes** — governed access to non-tabular files (see §10).
- **Delta Sharing** — share data outside your org without copying it.

### Where else this connects
- Like Azure's **Purview / Microsoft Fabric OneLake governance**, but native to Databricks and enforced at query time, not just cataloged.
- In ADF terms: think of UC as replacing "Linked Service + Dataset + manual permission management" with a governed catalog that Spark enforces natively — no more folder-level ACLs on ADLS as your only security boundary.
- Plain local PySpark has **no catalog at all** by default — you just read/write paths. If you use `spark.sql("CREATE TABLE ...")` locally, PySpark falls back to a lightweight embedded **Hive Metastore** (`derby` DB) — single level `database.table`, no governance.

### How to do it
- **Free Edition:** Ships with UC enabled by default — you get a personal metastore auto-provisioned, a default catalog (usually `workspace`), and you can create your own catalogs/schemas (subject to Free Edition quota limits — typically capped storage & a few catalogs).
  ```sql
  CREATE CATALOG IF NOT EXISTS retail_dev;
  CREATE SCHEMA IF NOT EXISTS retail_dev.bronze;
  CREATE TABLE retail_dev.bronze.orders (...);
  GRANT SELECT ON TABLE retail_dev.bronze.orders TO `some_user@example.com`;
  ```
- **Metastore creation itself, cross-workspace attach, storage-credential/external-location setup** is an **account-admin, paid-workspace** operation — not available to configure from scratch in Free Edition (it's pre-provisioned for you). Understand it theoretically:
  1. Account admin creates a **Storage Credential** (IAM role / Azure Managed Identity / Service Principal with access to a storage account).
  2. Creates an **External Location** = storage credential + a specific ADLS/S3 path.
  3. Creates the **Metastore**, assigns it to workspace(s) in a region.
  4. Creates **Catalogs** bound to a *managed location* (where managed tables physically live) or lets tables be **external** (pointing at any External Location).
- **Local PySpark equivalent:** No true UC. Simulate the *shape* of governance by structuring your local warehouse directory as `warehouse/<catalog_sim>/<schema>.db/<table>/` and just being disciplined about 3-part naming in code/comments. For real practice with GRANT statements, you need an actual Databricks workspace (Free Edition is enough).

### Edge cases
- **Managed vs External tables** (tested heavily):
  - *Managed table*: Databricks manages both metadata **and** the underlying files. `DROP TABLE` deletes the data too.
  - *External table*: Databricks manages metadata only; files live at a path you specify (`LOCATION 'abfss://...'`). `DROP TABLE` removes metadata but **leaves files on disk** — a common source of "I dropped the table but my storage bill didn't go down" confusion, and conversely a common *safety net* for accidental drops.
- Object names cannot start with a catalog reference of `hive_metastore` unless you're intentionally reading the legacy workspace-local Hive Metastore (UC lets you browse it read-only under the special catalog literally named `hive_metastore` for migration purposes).
- **Three-level namespace collisions**: If you `USE CATALOG x; USE SCHEMA y;` and then reference a bare table name, resolution follows current catalog/schema context — exactly like `USE DATABASE` in plain Spark SQL but one level deeper. Forgetting to set catalog context is the #1 "table not found" bug for people migrating from Hive-metastore-only Spark.
- Unity Catalog **does not support all data types /connectors identically** across regions/cloud — check docs before assuming feature parity between AWS/Azure/GCP Databricks.
- **Case sensitivity**: catalog/schema/table names are stored lower-cased by convention; UC identifiers are case-insensitive but case-preserving depending on object type — don't rely on case to distinguish two tables.

### Exam angle
- Know the 3-level namespace cold.
- Know Managed vs External table behavior on `DROP TABLE`, `CREATE TABLE ... LOCATION`, and what happens if you `CREATE TABLE` without `LOCATION` (becomes managed, stored under the catalog/schema's managed storage location).
- Know the object hierarchy for `GRANT`: you can grant `USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY`, `CREATE`, etc., and privileges are **hierarchical** (schema-level grant doesn't automatically imply catalog-level `USE CATALOG` — that must be granted too, a very common exam trick).

---

## 3. Databricks Runtime (DBR) Versions

### What
**Databricks Runtime (DBR)** is the pre-built, optimized software image that runs on your cluster's VMs: Ubuntu + JVM + a specific Apache Spark version + Databricks-proprietary optimizations (Delta Lake, Photon, I/O connectors, auto-tuning, security patches) + common Python/ML libraries pre-installed.

Naming pattern: `<major>.<minor>` e.g. `15.4 LTS`, `16.4 LTS`, plus flavor suffixes:
- **Standard DBR** — general purpose (includes Spark + Delta).
- **DBR ML** — adds pre-installed ML libraries (scikit-learn, TensorFlow, XGBoost, MLflow tuned versions, GPU drivers for GPU instance types).
- **DBR Photon** — Photon-enabled (see §16) — actually a checkbox/flag alongside any recent standard DBR, not a separate version line historically, but exam material still refers to "Photon runtime."
- **LTS (Long Term Support)** — versions Databricks patches/supports for an extended period (typically ~2 years); recommended for **production** because APIs won't shift under you.
- **Non-LTS / latest** — newer features faster, shorter support window, higher change risk — better for **dev/experimentation**.

### Why
Pinning a DBR version pins your Spark version + library versions + behavior — critical for reproducibility. It's Databricks' answer to "which Spark/Python/Scala/Delta version am I even running," bundling this into one selectable dropdown instead of you managing a `requirements.txt`/JVM manually.

### Where else
- Directly analogous to choosing a **Docker base image tag** for reproducible environments, or an ADF Integration Runtime's version (though ADF IR version is far less consequential — Databricks DBR choice changes actual query behavior, available SQL functions, Delta protocol features, default configs, etc.)
- Local PySpark: you install a specific `pyspark==X.Y.Z` pip package — that IS your "DBR equivalent" for Spark engine version, but you don't get Photon, Databricks I/O connectors, or the ML runtime's curated library set; you manage your own `requirements.txt`/conda env instead.

### How to do it
- **Free Edition:** Uses **serverless compute only**, so you don't pick a DBR version yourself — Databricks manages and auto-upgrades the serverless runtime behind the scenes (there's a "serverless environment version" concept instead, roughly analogous). Classic cluster creation (where you explicitly choose DBR from a dropdown) is **not available** in Free Edition.
- **Local:** `pip install pyspark==3.5.x` to roughly match a given DBR's underlying Spark version. Check the DBR release notes table (Databricks docs) to map DBR version → Spark version, e.g. DBR 15.4 LTS → Spark 3.5.0, DBR 13.3 LTS → Spark 3.4.1, etc. Match this when you want your local dev environment to behave like a specific target DBR.

### Edge cases
- **Upgrading DBR can silently change query results** — e.g., stricter ANSI SQL mode became default in newer DBR/Spark versions (arithmetic overflow now throws instead of silently overflowing/nulling). Always test on a non-LTS/staging cluster before bumping production LTS versions.
- **Deprecated/EoS (End of Support) runtimes** stop receiving security patches — a compliance finding in enterprises; part of platform hygiene.
- Mixing **DBR ML** and non-ML for the same workload team causes "works on my cluster" bugs — a library present in ML runtime may be missing on standard runtime.
- **GPU workloads require a matching GPU-enabled DBR ML** image + GPU instance type; picking a non-GPU runtime on a GPU VM wastes the GPU.

### Exam angle
Know that LTS = production-safe, know that DBR bundles Spark+Delta+Photon+libraries as one versioned unit, and know that Spark behavior (e.g., ANSI mode defaults) can differ across DBR versions — this shows up in "why did this query behave differently after upgrade" scenario questions.

---

## 4. Cluster Types: All-Purpose, Job, SQL Warehouse

### What
Three distinct **compute** categories, each billed/optimized differently:

| Type | Used for | Lifecycle | Billing | Who starts it |
|---|---|---|---|---|
| **All-Purpose Cluster** | Interactive dev in notebooks, ad-hoc exploration, multiple people attaching simultaneously | Manually started/stopped or auto-terminates after idle timeout | Higher DBU rate (interactive tier) | A person clicks "Start," or auto-starts when a notebook attaches |
| **Job Cluster** | Running a scheduled/triggered **Job** (production pipeline) | Spins up right before the job runs, terminates immediately after — **ephemeral** | Lower DBU rate (job/automated tier) — this is the cost-optimized choice | The Jobs scheduler, automatically |
| **SQL Warehouse** (Classic / Pro / **Serverless**) | Running SQL queries from SQL Editor, BI tools (Power BI, Tableau), dashboards, alerts | Auto starts/stops per query traffic; serverless flavor starts in seconds | Its own DBU rate; Serverless SQL is usually most convenient | Query/dashboard load triggers it |

### Why
Separating these lets Databricks (a) charge less for unattended/automatable workloads (Job clusters, Serverless SQL) than for "a human is sitting there exploring" workloads (All-Purpose), and (b) let each workload type auto-tune (SQL Warehouses are Photon-accelerated and tuned purely for SQL, not general Python/Scala jobs).

### Where else
- **All-Purpose cluster** ≈ your local Jupyter kernel — a machine you attach to, run cells against, and shut down when done.
- **Job cluster** ≈ ADF's "spin up compute, run pipeline, tear down" model — actually if you've used ADF's Databricks-linked-service integration with "New Job Cluster" configuration, that's *literally* this same concept exposed through ADF.
- **SQL Warehouse** ≈ conceptually similar to Azure Synapse's dedicated/serverless SQL pool, or a managed Presto/Trino endpoint — optimized purely for SQL analytics, not general-purpose Spark code.

### How to do it
- **Free Edition:** You get **Serverless compute** for notebooks/jobs (functionally replacing All-Purpose & Job clusters, but you don't configure node types/autoscaling yourself — Databricks handles it) and a **Serverless SQL Warehouse** you can start with one click. You **cannot** create classic All-Purpose or Job clusters with custom instance types/autoscaling ranges — that UI is gated to paid workspaces with cloud billing attached.
- **Local PySpark/Jupyter:**
  ```python
  from pyspark.sql import SparkSession
  spark = (SparkSession.builder
           .master("local[*]")          # simulates "all-purpose single node" cluster
           .appName("dev_all_purpose_equivalent")
           .getOrCreate())
  ```
  There's no "Job cluster" distinction locally — every run is like an all-purpose cluster session; you approximate "ephemeral job cluster" behavior by spinning up a fresh `SparkSession`, running your script end-to-end via `spark-submit`, and letting the process exit (`spark.stop()`), which tears down resources — this mirrors a Job cluster's "start, run, terminate" lifecycle.
  ```bash
  spark-submit --master local[*] my_etl_job.py
  ```

### Edge cases
- Attaching a **notebook with production DDL/DML to an All-Purpose cluster and scheduling that same notebook as a Job still triggers creation of an ephemeral Job cluster by default** unless you explicitly configure the Job to run on an existing All-Purpose cluster — doing the latter is an **anti-pattern** in production (mixes interactive + scheduled workloads, no cost isolation, no clean restart state) but is common in mistakes junior engineers make. Exam will test "what's wrong with this job config."
- **Idle All-Purpose clusters left running are the #1 cost leak** in real orgs — always confirm auto-termination (e.g., 30–60 min idle) is set.
- SQL Warehouses have **Classic, Pro, Serverless** tiers with different feature sets (Pro adds predictive I/O / query result caching improvements; Serverless removes the cold-start wait). Feature differences are periodically updated — check current docs before the exam if this is emphasized.
- A **Job** can define **multiple tasks**, each optionally on a **different cluster** (or a shared job cluster reused across tasks) — a subtlety covered more in the Workflows topic (§14) but rooted here.

### Exam angle
- Distinguish "who pays what" — Job clusters and Serverless are the cost-efficient, production-recommended choice; All-Purpose is for interactive development only.
- Know that a Job **can** reuse one job cluster across multiple tasks (to avoid repeated spin-up costs) vs. giving each task its own ephemeral cluster (better isolation, slower/costlier).

---

## 5. Cluster Policies

### What
A **Cluster Policy** is an admin-defined JSON ruleset that constrains what configurations users are allowed to pick when creating a cluster — e.g., "only allow `Standard_DS3_v2` instance types," "cap max workers at 8," "force auto-termination ≤ 45 min," "force a specific DBR family," "hide the 'no isolation shared' access mode." Users pick from a dropdown of pre-approved policies instead of a blank config form.

### Why
Prevents cost blowouts (someone spins up a 64-node GPU cluster "just to test something"), enforces security baselines (mandatory tagging for chargeback, mandatory access mode, disallowed instance types for compliance), and simplifies the cluster-creation UI for non-admin users (they just pick "Data Engineering — Small" instead of configuring 20 fields).

### Where else
- Conceptually like **Azure Policy** applied to VM SKUs/regions in a subscription, or **ADF's Integration Runtime size limits** an org might standardize on — governance-as-config rather than governance-as-tribal-knowledge.

### How to do it
- **Free Edition:** Cluster policies are an **account/workspace-admin, classic-compute feature** — since Free Edition doesn't expose classic cluster creation to you at all, you won't see/manage policies. **Theoretical understanding is what matters for the exam and for describing this in an interview**:
  ```json
  {
    "spark_version": {
      "type": "fixed",
      "value": "15.4.x-scala2.12"
    },
    "node_type_id": {
      "type": "allowlist",
      "values": ["Standard_DS3_v2", "Standard_DS4_v2"]
    },
    "autotermination_minutes": {
      "type": "range",
      "minValue": 10,
      "maxValue": 60,
      "defaultValue": 30
    },
    "custom_tags.team": {
      "type": "fixed",
      "value": "data-engineering"
    }
  }
  ```
- **Local:** No equivalent — this is purely a platform governance feature. Just know the JSON shape and policy attribute types (`fixed`, `allowlist`, `range`, `regex`, `forbidden`) for the exam.

### Edge cases
- Policies can be layered: a user might have access to multiple policies and choose which to apply at cluster-creation time; the **most restrictive applicable constraint wins** where they overlap on the same field.
- A policy can **hide** fields entirely (not just restrict values), simplifying the UI further — e.g., hiding "instance type" entirely and fixing it, so a business analyst never even sees infrastructure knobs.
- Cluster policies also control **cost-related guardrails** like max DBUs/hour via `"cluster_type"` and spot-instance settings — important for FinOps scenario questions.

### Exam angle
Know policy JSON attribute types and that policies are the mechanism for **cost governance + compliance** at scale, distinct from Unity Catalog (which governs *data* access, not *compute* config).

---

## 6. Autoscaling

### What
**Autoscaling** lets a cluster automatically add/remove **worker nodes** between a configured min and max, based on current workload (pending tasks/shuffle pressure), rather than running a fixed-size cluster.

Two flavors relevant to the exam:
- **Classic cluster autoscaling** — Databricks' own algorithm watches task backlog and scales workers up/down (with a scale-down delay to avoid thrashing).
- **Optimized/Enhanced Autoscaling** (used by Lakeflow Declarative Pipelines/DLT) — more aggressive, workload-aware scaling tuned for streaming/pipeline patterns, including scale-**down** even under load if tasks are small, and graceful node decommissioning (waits for shuffle data to be consumed before removing a node, avoiding recompute).

### Why
Fixed-size clusters waste money during idle/low-load periods and bottleneck during spikes. Autoscaling matches spend to actual demand — critical for variable batch workloads (e.g., month-end processing 10x normal volume).

### Where else
- ADF's Integration Runtime doesn't autoscale the same way; the closer analogy is **Azure VM Scale Sets** or **AKS cluster autoscaler** — add/remove nodes based on load.
- Locally, `local[*]` uses all your CPU cores as fixed "workers" — no scaling concept; you *are* the fixed-size cluster.

### How to do it
- **Free Edition (Serverless):** Autoscaling is handled **invisibly** by Databricks-managed serverless compute — you don't set min/max workers; Databricks scales instantly and transparently, and you're billed by actual usage (DBU-seconds), not by a fixed cluster shape.
- **Classic cluster (paid tiers), conceptually:**
  ```
  Min Workers: 2
  Max Workers: 8
  ```
  UI/API config when creating a cluster; the Clusters API field is `autoscale: {min_workers, max_workers}` vs a fixed `num_workers`.
- **Local:** No true equivalent — you could simulate the *idea* by adjusting `local[N]` core count between runs, but there's no dynamic mid-job scaling on a laptop.

### Edge cases
- Autoscaling **adds latency** during scale-up (new nodes take time to join) — for very short, latency-sensitive jobs, a fixed-size cluster can actually finish faster/cheaper than waiting for autoscale-up.
- **Streaming jobs** historically didn't autoscale as gracefully as batch (structured streaming micro-batches have steady, not bursty, load) — Enhanced Autoscaling in DLT/Lakeflow specifically improved this.
- Scale-down is **conservative by design** (a cool-down period) to avoid "flapping" (scale down, immediately need to scale back up) — don't expect instant scale-down the moment load drops.
- Autoscaling min/max are themselves often constrained by a **Cluster Policy** (see §5) — a common combined exam scenario: "policy caps max_workers at 4, user requests autoscale up to 10 → capped at 4."

### Exam angle
Know the min/max worker config shape, know Enhanced Autoscaling is DLT/Lakeflow-specific and graceful about not losing shuffle state on scale-down, and know serverless compute removes this concern entirely by abstracting nodes away.

---

## 7. Cluster Access Modes (Single-User, Shared, No-Isolation)

### What
**Access Mode** determines *who can attach* to a cluster and *what security/isolation guarantees* apply, especially for Unity Catalog enforcement:

| Access Mode | Who can use | Languages | UC enforcement | Notes |
|---|---|---|---|---|
| **Single User** | One specific user or service principal | Python, SQL, Scala, R | Full UC support | Best for scheduled jobs run as a service principal, or personal dev clusters |
| **Shared** | Multiple users simultaneously | Python, SQL (Scala/R historically limited/unsupported depending on DBR) | Full UC support, with **per-user process isolation** so one user can't see another's data/credentials in memory | Best for team clusters where several people attach to the same cluster to save cost, while still getting individual data governance |
| **No Isolation Shared** (legacy "Shared" pre-UC-hardening) | Multiple users | All | **No UC fine-grained enforcement** (or limited) — effectively trusts all attached users equally | Legacy/being phased out; a security smell if used with sensitive UC-governed data |

### Why
Multi-tenant clusters (several people or jobs sharing one cluster for cost efficiency) create a security problem: how do you stop User A's Spark job from reading User B's credentials or data out of shared cluster memory? Access modes exist specifically to let Databricks safely multiplex UC-governed workloads on shared infrastructure.

### Where else
- Analogous to **process isolation / multi-tenancy security** concepts generally (think: containers with separate namespaces vs. everyone running as root in the same VM).
- No direct ADF analog — ADF doesn't have a "cluster" users attach to in this sense.

### How to do it
- **Free Edition:** Serverless compute is inherently strongly isolated per-user/per-session (Databricks manages this for you); you don't pick an access mode explicitly — it's handled by the platform.
- **Classic clusters (paid), conceptually:** chosen from a dropdown at cluster-creation: "Single user access" (pick a user/service principal) vs "Shared" vs legacy "No isolation shared" (often hidden/disabled by policy in UC-mature workspaces).
- **Local:** No equivalent — single-machine dev has no multi-tenant isolation concern by definition (you're the only "user").

### Edge cases
- **Job clusters running as a service principal should use Single User access mode** bound to that service principal — this is the recommended production pattern (least privilege, clear audit trail of "which identity ran this").
- Some libraries/init scripts behave differently or are **restricted on Shared clusters** (e.g., certain unsafe JVM operations, arbitrary file system access) because of the isolation sandboxing — a job that works fine on Single User might fail or need adjustment on Shared.
- **Scala is not supported (or has limited support) on Shared access mode** in many DBR versions — a classic "why won't my Scala UDF run" ticket.
- Structured Streaming with certain sinks/sources and some legacy RDD APIs can have **restrictions on Shared clusters** — check DBR release notes when migrating workloads to Shared mode.

### Exam angle
Know which access mode is **required** for UC to fully enforce fine-grained ACLs (Single User & Shared — not No Isolation Shared), and know Single User is the right choice for a job running as a service principal.

---

## 8. Notebooks & Magic Commands

### What
A **Databricks Notebook** is a cell-based, multi-language, collaboratively-editable document (like Jupyter, but server-hosted, with built-in versioning, comments, and scheduling). Default language is set per-notebook, but **magic commands** let you mix languages per cell:

| Magic | Purpose |
|---|---|
| `%python` | Run cell as Python regardless of notebook's default language |
| `%sql` | Run cell as Spark SQL; results render as a table with built-in chart UI |
| `%scala` | Run cell as Scala |
| `%r` | Run cell as R |
| `%md` | Render cell as Markdown (documentation cells) |
| `%sh` | Run a shell command on the driver node |
| `%fs` | Shorthand for `dbutils.fs` filesystem commands, e.g. `%fs ls /Volumes/...` |
| `%run ./other_notebook` | Execute another notebook **in the same session/context** (variables/functions become available) — different from calling it as a Job task |
| `%pip install <pkg>` | Install a Python package into the notebook's REPL session |

### Why
Real ETL work mixes SQL (great for set-based transforms, ad-hoc exploration) with Python (great for orchestration logic, complex UDFs, calling APIs) with Markdown (documentation) with shell (one-off file ops) — magics let you do all of this in one collaborative document without context-switching tools, which is a huge productivity gain over separate `.py`/`.sql` files.

### Where else
- Direct parallel to **Jupyter's own IPython magics** (`%%bash`, `%%time`, `%load_ext`) — same philosophy, Databricks extended it with platform-aware magics (`%fs`, `%run`).
- `%sql` cells producing an interactive chart is roughly like doing `df.toPandas().plot()` locally, but zero-code.

### How to do it
- **Free Edition:** All magics work identically — this is a core, fully-available feature.
- **Local Jupyter equivalent:**
  ```python
  # %python -> just default, nothing needed
  # %sql -> no native magic; use:
  spark.sql("SELECT * FROM my_table").show()
  # or install a helper: %load_ext sql (via ipython-sql) for ad-hoc SQL magics
  # %md -> use a Markdown cell (Jupyter has this natively, no % needed)
  # %sh -> Jupyter's native `!` shell escape, e.g. `!ls -la`
  # %fs -> no direct equivalent; use Python's os/pathlib or dbutils shim (see §12)
  # %run -> Jupyter's `%run other_notebook.ipynb` magic (same name!) works similarly
  # %pip install -> works identically in Jupyter (it's a real IPython magic both platforms share)
  ```

### Edge cases
- `%run` shares the **entire execution context** (variables, imports, functions) with the calling notebook — this is fundamentally different from triggering another notebook as a **Job task**, which runs in an **isolated** job/task context and can only pass data back via `dbutils.notebook.exit()` return values, widgets/parameters, or external storage. Mixing these two integration patterns up is a common real-world and exam mistake.
- `%run` **must be its own cell** with nothing else in that cell, and the path is relative to the current notebook's location (or absolute Workspace path) — it cannot be parameterized dynamically at runtime the way `dbutils.notebook.run()` can (which accepts a `timeout` and a `params` dict and returns a job-like execution you can retry/monitor).
- `%pip install` **restarts the Python process** on the cluster (clears in-memory Python state on that node) — installing mid-notebook after you've already created important Python variables can silently wipe them; best practice is `%pip install` as the very first cell.
- Notebook cells share a **single Spark session/context per attached cluster**, but **not** automatically across different notebooks unless explicitly passed — don't assume a DataFrame defined in Notebook A exists in Notebook B just because they're in the same workspace.

### Exam angle
The **`%run` vs Job task (`dbutils.notebook.run` / multi-task Job)** distinction is a classic exam question: know that `%run` = shared context/import-style reuse (like importing a Python module), while Job-orchestrated notebook calls = isolated, parameterized, monitorable, retryable steps.

---

## 9. Repos / Git Folders

### What
**Git folders** (formerly branded "Repos") let you clone a Git repository (GitHub, GitLab, Bitbucket, Azure DevOps) directly into the Databricks Workspace, so notebooks/files under version control live and run natively in Databricks, with UI support for branch switching, pull, commit, push, and diff — all from the Databricks UI, no local Git client required (though you can still use local Git too, since it's just files).

### Why
Before this, "version control" in Databricks meant exporting notebooks manually or using the old fragile Git integration bolted onto individual notebooks. Git folders make Databricks a first-class citizen in standard software engineering CI/CD practices: PR reviews, branching strategy (main/dev/feature branches), and automated deployment (e.g., a CI pipeline that deploys the `main` branch's notebooks/Jobs to production via Databricks Asset Bundles — a later topic).

### Where else
- Exactly the same *purpose* as connecting **ADF's "Git configuration"** (ADF also supports GitHub/Azure DevOps integration for pipeline JSON version control) — same philosophy, different artifact type (notebooks vs. ADF pipeline JSON).
- Locally, this is just... using Git normally in your terminal/VS Code with your `.ipynb`/`.py` files — Databricks Git folders essentially bring that same workflow into the browser-hosted workspace.

### How to do it
- **Free Edition:** Fully supported — go to Workspace → create a Git folder → paste a repo URL → authenticate (personal access token or OAuth, depending on provider) → clone.
  ```
  Workspace > Create > Git folder > https://github.com/you/your-repo.git
  ```
- **Local:** Standard `git clone`, `git checkout -b feature/x`, `git add/commit/push`, then open the repo folder in Jupyter/VS Code as usual. The *concept* transfers 1:1; only the hosting UI differs.

### Edge cases
- Git folders in Databricks have a **file size / repo size limit** and historically had limits on **number of files per repo** — very large monorepos may need sparse checkout.
- Notebooks stored as `.py`/`.sql`/`.scala`/`.r` files with special `# Databricks notebook source` header comments (or `.ipynb` format) round-trip between the Databricks UI's cell view and plain-text Git diffs — but **`.ipynb` notebooks with cell outputs saved can create noisy diffs** (output/metadata changes every run); best practice is to strip outputs or use the `.py`-with-`# COMMAND ----------` cell-marker format, which diffs cleanly like normal source code.
- Git folder operations (pull/push/branch) in the UI act on **your personal credentials/token** by default; production CI/CD instead uses a **service principal + Databricks Asset Bundles (DABs)** or REST API in a pipeline (e.g., GitHub Actions, Azure DevOps Pipelines) — don't confuse "I can click pull in the UI" with "this is how production deployments actually happen."
- Committing **secrets/credentials in plaintext inside a notebook cell** and pushing to Git is a real, common, and exam-relevant anti-pattern — this is *why* `dbutils.secrets` (§12) exists.

### Exam angle
Know Git folders support standard Git operations from the UI, understand the clean-diff `.py` notebook format vs `.ipynb`, and know that production CI/CD for Databricks assets uses Databricks Asset Bundles / REST APIs, not manual UI clicking.

---

## 10. DBFS vs Volumes

### What
Two different ways Databricks lets you access **file-system-like storage** from a cluster:

- **DBFS (Databricks File System)** — a legacy abstraction layer mounted at `/dbfs` (or accessed via `dbfs:/` paths) on every cluster, backed by a cloud storage bucket Databricks manages per workspace (`dbfs:/` root) plus support for **mounting** external cloud storage (`dbfs:/mnt/...`) using storage credentials configured at the workspace level (not governed by Unity Catalog's fine-grained ACLs — it's workspace-wide, coarse).
- **Volumes (Unity Catalog Volumes)** — the modern, UC-governed way to access **non-tabular files** (raw CSVs/JSON/images/ML artifacts/checkpoints) with the same `catalog.schema.volume_name` governance, GRANT/REVOKE, and audit-logging as tables. Path format: `/Volumes/<catalog>/<schema>/<volume>/path/to/file`.

| Aspect | DBFS (root & mounts) | UC Volumes |
|---|---|---|
| Governance | Workspace-level, coarse; mounts often bypass UC ACLs entirely | Full UC fine-grained GRANT/REVOKE, audit, lineage |
| Recommended for new work? | **No — being deprecated/discouraged**, esp. `dbfs:/mnt` mounts | **Yes — current best practice** |
| Access from Shared clusters w/ UC | Mounts can behave inconsistently / be blocked | Fully supported, designed for this |
| Managed vs External | DBFS root is Databricks-internal storage | Volumes can be **Managed** (Databricks-owned location) or **External** (your own storage path), same concept as tables |
| Path style | `dbfs:/...` or `/dbfs/...` | `/Volumes/catalog/schema/volume/...` |

### Why
DBFS mounts were a huge early convenience (one mount, every cluster/user in the workspace could reuse the path) — but that convenience *is* the security flaw: a mount's underlying credential is workspace-wide, so **any user on any cluster could read data via the mount regardless of their actual UC permissions**, completely undermining fine-grained governance. Volumes fix this by making file access go through the same UC permission model as tables.

### Where else
- DBFS mount ≈ the old habit (in ADF/Synapse world) of hardcoding a storage account connection string/SAS token once and letting everyone reuse it — convenient, insecure.
- Volumes ≈ conceptually like Azure ADLS **RBAC/ACLs scoped per folder**, but managed through Databricks' own governance UI/SQL instead of the Azure Portal — and, crucially, works the same way regardless of cloud (AWS/Azure/GCP) since it's a Databricks-native abstraction, not a passthrough of cloud-native IAM.
- Local PySpark: there's no DBFS or Volumes at all — you just use your local filesystem paths (`/home/you/data/...` or Windows `C:\...`) directly with `spark.read.csv("file:///home/you/data/orders.csv")`. To simulate the *governance idea*, you'd manually organize folders per "team" and set OS-level file permissions — a crude, unscaled analog.

### How to do it
- **Free Edition:**
  ```sql
  -- Create a managed volume (Databricks manages the storage location)
  CREATE VOLUME IF NOT EXISTS retail_dev.bronze.raw_files;
  ```
  ```python
  # Write/read files via a Volume path
  dbutils.fs.cp("file:/tmp/local_orders.csv", "/Volumes/retail_dev/bronze/raw_files/orders.csv")
  df = spark.read.csv("/Volumes/retail_dev/bronze/raw_files/orders.csv", header=True)

  # DBFS root still exists and is usable for scratch/temp work, but avoid it for governed data
  dbutils.fs.ls("dbfs:/")
  ```
  Creating new **mounts** (`dbutils.fs.mount(...)`) against external cloud storage generally requires a **Storage Credential/External Location already configured by an admin**, and in modern UC-first workspaces, mounts are actively **discouraged in favor of Volumes/External Locations** — Free Edition nudges you toward Volumes by default.
- **Local:** Just use plain paths as shown above (`file:///...`). There is no DBFS/Volumes equivalent — note this explicitly in your own project docs so you remember it's a Databricks-only abstraction.

### Edge cases
- Reading/writing **small files very frequently** on DBFS root historically had throughput limits (it's backed by object storage, which has per-request latency, not a true POSIX filesystem) — same caveat applies to Volumes since they're also backed by cloud object storage; **avoid using either as a high-frequency small-file database substitute**.
- `dbutils.fs.mount` and DBFS root paths **do not enforce Unity Catalog table/row/column-level security** — if you use DBFS mounts for governed data, you've effectively created a governance bypass; Databricks now actively discourages and is deprecating broad DBFS mount usage for exactly this reason.
- Volumes have **Managed** vs **External** flavor mirroring tables: dropping a Managed Volume deletes its files; dropping an External Volume only removes the UC pointer.
- `/dbfs/...` (FUSE-mounted local-style path, usable with plain Python `open()`) vs `dbfs:/...` (Spark/dbutils native path) are **two different path syntaxes for the same underlying storage** — mixing them up in Python `open()` vs `dbutils.fs` calls is a classic beginner bug (`open()` needs the `/dbfs/` FUSE-mount style; `dbutils.fs.*` needs `dbfs:/` style). The same FUSE-mount concept applies for `/Volumes/...` paths — they work directly with plain Python `open()` too, unlike raw cloud paths.

### Exam angle
Know Volumes are the current best practice for governed non-tabular file access, know why DBFS mounts are discouraged (governance bypass), and know the Managed/External distinction applies identically to Volumes and Tables.

---

## 11. Widgets

### What
**Widgets** are UI input controls (text box, dropdown, combobox, multiselect) attached to the top of a notebook, letting a user (or a Job invoking that notebook) **parameterize** notebook execution without editing code — e.g., a "start_date" text widget, an "environment" dropdown (dev/test/prod).

```python
dbutils.widgets.text("start_date", "2024-01-01", "Start Date")
dbutils.widgets.dropdown("environment", "dev", ["dev", "test", "prod"], "Environment")

start_date = dbutils.widgets.get("start_date")
env = dbutils.widgets.get("environment")
```

### Why
Lets one generic notebook serve many purposes/environments (reprocess a specific date range, target a specific catalog per environment) — critical for **Job parameterization**: a Job can pass values into a notebook's widgets at trigger time, meaning your ETL logic notebook doesn't need to be edited/duplicated per environment or per backfill run.

### Where else
- Directly analogous to **ADF pipeline parameters** (`@pipeline().parameters.startDate`) — same purpose, different platform. If you've parameterized an ADF pipeline to accept a date range or environment name and pass it down to a Databricks Notebook activity's "Base Parameters," you were feeding a Databricks **widget** from ADF.
- Locally in Jupyter: no native widget-as-pipeline-parameter concept (Jupyter's `ipywidgets` are for interactive UI controls in a running notebook, not for parameterizing scheduled/CLI execution). The equivalent pattern locally is **`argparse`/environment variables** passed to a script via `spark-submit --conf` or CLI args, or `papermill` for parameterized notebook execution.
  ```python
  import argparse
  parser = argparse.ArgumentParser()
  parser.add_argument("--start_date", default="2024-01-01")
  parser.add_argument("--environment", default="dev")
  args = parser.parse_args()
  ```

### Edge cases
- Widget types: `text`, `dropdown`, `combobox` (dropdown + free text), `multiselect` — each returns a **string** from `.get()`, even numeric/date-looking values — **you must cast/parse manually** (`int()`, `datetime.strptime()`), a very common bug source.
- `dbutils.widgets.get("name")` **throws an error if the widget doesn't exist yet** in that notebook session — widgets must be declared (`.text/.dropdown/...`) before `.get()`, and re-running the declaration cell **resets the widget to its default value**, discarding whatever a user typed — an easy way to accidentally lose test input while iterating on a notebook.
- When a **Job** runs a notebook task with parameters, those parameters are injected as widget values automatically — but **only if the widget names match exactly** what the Job's task parameters specify; mismatched names silently fall back to the widget's hardcoded default, which can cause a job to "succeed" while silently processing the wrong data.
- `dbutils.widgets.removeAll()` clears all widgets — useful when restructuring a notebook's parameters, but destructive if run accidentally in a shared/production notebook.

### Exam angle
Know widget types, know that `.get()` always returns strings, and know how Job task parameters map onto notebook widgets by name (this connects directly to the Workflows/Jobs topic).

---

## 12. dbutils (fs, secrets, widgets, notebook)

### What
`dbutils` is a Databricks-only Python/Scala **utility object**, pre-injected into every notebook/cluster session (you never `import` it), exposing platform capabilities that aren't part of standard Spark:

| Submodule | Purpose | Key methods |
|---|---|---|
| `dbutils.fs` | File operations against DBFS/Volumes/mounted cloud storage | `ls`, `cp`, `mv`, `rm`, `mkdirs`, `head`, `mount`, `unmount` |
| `dbutils.secrets` | Read secrets from a **Secret Scope** (Databricks-managed or backed by Azure Key Vault) without exposing raw values in notebook output | `get(scope, key)`, `list(scope)`, `listScopes()` |
| `dbutils.widgets` | Notebook parameterization (§11) | `text`, `dropdown`, `combobox`, `multiselect`, `get`, `getAll`, `remove`, `removeAll` |
| `dbutils.notebook` | Programmatically chain/call other notebooks with isolation | `run(path, timeout_seconds, arguments)`, `exit(value)` |
| `dbutils.library` (legacy) | Install/manage libraries at notebook scope (mostly superseded by `%pip`) | — |
| `dbutils.jobs` (context helpers) | Access job/run/task metadata inside a running job | via `dbutils.notebook.entry_point.getContext()` or the newer `dbutils.jobs.taskValues` (set/get) for passing small values **between tasks** in a multi-task Job |

### Why
Spark itself has no concept of "the Databricks workspace," "secrets," or "chained notebook orchestration" — `dbutils` is the bridge between plain Spark code and Databricks-platform features, letting you write ETL that's genuinely aware of its environment (which environment am I in, what secrets do I need, what upstream task produced what value).

### Where else
- `dbutils.secrets` ≈ ADF's **Linked Service pulling credentials from Azure Key Vault** — same goal (never hardcode secrets in code), different mechanism. In fact, a Databricks **Secret Scope** can be *backed by* an Azure Key Vault directly, unifying both platforms' secret stores.
- `dbutils.fs` ≈ Python's `os`/`pathlib`/`shutil` but cloud-storage-aware and Spark-integrated.
- `dbutils.notebook.run()` ≈ ADF's **"Execute Pipeline" activity** calling a child pipeline and waiting for its result — same "isolated, parameterized, monitorable sub-execution" idea.
- `dbutils.jobs.taskValues` ≈ ADF's practice of one activity's output feeding the next activity's input via `@activity('name').output` — passing small values downstream in an orchestrated pipeline.

### How to do it
- **Free Edition:** All `dbutils` submodules work as-is in notebooks.
  ```python
  # fs
  dbutils.fs.ls("/Volumes/retail_dev/bronze/raw_files/")

  # secrets (create a scope via Databricks CLI or UI first)
  db_password = dbutils.secrets.get(scope="retail-scope", key="sql-db-password")

  # notebook chaining
  result = dbutils.notebook.run("/Shared/etl/02_silver_clean_orders", timeout_seconds=600, arguments={"start_date": "2024-06-01"})

  # exit a notebook with a return value (read by whatever called it)
  dbutils.notebook.exit("SUCCESS: 15234 rows processed")
  ```
- **Local Jupyter equivalent (no real `dbutils`, but you can build a tiny shim for dev parity):**
  ```python
  import os, shutil
  from pathlib import Path

  class LocalDbutilsFsShim:
      def ls(self, path):
          return [str(p) for p in Path(path).iterdir()]
      def cp(self, src, dst):
          shutil.copy(src, dst)
      def rm(self, path, recurse=False):
          (shutil.rmtree if recurse else os.remove)(path)

  # secrets -> use environment variables or python-dotenv locally instead
  import os
  db_password = os.environ["SQL_DB_PASSWORD"]   # never hardcode; load from a local .env (gitignored)

  # notebook chaining -> just call a Python function/module, or use `papermill`
  import papermill as pm
  pm.execute_notebook("02_silver_clean_orders.ipynb", "output.ipynb", parameters={"start_date": "2024-06-01"})
  ```

### Edge cases
- **`dbutils.secrets.get()` values are automatically redacted (shown as `[REDACTED]`) in notebook cell output and job logs** if Databricks detects you tried to `print()` or display them — but this redaction is **string-match based**, so concatenating/transforming the secret (e.g., reversing it, base64-encoding it, embedding it inside another string cleverly) can **leak it around the redaction filter** — a known real-world security gotcha and a "what's wrong with this code" style exam question.
- `dbutils.notebook.run()` has a **hard timeout parameter** — if the child notebook runs longer, it's forcibly cancelled; unlike `%run`, it also runs in **complete isolation** (no shared variables) and can only return a single **string** via `dbutils.notebook.exit()` — for structured data, you must serialize (e.g., JSON string) and parse on the caller side.
- `dbutils.fs` operations are **eventually consistent** on some cloud object stores for certain operations (less of an issue with modern ADLS Gen2/S3, but still: don't assume `ls()` immediately reflects a `cp()` that just happened on some storage backends without care).
- Not all `dbutils` submodules are available in **all execution contexts** — e.g., some are restricted or behave differently inside a job running via the REST API vs. interactively, and `dbutils` is **not directly usable inside Spark UDFs / executor-side code** (it's driver-only) — trying to call `dbutils` inside a `.mapPartitions()`/UDF lambda that runs on executors will fail; you must resolve any needed values (like a secret) on the driver first and pass them in as a closure variable/broadcast variable.

### Exam angle
Know the secret-redaction limitation (it's a "gotcha" question favorite), know `%run` vs `dbutils.notebook.run()` isolation differences cold, and know `dbutils` is driver-only.

---

## 13. Databricks CLI Basics

### What
The **Databricks CLI** is a command-line tool (`databricks` command, installed via `pip install databricks-cli` [legacy v0.x] or the newer Go-based unified CLI `databricks` v0.2xx+) for scripting/automating workspace operations from your terminal or a CI/CD pipeline: managing clusters, jobs, secrets, workspace files, Unity Catalog objects, and deploying **Databricks Asset Bundles (DABs)**.

Common command groups:
```bash
databricks configure --token          # set up auth (host + PAT, or OAuth)
databricks workspace ls /Shared       # list workspace files
databricks workspace import ./my_nb.py /Shared/my_nb.py -l PYTHON
databricks clusters list
databricks clusters create --json '{"cluster_name": "...", ...}'
databricks jobs list
databricks jobs run-now --job-id 12345
databricks fs cp local_file.csv dbfs:/tmp/local_file.csv     # legacy CLI DBFS syntax
databricks secrets create-scope --scope retail-scope
databricks secrets put --scope retail-scope --key sql-db-password
databricks bundle deploy -t prod       # deploy a Databricks Asset Bundle
```

### Why
UI clicking doesn't scale for CI/CD, repeatable environment setup, or infra-as-code practices. The CLI (and the REST API it wraps) is how you automate: promote code dev→test→prod, provision job definitions from a Git-tracked YAML config, rotate secrets, or script bulk operations across many workspace objects.

### Where else
- Directly parallel to **`az` (Azure CLI)** for Azure resources, or ADF's support for **ARM templates/Azure DevOps YAML pipelines** to deploy pipeline definitions as code instead of manual Portal clicking. Databricks Asset Bundles are Databricks' analog to ADF's ARM-template-based CI/CD, but Git-native and YAML-based.
- Authentication concept (Personal Access Token / OAuth / service principal) parallels Azure's **service principal + client secret** pattern you'd use for an ADF-triggered deployment pipeline.

### How to do it
- **Free Edition:** The CLI works against Free Edition workspaces for most operations (workspace files, jobs you're allowed to manage, secrets) — install locally:
  ```bash
  pip install databricks-cli          # or the newer unified installer per current docs
  databricks configure --token
  # Host: https://<your-free-edition-workspace-url>
  # Token: generate from User Settings > Developer > Access Tokens
  ```
  Classic-cluster-specific commands (`databricks clusters create` with custom node types) won't be meaningfully usable since Free Edition doesn't expose classic cluster creation — but `jobs`, `workspace`, `secrets`, and `bundle` command groups are genuinely useful to practice.
- **Local PySpark parity concept:** There's no "CLI to control your own laptop's Spark session" in the same sense — the closest local parallel is just your shell + `spark-submit` + a Makefile/shell script that orchestrates multiple `spark-submit` calls, which is the "poor man's Databricks Jobs CLI."

### Edge cases
- **Authentication token scope matters**: a Personal Access Token (PAT) acts as *you* (your permissions) — for CI/CD, best practice is a **service principal token**, not a personal PAT, so pipeline deployments don't break when an employee leaves or rotates their password.
- The CLI has gone through a **major version transition** (legacy Python-based CLI v0.17.x vs. the new Go-based unified CLI v0.2xx+) with **different command syntax** for some operations (notably `fs`/DBFS commands and bundle support) — mixing tutorials from both eras is a common source of "this command doesn't exist" confusion; always check which CLI version a doc/tutorial assumes.
- `databricks configure --token` stores credentials in `~/.databrickscfg` in **plaintext** by default — treat this file like any other credential file (don't commit it, restrict OS file permissions).
- CLI operations respect the **same Unity Catalog / workspace ACLs** as the UI — the CLI is not a privilege-escalation shortcut; a token from a low-privilege user can't do more via CLI than that user could via UI.

### Exam angle
Know that CLI/REST API + Asset Bundles are the path to CI/CD automation (this ties into deployment topics later in your study plan), and know PAT-as-personal-user vs. service-principal-token distinction for production automation.

---

## 14. Workspace Assets: Notebooks, Jobs, Dashboards, Alerts

### What
A quick taxonomy of the "things" that live in a Databricks workspace, beyond compute:

- **Notebooks** — code + docs (§8).
- **Jobs** (under **Workflows**) — scheduled/triggered orchestration of one or more **tasks** (a task can be a notebook, a Python script/wheel, a JAR, a SQL file, a `dbt` project, or even another Job as a task — "Job as a task" enables modular pipeline composition). Jobs support **triggers**: cron schedule, file-arrival trigger, continuous/streaming trigger, or trigger-on-completion of another Job.
- **Lakeflow Declarative Pipelines** (formerly **Delta Live Tables / DLT**) — a declarative way to define bronze/silver/gold transformation pipelines (covered in depth in a later D-topic) — appears alongside Jobs under Workflows.
- **Dashboards** (Lakeview dashboards, the modern successor to legacy SQL dashboards) — visual, shareable collections of query-based charts/tables, built from SQL Warehouse queries, with scheduled refresh and can be embedded/shared externally.
- **Alerts** — a saved SQL query + a threshold condition (e.g., "row count > 0" or "value < threshold"), checked on a schedule, that notifies (email/Slack/webhook) when the condition is met — your lightweight, no-extra-tool monitoring/anomaly-detection mechanism.

### Why
This is the "so what do I actually build with all this compute/governance" layer — Jobs turn notebooks into production pipelines; Dashboards/Alerts turn query results into ongoing business visibility, all **within the same platform** rather than exporting to a separate BI/monitoring tool.

### Where else
- **Jobs** ≈ **ADF Pipelines + Triggers**, almost 1:1 in concept (multi-step orchestration, dependency chains, retries, scheduling, parameters). If you've built an ADF pipeline with a "Databricks Notebook" activity followed by a "Stored Procedure" activity with a tumbling window trigger, a Databricks Job's multi-task structure with a cron/file-arrival trigger is the native-Databricks version of that same idea — and increasingly, orgs run Jobs standalone instead of wrapping Databricks notebooks inside ADF.
- **Dashboards** ≈ Power BI reports, but built directly on SQL Warehouse queries without a separate semantic model/import step.
- **Alerts** ≈ Azure Monitor Alerts / Log Analytics scheduled queries, but scoped to your lakehouse SQL data specifically.

### How to do it
- **Free Edition:** Jobs, Dashboards, and Alerts are all available and fully usable (subject to Free Edition's compute/storage quotas and possibly limited notification integrations depending on current offering — check docs for e.g. Slack webhook support availability).
  ```python
  # Example: creating a simple Job via UI is typical, but here's the conceptual JSON (via CLI/API)
  {
    "name": "daily_orders_pipeline",
    "tasks": [
      {"task_key": "bronze_ingest", "notebook_task": {"notebook_path": "/Shared/etl/01_bronze_ingest_orders"}},
      {"task_key": "silver_clean", "depends_on": [{"task_key": "bronze_ingest"}],
       "notebook_task": {"notebook_path": "/Shared/etl/02_silver_clean_orders"}}
    ],
    "schedule": {"quartz_cron_expression": "0 0 6 * * ?", "timezone_id": "Asia/Kolkata"}
  }
  ```
- **Local PySpark/Jupyter equivalent:**
  - "Jobs" → `cron` (Linux/Mac) or **Task Scheduler** (Windows) calling `spark-submit my_script.py`, or a lightweight orchestrator like **Apache Airflow** running locally (`pip install apache-airflow`) if you want DAG/dependency semantics.
  - "Dashboards" → a local Jupyter notebook with `matplotlib`/`plotly` charts, or a simple **Streamlit** app (`pip install streamlit`) for something clickable.
  - "Alerts" → a small Python script run on a schedule (`cron`) that queries data and sends an email/Slack message if a condition is met (`smtplib` or a `requests.post()` to a Slack webhook).

### Edge cases
- **Job task dependency graphs (`depends_on`)** allow fan-out/fan-in DAG shapes, not just linear chains — same expressive power as ADF's "success/failure/completion" activity dependency conditions, but Databricks Jobs also support **conditional/"run if"** task execution (e.g., only run task C if task A succeeded **and** task B failed) via `run_if` conditions — more granular than ADF's basic dependency types in some respects.
- **File-arrival triggers** poll cloud storage for new files and are the native-Databricks alternative to building your own "wait for file" logic (which in ADF you'd do with a "Get Metadata" activity + "Until" loop, or an Event Grid-based trigger) — Databricks abstracts this into a first-class trigger type.
- Legacy **SQL Dashboards** are being deprecated in favor of **Lakeview Dashboards** — if you see both in docs/exam material, know Lakeview is current/recommended.
- Alerts have a **notification "muting" / re-notification frequency** setting to avoid alert fatigue (don't re-page every 5 minutes for the same ongoing condition) — an easy detail to overlook when designing monitoring.
- A **Job can trigger another Job** ("Run Job" task type) — enabling modular, reusable sub-pipelines, directly analogous to ADF's "Execute Pipeline" activity calling a child pipeline.

### Exam angle
Know Job task dependency types (`run_if` conditions), know trigger types (cron/file-arrival/continuous/job-dependency), and know the Jobs-as-orchestration-layer story cold — this is one of the most heavily tested areas in the Professional exam (it directly enables reliable, production-grade pipelines).

---

## 15. Serverless Compute Concept

### What
**Serverless compute** means you submit work (a notebook run, a job, a SQL query) and Databricks provisions, scales, and tears down the underlying infrastructure **automatically and invisibly** — you never pick instance types, never configure autoscaling ranges, never manage idle-timeout settings, and billing is purely for actual compute consumed (DBU-seconds of real work), not for cluster-uptime including idle/startup time.

Serverless is available for:
- **Notebooks / Jobs** (serverless compute for workflows)
- **SQL Warehouses** (Serverless SQL Warehouse — near-instant start, no cold-start wait)
- **Lakeflow Declarative Pipelines** (serverless DLT execution)

### Why
Classic clusters require capacity planning (what instance type, how many workers, autoscale range, when to auto-terminate) — real engineering overhead, and a place where cost/performance tuning mistakes happen. Serverless removes this entirely: Databricks' own infrastructure (in Databricks' data plane, not your cloud subscription) handles it, typically with **faster startup** (seconds, not minutes) since Databricks keeps a warm pool of capacity.

### Where else
- Conceptually like **Azure Functions / AWS Lambda "serverless" compute** — you don't manage servers, you pay for actual execution.
- **Azure Synapse Serverless SQL Pool** is the closest direct product analog to Databricks Serverless SQL Warehouse.
- Free Edition is **entirely serverless-based** — this is *why* Free Edition can exist without you connecting your own cloud billing account: Databricks runs the compute in their own managed data plane and gives you a usage quota for free.

### How to do it
- **Free Edition:** This *is* your default and only compute mode — nothing extra to configure; every notebook attach, job run, and SQL warehouse query already runs serverless.
- **Local:** No equivalent concept — your laptop is the polar opposite of serverless (you *are* the fixed, always-on, self-managed server). This is a good one to just understand *theoretically*: the value proposition is "zero infra management + pay-per-second-of-actual-work," which is impossible to replicate meaningfully on a single local machine.

### Edge cases
- Serverless compute runs in **Databricks' own data plane**, which is a meaningful security/compliance consideration for regulated industries — some enterprises restrict or disallow serverless for workloads with strict "data must never leave our cloud tenant, even encrypted-in-transit to a vendor-managed compute plane" requirements, preferring classic compute (data plane in *your* subscription) instead. Know this trade-off for architecture-decision style exam questions.
- Not every **init script / custom library installation / exotic Spark config** is supported on serverless (it's a managed, somewhat more locked-down environment compared to a fully custom classic cluster) — workloads needing unusual JVM flags, custom native libraries, or specific legacy connector JARs may still require classic compute.
- Serverless **billing granularity and DBU rates differ** from classic compute — often priced at a premium per-DBU but net-cheaper overall due to eliminating idle time and faster startup; always model both when doing cost comparisons (a common FinOps-flavored exam/interview question).

### Exam angle
Know the core value prop (no capacity planning, per-second billing, faster start, Databricks-managed data plane) and the main trade-off (less low-level customization, data-plane-location compliance consideration).

---

## 16. Photon Awareness

### What
**Photon** is Databricks' native, vectorized query engine written in C++ (not JVM), designed as a **drop-in accelerated replacement for Spark's execution engine** for SQL and DataFrame operations — same Spark APIs, same results, but many operators (scans, joins, aggregations, sorts) execute dramatically faster, especially on Delta/Parquet data with SQL-like workloads.

You **enable Photon** as a checkbox/flag on a cluster (or it's on by default for SQL Warehouses and Serverless), you don't rewrite any code — Photon kicks in transparently for supported operators and Spark falls back to the regular JVM engine for anything Photon doesn't yet support.

### Why
Traditional JVM-based Spark execution has overhead (object boxing/unboxing, garbage collection, row-at-a-time-ish processing in parts of the engine) — Photon's vectorized, columnar, native-code execution avoids much of this, giving substantial speedups (often cited 2–8x depending on workload) on typical analytics/SQL workloads with **zero code changes**, which is why it's marketed as "just turn it on."

### Where else
- Conceptually similar to how **columnar/vectorized execution engines** (e.g., Apache Arrow-based processing, or DuckDB's vectorized engine) outperform naive row-based engines — same underlying principle (process batches of columns at once using CPU SIMD-friendly code, not one row/object at a time).
- No direct ADF analog (ADF doesn't have its own query execution engine in this sense — it delegates compute to services like Databricks/Synapse).
- **Not available locally** — Photon is proprietary, Databricks-Runtime-only, closed-source native code; plain open-source PySpark (`pip install pyspark`) never includes it. This is one of the clearest "you cannot replicate this locally" features — understand it **theoretically** and via its observable effect (faster query times, visible in the Spark UI's query plan as "Photon" tagged operators) rather than by running it yourself outside Databricks.

### How to do it
- **Free Edition:** Serverless SQL Warehouses and Serverless notebook/job compute have Photon **enabled by default** — you're already benefiting from it without any configuration.
- **Classic clusters (paid tiers), conceptually:** a "Use Photon Acceleration" checkbox at cluster creation, tied to selecting a Photon-capable DBR.
- **Local:** Nothing to install — just be aware that **any performance benchmarking you do locally with open-source PySpark will not reflect Photon-accelerated numbers on Databricks**, which matters when reasoning about "how long will this take in production" or answering exam questions about expected performance characteristics.

### Edge cases
- Photon accelerates **most but not all** operators — complex/custom **Python UDFs**, certain unsupported data types, and some legacy RDD-level operations **fall back to regular JVM Spark execution** for that portion of the plan (mixed Photon/non-Photon query plans are normal and visible in the Spark UI).
- Photon is billed at a **different (typically higher per-DBU, but often net-cheaper-per-query due to speed) rate** than non-Photon compute — a cost-modeling nuance for FinOps-style questions ("is Photon worth it for this workload").
- Because Photon changes *how* execution happens (not *what* result is computed), results should be identical to non-Photon Spark — but historically, some very specific floating-point edge cases or unsupported-function fallbacks could cause **subtle plan differences** worth knowing exist, even if functionally rare in practice.
- Heavy **Python UDF-based workloads benefit far less from Photon** than native Spark SQL/DataFrame operations — a practical performance-tuning implication: prefer built-in Spark SQL functions over custom Python UDFs where possible, partly *because* Photon can accelerate the former but not the latter.

### Exam angle
Know Photon is a transparent, no-code-change execution engine swap, know it's automatic on Serverless/SQL Warehouses, and know Python UDFs don't get Photon's benefit (ties into performance-tuning topics you'll study later, e.g., preferring `pandas UDFs`/vectorized UDFs or native functions over row-at-a-time Python UDFs).

---

## Quick Reference: Free Edition vs Local PySpark vs Paid-Tier-Only

| Feature | Free Edition | Local PySpark/Jupyter | Paid-tier-only (theory needed) |
|---|---|---|---|
| Notebooks + magics | ✅ full | ✅ (Jupyter magics, slightly different set) | — |
| Unity Catalog (use existing) | ✅ full | ❌ (no UC; local Hive metastore fallback only) | Creating/attaching a **metastore** across workspaces = account-admin, paid |
| DBR version selection | ❌ (serverless, version abstracted) | ✅ (`pip install pyspark==X.Y.Z`) | Classic cluster DBR picker |
| All-purpose / Job clusters (classic, custom node types) | ❌ | Approximate with `local[*]` / `spark-submit` | ✅ requires cloud billing attached |
| Cluster Policies | ❌ (nothing to configure) | ❌ | ✅ theory only |
| Autoscaling (classic) | ❌ (serverless auto-handles) | ❌ | ✅ theory only |
| Access modes (Single User/Shared/No Isolation) | ❌ (serverless abstracts this) | ❌ N/A (single user by definition) | ✅ theory only |
| Git folders | ✅ full | ✅ (plain Git) | — |
| DBFS / Volumes | ✅ (Volumes recommended; DBFS root available) | ❌ (plain local paths) | Mount creation against external storage = admin-configured |
| Widgets | ✅ full | ⚠️ approximate with `argparse`/`papermill` | — |
| dbutils | ✅ full | ⚠️ approximate with shims/`os`/`dotenv` | — |
| Databricks CLI | ✅ (most command groups) | N/A | Some admin-only command groups |
| Jobs / Dashboards / Alerts | ✅ full (quota-limited) | ⚠️ approximate with cron/Airflow/Streamlit | — |
| Serverless compute | ✅ (it's the default) | ❌ N/A | — |
| Photon | ✅ (on by default, serverless) | ❌ never available locally | Classic cluster Photon checkbox |

---

## Suggested Hands-On Lab (do this before moving to D2)

1. In **Free Edition**: create catalog `lab_dev`, schema `bronze`, a Volume `raw_files`; upload a small CSV via UI or `dbutils.fs.cp`.
2. Write a notebook `01_ingest.py`: read the CSV into a DataFrame, write it as a Delta table `lab_dev.bronze.orders_raw`.
3. Add widgets for `environment` and `file_name`; parameterize the ingestion path using them.
4. Create a second notebook `02_transform.py` that reads `lab_dev.bronze.orders_raw`, does a simple transform, writes `lab_dev.silver.orders_clean`.
5. Chain both notebooks in a **Job** with a dependency (`01_ingest` → `02_transform`); add a daily cron trigger.
6. Build a tiny **Lakeview Dashboard** on top of `lab_dev.silver.orders_clean`, and one **Alert** (e.g., row count = 0 → notify).
7. Push the whole notebook folder to a **Git folder** connected to a real GitHub repo; make a feature branch, commit, and open a PR.
8. Locally: recreate steps 1–2 in Jupyter using plain PySpark + local file paths + `argparse` instead of widgets, and note in your own words every place the experience diverged from Databricks (this comparison is genuinely useful exam prep).

---

## Compact Exam Cheat-Sheet (D1)

- 3-level namespace: `catalog.schema.table`. Managed table → `DROP` deletes data; External table → `DROP` keeps files.
- Job cluster (cheap, ephemeral) vs All-Purpose (interactive, pricier) vs SQL Warehouse (SQL-only, Photon-accelerated).
- Cluster Policy = admin-defined JSON guardrails on cluster creation (cost + compliance).
- Access modes: **Single User** & **Shared** enforce UC fine-grained security; **No Isolation Shared** does not (legacy/discouraged).
- `%run` = shared execution context (like importing a module); `dbutils.notebook.run()` / Job tasks = isolated, parameterized, timeout-bound, single-string return via `dbutils.notebook.exit()`.
- DBFS mounts = workspace-wide, bypass UC governance (discouraged); UC **Volumes** = governed, GRANT/REVOKE-controlled file access, Managed vs External just like tables.
- Widgets `.get()` always returns a string; must exist (declared) before `.get()`; Job task parameters map to widgets **by name**.
- `dbutils.secrets.get()` redaction is string-match based — transforming a secret can leak it around the filter; `dbutils` is driver-only (not usable inside UDFs/executor code).
- Serverless = Databricks-managed data plane, per-second billing, no capacity planning, faster start; classic compute = your cloud subscription's data plane, more customizable.
- Photon = transparent vectorized native-code engine; on by default for Serverless/SQL Warehouses; doesn't accelerate Python UDFs.
