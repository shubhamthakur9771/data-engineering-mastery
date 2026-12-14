# Unity Catalog Masterclass: Revision Notes

## Part 2 of 4: Building It From Scratch on Azure (Workspace, Architecture, Metastore, Credentials, External Locations)

> **Where we are:** Part 1 gave you the theory: what Unity Catalog is, its 5 features, the 4 layers, and why one global metastore beats a Hive metastore per workspace.
> **In this part:** we go hands-on. By the end you will have an Azure account, a storage account, a Databricks workspace, your **own metastore**, a **credential**, and **external locations**.
> **Part 3 next:** storage levels and managed vs external tables.

---

## 1. Why we need a real cloud account

Databricks offers a **Free Edition** (just search "Databricks free edition"). But if you want to truly understand Unity Catalog, you need your **own cloud instance**, because:

- it lets you store data in an actual storage account and see how Unity Catalog works with it
- you will learn how to **create objects**, **create the metastore**, **create the catalog**
- you will learn how to **provide access**, i.e., how to let Databricks talk to your data lake

This is the **deciding factor** between people. Everyone is learning Databricks, but *who is more skilled?* The person who knows how to create metastores, create catalogs, grant access, and so on. So we do everything step by step.

### Choosing a cloud
Databricks works with AWS, Azure, and GCP. We use **Azure** here.

### Free account details
- Search **"Azure free account"** → click **Try Azure for free** → **30 days of free trial**.
- Inside it you can create a **free Databricks instance** with free access for **14 days**, and you get **literally all the features** for those 14 days.
- If you already used your free account and it expired, go with **pay-as-you-go**. The choice is yours.
- Once the account is ready, go to the **Azure Portal**: **portal.azure.com**, and sign in with the email you used.

---

## 2. Create the cloud resources (3 things)

We will create **three things**: a **resource group**, a **storage account (data lake)**, and a **Databricks workspace**. (Later, a fourth: the access connector.)

### 2.1 Resource group
> A **resource group is basically a folder where you put all of your cloud resources.**

Steps:
1. Search **Resource group** in the portal → **Create**.
2. Name: `databricks-unity` (any name works).
3. Region: **East US** (the instructor first thought Canada Central, then settled on **US East**).
4. **Review + create → Create.**

You can always find it again by searching resource groups. It is empty for now.

### 2.2 Storage account (the data lake)
Inside the resource group: **Create → search "Storage account" → Create.**

| Setting | Value |
|---|---|
| Resource group | Auto-filled (since you created it from inside the group) |
| Storage account name | Must be **globally unique** (e.g., a name like `databricksunity...`; if "unity" is taken, tweak it) |
| Preferred storage type | **Azure Blob Storage / Azure Data Lake Storage Gen2** |
| Primary workload | **Big data analytics** |
| Redundancy | **LRS** (the cheapest) |

**Important detail:** pick **Big data analytics** as the primary workload. Then, under the next tab, **Hierarchical namespace** is **already checked.** If you pick another workload, it would be **unchecked** and you'd have to check it manually. Without hierarchical namespace you don't get a proper data lake (ADLS Gen2).

Then **Review + create → Create.** It deploys in a few seconds. If you lose the window: go to **Resource groups → your group** and refresh a couple of times until the storage account shows up.

### 2.3 Azure Databricks workspace
In the resource group: **Create → Azure Databricks → Create.** This page is a bit tricky, so focus:

| Setting | Value |
|---|---|
| Workspace name | e.g., `databricks-unity-...` |
| Region | **East US** (same region as everything else) |
| Pricing tier | Choose **Trial** (it behaves like **Premium**, but only for **14 days**, which is what we want) |
| Managed resource group name | See below |

**What is the "managed resource group"?**
Whenever you create a Databricks workspace, it creates **resources under the hood**: disks, virtual network, VMs, and so on (for example when you create all-purpose compute). Databricks needs a separate resource group to manage those for you.
- **Don't touch this resource group.** It's only for Databricks. (Yes, you'll be tempted to peek inside. Resist.)
- **Naming tip:** once you have many workspaces you'll have many resource groups and it becomes hard to find the right one. So **reuse the workspace's name and add "managed" before it**, so you instantly know it's the managed resource group for that workspace.

Then **Next** through Networking (defaults) → **Create.** You can follow progress from the **notification bar** (deployment in progress). Meanwhile, let's learn the architecture.

---

## 3. Databricks architecture: control plane vs compute plane

When you create a Databricks account/workspace, there are **two major areas**: the **control plane** and the **compute plane** (also called the data plane).

### Control plane = the Databricks side
Everything that lives on **Databricks' side**:
- the **web application** you'll use
- **Unity Catalog**
- **queries**
- **compute orchestration**

Whatever you do inside the workspace UI belongs to the control plane.

### Compute plane = the cloud (your account) side, traditionally
Your **virtual machines** and the **data lake** reside in your cloud account.

### Traditional vs serverless
**Traditional approach (without serverless):**
- Control plane → Databricks side
- Compute plane (VMs, your **all-purpose compute**) and storage → **cloud account side**

**Serverless compute plane:** Databricks said: *"You spend a lot of money creating clusters, you don't know how to manage them, and you end up with huge bills. We'll take that pain away."* So they built **serverless compute**, which:
- **scales automatically**
- uses **IWM (Intelligent Workload Management)**, i.e., AI predictions
- gives best **compatibility, performance, and scalability** automatically
- **resides on the Databricks side**

If you *don't* use serverless, your normal compute (all-purpose compute) stays **in your cloud account**, and uses the storage account for creating those machines.

**Modern architecture:** control plane **and** compute plane both on the **Databricks side**, and **only your cloud storage** (the storage account / external locations) stays on the **cloud side**.

> We will use **serverless compute** throughout. It's quick, efficient, and very good.

---

## 4. A tour of the workspace UI

After deployment you'll see two items in the resource group: the **storage account** and the **Databricks workspace**. Open the Databricks workspace and click **Launch workspace.**

The main navigation is on the **left-hand side**, and that's where you'll spend most of your time:

- **Workspace:** a kind of folder where you store notebooks, Python scripts, SQL scripts, everything
- **Recents:** whatever you recently opened
- **Catalog:** this is Unity Catalog (we'll explore it after some prerequisites)
- **Jobs & Pipelines**
- **Compute:** the compute we talked about
- **Marketplace:** like Azure, a place for third-party tools and services
- **SQL:** pure SQL where you run queries
- **Data engineering:** job runs, data ingestion
- **AI/ML** section

If you don't see everything, click **New** to see more. Sometimes features (like agent features) aren't enabled yet and you'd need to enable them. We won't go there; we're focusing on Unity Catalog.

---

## 5. Getting to the Account Console (where metastores are created)

Recall: to have Unity Catalog you first need a **metastore**. **You cannot create a metastore from inside the workspace UI.** You need the **account console**.

In the workspace, click the **dropdown (top right)**. You should see **Manage account**. But on a first-time setup **you will probably not see it**. Here's why:

### Who is the admin?
- The **account console is only available to admins.**
- Even though *you* created the workspace using your normal email (e.g., Gmail), **you are not the admin.**
- The **admin is your cloud account identity: your Microsoft Entra ID user.** (In the Azure portal, open **Microsoft Entra ID → Users** and you'll see this user.)

### How to log in to the account console
1. Search for **"Azure Databricks account console login"** and open the **accounts.azuredatabricks.net** link.
2. **Sign in with your Entra ID account** (not your regular Gmail).
3. On first use it will ask you to set up things (change password, MFA number, etc.). Not a big deal.

Now you're in the **account console**.

### Make your normal email an account admin too
1. Go to **User management.**
2. Your normal email is usually listed there. Click it → **Roles** → enable **Account admin.**
3. Refresh/apply, go back to the workspace, and you should now see **Manage account.**
4. If it doesn't appear, give it time (it can take up to ~1 day). You can **always** use the account console with your Entra ID in the meantime.

---

## 6. Creating our own Unity metastore

### Default metastore exists, but we'll create our own
Databricks **already creates a default Unity metastore** for you. But we prefer to **create our own**.

In the account console: **Catalog → Metastores.** You'll see the default one, plus two from earlier in this demo. Delete the one that was auto-created for this workspace (select it → **Delete**), because we want a clean start.

### The key problem to solve first
Now click **Create metastore**, but **wait.** Think about it:

- The metastore needs a **storage account** to store its data.
- The metastore is a **Databricks service**; the storage account is an **Azure service.**
- **How do we let one use the other?**

### The security guard analogy
Imagine the metastore walks up to the storage account and says, *"I want to store my data here."*

- The storage account is like a **security guard at a university gate.** He asks: *"Who are you? Where's your ID card?"* No ID → *"You can't store anything here. Go back."*
- Now we introduce a **connector**, which is the **ID card**. This connector **has been given access** to the data lake. The metastore shows up carrying the connector; the guard says: *"Come in, store whatever you want."*

That connector is called the **Access Connector for Azure Databricks.**

### 6.1 Create the Access Connector
1. Go to **Resource groups → your group.**
2. **Create → search "Access Connector for Azure Databricks" → Create.** (It's a special connector service in Azure built for Databricks.)
3. Give it a name (e.g., similar to your Databricks resource name).
4. **Review + create → Create.** Done in seconds. Refresh the resource group to see it.

### 6.2 Give the connector permission on the storage account
This is a **senior-level administrator task** that makes you an outlier:

1. Open the **storage account → Access control (IAM).**
2. **Add → Add role assignment.**
3. Search the role **Storage Blob Data Contributor** → **Next.**
4. Assign access to: **Managed identity** → **Select members.**
5. Choose the managed identity type **Access Connector for Azure Databricks**, and pick the connector you just created → **Select.**
6. **Review + assign.**

Result: this connector now holds **Storage Blob Data Contributor**, which means it can **read, write, anything** on the storage account. Check **Role assignments** to confirm you can see it.

### 6.3 Create a container just for the metastore
Inside the storage account: **Containers → + Container.** Create a container for the metastore (e.g., named `metastore`).
- You can create as many containers as you want.
- This one is **only used by Databricks. We won't touch it.**

### 6.4 Create the metastore (account console)
**Catalog → Create metastore** and fill in:

| Field | What to enter |
|---|---|
| Name | e.g., `metastore-us` |
| Region | **East US** (**must be the same region** as your workspace) |
| ADLS path | **Optional**, but we always provide it (see note below) |
| Access connector ID | The **Resource ID** of the access connector |

**ADLS path format:**
```
<container-name>@<storage-account-name>.dfs.core.windows.net/
```
(Container = `metastore`, plus your storage account name, then `.dfs.core.windows.net/`.)

**Access connector ID** = the "ID card". Open the access connector resource in Azure → copy its **Resource ID** → paste it.

> **Why provide the storage path at metastore level?** If you **don't**, then **every time you create a catalog you'll be forced to provide a storage account at the catalog level.** The official docs have a section on the **managed storage location hierarchy**, which is very important, and it gets full treatment in Part 3.

Click **Create** (takes 2-3 seconds).

### 6.5 Attach the workspace
After creation you can choose which workspace(s) to assign. Pick your new workspace → **Assign** → **Enable Unity Catalog** (yes).

### 6.6 Fix the metastore admin (avoid permission errors)
Right now the **metastore admin is your Entra ID account**, not your normal Gmail account, and you'll log in to the workspace with your normal account. That leads to errors like *"you do not have permission."*

Fix:
1. Open the metastore → **Edit** the admin.
2. Instead of a single user, set a **group** (e.g., **`admins`**) as the metastore admin. (It's usually present by default.)
3. If you don't have the group: **User management → Groups → create one**, and **add both** your accounts (Entra ID and normal email).

> Best practice: **assign a group, not an individual, as the admin whenever possible.**

---

## 7. Back in the workspace: verify the metastore

Refresh the workspace → open **Catalog.**
- **Settings → Metastore** should show your metastore (e.g., `metastore-us`), meaning this workspace is attached. Click it to see all the information.
- By default you'll only see a few catalogs: **main**, **system**, **examples**, and **legacy Hive metastore** (legacy, we don't talk about it).

### A quick catalog creation demo
Even before external locations, you can create a catalog:
1. Click **+ → Create a catalog.**
2. Name: **bronze.**
3. **Storage location:** leave blank (use the default).
4. **Create** → configure/grant → save.

Inside **bronze** you automatically get a **default** schema and an **information_schema.**

---

## 8. Credentials and External Locations (very important)

### The scenario
In the storage account you'll have containers such as **raw** and **enriched**. You want to **read data from `raw`** and **write results to `enriched`.** (Create these two containers in the storage account.)

You know the partial answer: use the **access connector.** True, but you also need to **register it inside Databricks.**

### Credential = the ID card, worn around your neck
- For the metastore you gave the access connector ID directly.
- For this, think of it like this: earlier you showed the ID card directly to the guard. Now you **wrap that ID card, wear it around your neck, and say "see, this is my ID."**
- That wrapped ID card is called a **credential**. It's **not even 1% different** from the access connector ID; you're **just giving the access connector a name** inside Databricks.

### 8.1 Create a credential
**Catalog → External data → Credentials → Create credential.**
- Credential name: e.g., `access-connector-credential`
- Access connector ID: the **same resource ID** you used for the metastore
- Comments (optional) → **Create.**

### 8.2 External locations
Once the access connector is registered as a credential, you can create **external locations.**

- **Rule of thumb:** you create external locations **per container** (the maximum granularity you'd normally provide in a data lake). Having a `raw` container and an `enriched` container = **a separate external location for each.**
- **One already exists:** the one created automatically when we created the metastore (for the metastore container).
- **We need two more:** one for `raw`, one for `enriched`.

**Create external location:**
1. **Catalog → External data → External locations → Create external location.**
2. Name: `raw`
3. URL (the full URL):
```
abfss://raw@<storage-account-name>.dfs.core.windows.net/
```
4. Storage credential: the one you just created.
5. **Create**, then click **Test connection.** It should succeed.

Repeat for **enriched**:
```
abfss://enriched@<storage-account-name>.dfs.core.windows.net/
```
Same credential, **Create**, **Test connection.**

*(Small detail from the demo: the instructor wondered whether the trailing slash matters. It worked fine either way, but the test-connection button is your friend.)*

---

## 9. What you just accomplished

You've now set up all the access control: **storage credential → external location → data access.** It may have looked complex, but this is the pipeline:

```
Storage account (ADLS Gen2)
   └─ Containers (metastore, raw, enriched)
        ├─ Access Connector (ID card, has Storage Blob Data Contributor)
        │     └─ Credential in Databricks (the wrapped, worn ID card)
        │           └─ External Locations (one per container)
        └─ Metastore (uses the connector directly via its resource ID)
```

Next we need to understand **where Unity Catalog stores data** at each level, and then **managed vs external tables.** (We will also later cover functions for row/column-level security and masking, and volumes.)

---

## 10. Quick revision box for Part 2

| Item | Remember this |
|---|---|
| Resource group | Folder for cloud resources |
| Storage account | **Big data analytics** workload → **hierarchical namespace** checked → ADLS Gen2; LRS is cheapest |
| Databricks pricing tier | **Trial** = Premium for 14 days |
| Managed resource group | Created by Databricks for its resources; don't touch; name it "managed-" + workspace name |
| Control plane | Databricks side: web app, Unity Catalog, queries, compute orchestration |
| Compute plane | Traditionally in your cloud (VMs, storage); with serverless, compute is on the Databricks side too; only storage stays in your cloud |
| Account console | Only for admins; the true admin is your **Entra ID**, login at accounts.azuredatabricks.net |
| Metastore creation | Done in **account console**, not the workspace; **one per region** |
| Access connector | The "ID card" that lets Databricks use the storage account |
| Role needed | **Storage Blob Data Contributor** (via IAM on the storage account, to the managed identity of the connector) |
| Metastore path | `container@storageaccount.dfs.core.windows.net/` + connector resource ID |
| Metastore admin | Set it to a **group** (e.g., `admins`) with both your accounts |
| Credential | The access connector registered (named) inside Databricks |
| External location | One per container; uses `abfss://container@account.dfs.core.windows.net/` + a credential; use **Test connection** |

### Self-check questions
1. Why can't you create a metastore from inside the workspace UI?
2. Who is the real admin of a freshly created Azure Databricks workspace?
3. What is the role of the access connector, and which role must it have on the storage account?
4. What's the difference between giving an access connector ID to the metastore and creating a credential?
5. Why do we create one external location per container?
6. What happens if you don't give a storage path at the metastore level?

---

*Next up in Part 3:* create the first notebook on serverless compute, then the storage-level hierarchy (metastore level → catalog level → schema level → object level) with live demos, and the big topic: **managed tables vs external tables**, including `DROP`, `UNDROP`, and performance trade-offs.
