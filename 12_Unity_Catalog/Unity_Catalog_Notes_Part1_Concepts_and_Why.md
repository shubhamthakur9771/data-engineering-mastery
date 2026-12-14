# Unity Catalog Masterclass: Revision Notes

## Part 1 of 4: Why Unity Catalog, What It Is, and How Its Layers Work

> **Roadmap of all 4 parts**
> - **Part 1** (this one): Why Unity Catalog matters, what Databricks is, what Unity Catalog is, its 5 features, the 4 layers, and why it beats the old Hive metastore way
> - **Part 2:** Building everything from scratch on Azure: resource group, storage account, Databricks workspace, architecture, account console, access connector, metastore, credentials, external locations
> - **Part 3:** Storage levels (metastore, catalog, schema, object) with live demos, then managed vs external tables
> - **Part 4:** Volumes, catalog explorer (lineage, discovery, quality), data masking with functions, and next steps

---

## 1. The big message first

Everyone wants to learn Databricks because the demand is growing fast. But hardly anyone talks about the **backbone** of Databricks, and that backbone is **Unity Catalog**.

Let me say it plainly, and this is the one line to remember:

> **If you understand Unity Catalog, you can work with Databricks. Full stop.**

Why am I so sure?

- Job portals are asking for Databricks experience everywhere (data engineering, data analytics, AI/ML roles, data science).
- Everyone is *learning* Databricks, so the real question is: **what makes you an outlier?** What are companies and hiring managers actually looking for? It is people who understand Unity Catalog, because **you cannot build a modern Databricks solution without it.**
- Even if you crack the role, you will have to learn Unity Catalog in detail to actually work there.

### Who is this for?
- Data engineers who are brand new to Databricks
- Data analysts who are new to data engineering
- Data science / ML folks
- **No prior Unity Catalog experience needed.** Everything is explained from scratch, and the sessions are practical.

### What we will do (and what makes it different)
- We cover even the **senior data engineer / administrator** tasks: configuring external locations, creating a metastore, giving access, and so on.
- **We will not use any pre-existing metastore or catalog.** Everything is built from scratch, hand-held, step by step, on a cloud account (Azure, and it can be done free).

### Topics we will cover
What is Databricks, Unity Catalog, metastore, schema, managed tables, external tables, **Azure Data Lake Storage**, **access connector**, **credentials**, **external locations**, Delta Lake, **data governance**, **volumes**, **functions**, **data masking**.

---

## 2. A quick refresher: what is Databricks?

Even if you know it, let's align, because once you know what Databricks is, Unity Catalog makes sense.

**Databricks in a nutshell = an end-to-end platform for your data solutions.**
It can cover: data analytics, data engineering, data warehousing, machine learning, orchestration, and managed storage. Basically, a lot.

### How it started vs where it is now
- **Earlier:** Databricks was essentially a **managed layer on top of Apache Spark**. It managed your Spark clusters so you could write PySpark efficiently **without managing the underlying VMs, cluster manager, or architecture**.
- **Now:** with many iterations, it is leading the AI + data space. Every role touching data (analyst, engineer, AI engineer) ends up seeing it.

### What problem does it solve?
If you want to analyze big data yourself, you work with **Apache Spark** and an open table format like **Delta Lake**. That needs a lot of manual work:
- maintaining the environment, managing the cluster
- managing your open-source data lake

Databricks says: *"You don't need to manage the architecture, the cluster, or the virtual machines. Just write your code."* And slowly, it is reducing even the coding effort by adding features.

### Important mindset
Databricks is **not** just a drag-and-drop tool where you write PySpark code in a notebook. It is about building an **end-to-end enterprise solution**. To understand the code and the architecture, you must understand **Unity Catalog first**, because it is the backbone of modern Databricks architecture. A few years back it didn't exist and the architecture was completely different. Now you get so many features and upgrades that you cannot even build a modern solution without it.

> There is a dedicated Databricks course too, but for now stay focused: **master Unity Catalog first.**

---

## 3. What is Unity Catalog, and where does it sit?

### Start from SQL (the familiar world)
Forget Unity Catalog for a second.

- You have used SQL. You have created a database, and a table inside it.
- If you want to query or **govern** that table, you can, because you know the **server name, database name, and table name**.
- Data physically lives **inside the RDBMS**.

### Now Databricks
- Databricks **does not hold your data.** It is **not a storage solution; it is a processing solution.**
- So where does the data live? **In the cloud data lake** (AWS S3, Azure ADLS Gen2, GCP).
- So in Databricks: *what is the database? What is the schema? What is the table?* That layer is **Unity Catalog**.

> Don't worry if this feels like a lot of jargon. This is a high-level vibe. We will deep dive with practicals. First grasp the concept.

### The picture to hold in your head
- Your **data is in the cloud** (e.g., ADLS Gen2).
- Your **processing happens in Databricks**.
- To work with data you need **tables** (even unstructured data, we make it behave like structured data).
- How do you create tables on top of files sitting in the cloud? **With the help of Unity Catalog.** (This is where **managed tables** vs **external tables** come in, a fun section later.)
- You may also have files you don't want to turn into tables, but you still want to **govern** them: see which catalog/database they belong to, register them. **Unity Catalog can do that too** (that is what *volumes* are for, coming later).

### The one-sentence understanding for now
> **Unity Catalog is a governing layer on top of the data that lives in your cloud.**
> You govern the data through **catalogs** (equivalent to databases). Inside, you can create **tables, views, volumes, and functions**.

(Volume? Functions? Don't worry. We'll get there.)

---

## 4. The official definition and the 5 key features

> **Unity Catalog is a centralized data catalog that provides access control, auditing, lineage, quality monitoring, and data discovery capabilities across Databricks workspaces.**

Those are the five top features. Let me explain each one with an example.

### 4.1 Access control
**Who should see your data and who should not.**

Example: your data sits in the lake. You've created objects (tables) on top of it in Databricks. That is not enough. You also need to manage **who sees which table.**

- Your workspace has **100 tables**.
- **90 tables** should be visible to **everyone** (senior, junior, new joiners).
- **10 tables** are **sensitive** and should be visible **only to senior data engineers / senior analysts / senior data scientists**.

You do this through Unity Catalog's **access control**.

### 4.2 Auditing
You can see **audits** of what's happening in your catalog:
- Which query is running, which took the **maximum time**, which is still running, which uses the **maximum compute**
- **Who** the user is and **what query** they ran

Example: there is a notorious person on your team trying to peek at sensitive data and running queries again and again. You can check exactly which queries that person is running. **This is transparency.**

### 4.3 Lineage (I love this feature)
First, a quick note on **medallion architecture**, the modern data engineering architecture with three layers:
- **Bronze** = raw layer
- **Silver** = cleansed/enriched layer
- **Gold** = curated layer

(Not heard of it? No problem. Nothing fancy.)

**The scenario:**
- You have **3 tables in the gold layer**, and the analytics team uses all three. Everything has been working fine.
- Today you get a request: *"One of these three tables isn't returning correct numbers. Please fix it right away. You have a few hours."* The user only knows the table; they don't know the source.
- Without any system tracking sources, you could spend **days** figuring out what's going wrong.

**With lineage**, you can track it back:
- Faulty gold table → uses table **X** in silver → X uses table **Y** in bronze → Y uses table **A**.

You trace back to the **source of the issue** and rectify it. (We'll see this visually later.)

### 4.4 Quality monitoring
You can build a **monitoring dashboard** for your queries and data. It's not a "real dashboard" exactly, but it gives you **metrics similar to KPIs**: how my queries behave, whether they take longer or shorter, etc. A useful thing to track.

### 4.5 Data discovery
Inside an organization you will see **hundreds of tables or more** and you cannot remember which is **external** or **managed**, where it is stored, and so on. Data discovery shows all of that so you don't have to remember:
- Column **data types**
- Table **type** (managed / external)
- **Where it is stored** (for external and managed alike)

> You are a human, not a machine. Rely on the system for this, and use your brain for other things.

### 4.6 Define once, secure everywhere
There's one line I love here: **"Define once, secure everywhere."**

- You define the governing layer **once**, and you can use it **everywhere**.
- Example: **Workspace 1** and **Workspace 2**. Workspace 1 creates a **catalog**. Workspace 2 can **use that same catalog** through Unity Catalog. (I sometimes jokingly call it "United Catalog", since catalogs can be reused across workspaces.)
- This was **not possible before**.
- **Condition:** both workspaces must share the **same Unity metastore**. (Jargon alert, but we'll explain it very soon.)

---

## 5. Why you must learn it (the career angle, restated)

- Learning Databricks is one thing: creating a notebook, writing PySpark, etc. But if your target is a **dream role / company that uses Databricks**, Unity Catalog **will** be asked. (Said with near-total certainty.)
- Even after you land the role, you must know it in detail to work with Databricks.
- Databricks has **almost downgraded the older Hive metastore** way. Hive metastore is still there in some places, but in **99% of cases people use Unity Catalog**. So you will have to learn it eventually, so why not now?
- If you know Unity Catalog in detail, **Databricks becomes a piece of cake.** Other things are just features that keep getting added over time. **Unity Catalog is the backbone.**
- Databricks is **not just about writing PySpark code**; it's about building an **end-to-end solution for the enterprise.**

---

## 6. The architecture (from the official documentation)

There are two docs (Azure and AWS), but Databricks is Databricks, same for both. The documentation image shows the architecture. There are basically **four layers.**

> **Tip:** take notes. Store this information somewhere else. It will be very helpful.

### Layer 0 / top: Unity Metastore

**First, what is a metastore?**
A **metastore is the central repository where we store our metadata**, i.e., metadata about the catalog (database), schemas, tables, number of columns, and so on.

**From the documentation:**
- The metastore is the **top-level container for metadata** in Unity Catalog.
- It registers metadata about **data and AI assets** (AI assets are new, since Databricks is booming in the AI space: models, functions, etc.) **and the permissions that govern access to them.**
- **For a workspace to use Unity Catalog, it must have a Unity Catalog metastore attached.**
- **You should have one metastore for each region in which you have workspaces.** So, **only one metastore per region.**

(I call it "Unity metastore"; "Unity Catalog metastore" is the same thing.)

### Level 1: Catalog
- The catalog is created **on top of the metastore**. To enable Unity Catalog you must have a metastore first.
- The metastore has a **three-level database object hierarchy**: **catalog → schema → table/other objects.**
- So whenever you create, say, a table, you follow a **three-level namespace**:
  `catalog_name.schema_name.table_name`
- In industry, the **three-level namespace** is becoming the normal. **Earlier**, you only had a two-level namespace (schema + table). Now there's a catalog on top because **you can create multiple catalogs.** (Earlier you couldn't.)

*Naming note:* some people say level 0, 1, 2, 3. Some call the metastore "level 0" because it isn't part of the mandatory namespace. The docs say catalog is level 1. Same thing, just counting differently.

### Level 2: Schema
- This is the simplest thing. If you've used SQL, whenever you create a database you also create a **schema** (if you don't, you get `dbo` by default in SQL Server). Same here.
- **Whenever you create a catalog, you create schemas inside it.**
- Real-world example: create schemas called **bronze, silver, gold**, and save tables inside.

**A confusing point cleared up:**
Earlier I said *catalogs are the equivalent of a database*. But the doc says *"schemas, also known as databases"*. Which is it?

- **Every tool has its own naming convention.** Don't let it confuse you.
- For your understanding (especially coming from SQL): **treat catalog as the database**, then **schema** inside it, then **table**.
- In SQL too: first database, then schema, then tables/views. Some SQL servers don't use schemas; PostgreSQL and Microsoft SQL Server do.

### Level 3: The objects inside a schema
A schema contains **tables, views, volumes, and functions**.
- You've heard of tables and views.
- You may have heard of functions (SQL has them too).
- **Volumes** are new and an amazing thing; we'll cover them soon.

So that's the high-level architecture and the four layers that matter:
**Metastore → Catalog → Schema → (Tables, Views, Volumes, Functions)**

---

## 7. "But why Unity Catalog if things worked fine before?"

Great question to ask. It has two parts. Not the obvious reasons (lineage, auditing, discovery, etc., which we already covered), but a **pure technical reason for data engineers**: what's the bigger picture compared to **before** Unity Catalog?

### The picture before Unity Catalog

1. You have **Databricks Workspace 1**. A workspace **doesn't store any data**; it is always connected to a cloud account, say **ADLS Gen2**.
2. Where does the metastore sit? Common sense: with that one account. It was the **Hive metastore** (the default metastore).
3. You create **managed tables**, and their metadata/data goes into this metastore, which is linked to this ADLS Gen2.
4. In a real organization you don't have just one workspace. You create **Workspace 2**, and attach **another storage account** (its own ADLS Gen2). It gets **its own Hive metastore**. You create managed tables there too, saved in *that* storage.

**The problems:**
- **Problem 1:** The more workspaces you create, the **more metastores you must manage**, because each metastore is assigned to **one workspace**. (Hive metastore is that default metastore.)
- **Problem 2:** Each metastore has its **own storage account**, so managed data gets **distributed across many storage accounts.** It's like **O(n)**: more workspaces → more ADLS Gen2 accounts → more metastores. **A hectic task.**
- **Problem 3:** You **cannot share** a metastore (and so tables) from one workspace to another. Tables created in Workspace 1 are not directly accessible from Workspace 2.

### The picture with Unity Catalog

- Create **one metastore**, a kind of **global metastore.**
- **Attach all your workspaces** (Workspace 1, 2, 3...) to it. They each have their catalogs.
- You **don't attach each workspace to a separate cloud account** anymore, because the **metastore holds the storage account** (we'll show it practically).
- Create managed tables in any workspace; **all land in the same metastore and are saved in just one storage account.** *(First benefit.)*
- **You can share these managed tables across workspaces**, because Unity Catalog can be used **cross-workspace.** *(Second benefit.)*

> That is the major difference between how Databricks worked before and how it works now. And on top of this you get the long list: **auditing, lineage, access control, discovery, everything.**

---

## 8. Quick revision box for Part 1

| Topic | One-line takeaway |
|---|---|
| Databricks | End-to-end data platform; started as a managed Spark layer; processes data, **does not store it** |
| Unity Catalog | The governance layer over data sitting in your cloud storage |
| 5 features | Access control, auditing, lineage, quality monitoring, data discovery |
| Define once, secure everywhere | Same metastore = catalogs reusable across workspaces |
| Metastore | Top-level container for metadata (data + AI assets + permissions); **one per region**; a workspace must have one attached |
| Hierarchy | Metastore → Catalog (L1) → Schema (L2) → Tables / Views / Volumes / Functions (L3) |
| Naming | Three-level namespace: `catalog.schema.table` |
| Catalog vs database | Treat **catalog ≈ database**, schema inside it (naming differs by tool) |
| Before UC | One Hive metastore + one storage account per workspace, no sharing, O(n) mess |
| With UC | One global metastore, one storage account, many workspaces, shareable managed tables |

### Self-check questions
1. Why does Databricks need a governing layer if it doesn't store data?
2. Name the 5 features of Unity Catalog and give one example for each.
3. How many metastores can you have per region?
4. What is the three-level namespace?
5. List three problems of the pre-Unity Catalog (Hive metastore) world.

---

*Next up in Part 2:* we move from theory to hands-on. Create the Azure account, resource group, storage account (ADLS Gen2) and Databricks workspace, then understand the Databricks architecture (control plane vs compute plane), log in to the account console, create the access connector, and build our own metastore.
