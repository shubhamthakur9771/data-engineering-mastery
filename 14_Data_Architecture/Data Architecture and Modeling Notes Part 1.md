# Data Architecture and Data Modeling: Revision Notes

## Part 1 of 5: Foundations, Maturity, Architecture Design Session, and How Architectures Evolved

> **Roadmap of all 5 parts** (so you always know where you are)
>
> | Part | What it covers |
> |---|---|
> | **1 (this one)** | What data architecture is, what an architect does, data maturity levels, the Architecture Design Session (ADS), and the evolution from databases to the lakehouse |
> | 2 | Architecture "wrappers" (data marts, data fabric, data mesh, medallion) and processing design (batch vs streaming, Lambda vs Kappa) |
> | 3 | Data warehouse design: Inmon vs Kimball, database vs warehouse, ETL, staging and core layers, incremental loading with CDC |
> | 4 | Data modeling fundamentals and OLTP design: requirements, conceptual/logical/physical layers, ER diagrams, data types, keys, cardinality, normalization, AI-generated physical layer |
> | 5 | OLAP / dimensional modeling (fact vs dimension, star vs snowflake, surrogate keys, SCD types) plus the full hands-on build in Databricks with the code |

---

## 1. What is data architecture?

Let me skip the textbook definition and give you the one that actually sticks:

**Data architecture is a blueprint.** It is the structural blueprint for your *entire data solution*.

A few things to notice in that sentence:

- **"Entire data solution"** means it is not only data engineering. It is the combined structure of analytics, engineering and data science. But roughly **90% of it is focused on the data engineering side**, because that is where the implementation happens.
- It describes **how an organization**:
  - **stores** data
  - **collects** data
  - **integrates** data
  - **transforms** data
  - **models** and **serves** data
  - **governs** data
- It is the **major pillar** of the whole solution. It is *not* just drawing a diagram, and it is not just saying "use this cloud technology and we're done."

### Design vs implementation

This is the line to remember:

- **Data architecture = the "how" at design level.** It is design, not implementation.
- When someone *implements* that "how", that becomes **data engineering**.
- Whatever the architecture says, the engineers have to build.

But here is the catch: the design can only be made well by someone who is **well-versed in the implementation**: the technologies, the frameworks, the tools. If an architect has to design how data is integrated, they must know *how many integration options exist* so they can compare them. If they have not explored different tools, they cannot give the organization the best solution for a requirement. So **an architect must stay updated and keep exploring technologies.**

### Why you should care even if you are "just" a data engineer

- Organizations now **expect architect-level skills from data engineers**. Not because you will design everything, but because if you understand the structure you build the solution better.
- In smaller organizations, one person (usually a **senior data engineer**) does architecture *and* engineering.

---

## 2. What does a data architect actually do?

If anyone asks "what is the role of a data architect?", memorize these five major areas (plus two "always-on" duties).

### The five major responsibilities

**1. Design system blueprints.** The overall architecture of the solution.

**2. Select the technology stack.** This is one of the most important ones.
- The very first, most basic decision is the **cloud platform**: AWS, GCP or Azure.
- You must design **inside the organization's stack**. If the company uses AWS (S3 and so on), you cannot casually recommend an Azure service. You cannot recommend something "out of the box" just because it is good, because the company does not use that stack.
- Stacks can be: pure Azure, Azure + Databricks, pure AWS, AWS + open-source / managed open-source services, and so on.
- **Why architects are senior:** they should know technologies across *different* clouds. Imagine management asks, "Should we move to AWS? Is it worth it for our setup?" An architect who does not know the AWS stack can only say "I don't know." One who does can say: "Our solution works very well on Azure, and AWS doesn't have equivalent managed services for this, so we stay." That confidence comes only from exploration.

**3. Establish data models.** Data models are non-negotiable, since we serve data in the form of data models. (These are *data models*, not machine-learning models. We will go deep on this in Parts 4 and 5.)

**4. Maintain standards.** Most people ignore this one. Every organization has standards: naming conventions, resource-group management, roles and responsibilities. The architect makes sure they are followed.

**5. Govern the data.** Roles and responsibilities, security, **data masking, row-level security (RLS)** and so on.
- Designing is one half. **Governing is the other half**, and it does not feel important at the start or middle of a project.
- It starts to bite near the end: management says "mask this data", "hide this", "not everyone should use this". If you did not plan governance from the **start**, covering every stakeholder scenario at the end is next to impossible.

### The always-on duties
- **Optimization**
- **Continuous improvement**

### Why this role keeps growing for data engineers
Writing just PySpark or just SQL is increasingly being **automated**. In the past people hand-tuned Spark jobs and cluster usage. Now managed solutions (for example **Databricks, managed Apache Spark**) take care of much of that automatically. So the engineer's responsibility shifts up a level: **you need to understand and maintain the architecture itself.** Every role is evolving, not only data engineering.

---

## 3. Data maturity levels

This section is gold for interviews, and it puts you in the shoes of an architect.

**Core idea:** two organizations will *not* get the same data architecture, even ignoring tool choices. Why? Because their **data maturity level** differs. Think of the levels as buckets or categories. There are **four**.

### Level 1: Reactive
- No formal data management and, crucially, **no centralized data**.
- Data is **scattered**: local Excel files with no governance, assorted SQL databases, drives, Google Sheets.
- "Reactive" means: whenever leadership wants something (say, sales analysis), they ask developers: *"Can you build me a chart? A report? Analyze this data?"* You react to each situation. Nothing is pre-built.
- Because data is scattered, people go hunting: "Where's this data? Let me call that person, they have the local file."
- The key word is **centralized**. Centralized means *one source of truth*. Level 1 has none.

### Level 2: Centralized
- The organization starts **centralizing data management**.
- They have a **data warehouse or lakehouse**: all the scattered sources land in one place, which becomes the **source of truth**. Anyone can query it.
- This is the transition from "scattered" to "single source."

### Level 3: Analytical
- Centralized data exists *and* you can now behave **analytically**, because you can only analyze trends if everything is in place.
- The organization typically **moves to the cloud** (for example Azure). The cloud gives you:
  - **Governance**: you can govern resources, **cost**, usage, roles and responsibilities.
  - **Data integration services**: pull data from many sources and dump it in one place.
- **Pipelines are automated**: ETL, ELT, even AI pipelines run **on a schedule** and **continuously process** data into the cloud data platform.
- **Robust data governance** is in place: you know the **lineage** (where data flows from, where it goes, what happens in between), plus decision-making, quality and security.
- **Fun fact:** around **80% of organizations** are still *transitioning from level 2 to level 3*. They have entered level 3 but have not mastered it. They are still automating, still adding governance, still adding data-quality checks.
- Once an organization reaches the *peak* of level 3, it typically stays there **at least ~5 years** before moving on.
- **This is why demand for data engineers is strong and will stay strong** (the reasoning given: 10 to 15, even 20 years). Most organizations have not even reached the peak of level 3, let alone level 4.

### Level 4: Optimized
- You have everything from level 3 and now you focus on **optimizing the entire data architecture**. This is not tuning one Spark job or one pipeline.
- Example of what "optimized" means: **today** you decide to add a new data source (an Oracle database on cloud, APIs, an on-prem server, a file server) and your architecture is so well-optimized that you can **onboard it immediately**, with the smoothest, quickest onboarding.
- Another example: if you currently run a **Lambda architecture** (batch + streaming) and today you want to switch from batch to *complete* streaming, you should be able to do it. (We cover Lambda in Part 2.)
- Only about **1 to 2% of organizations** reach this level, and those are the giants (the big tech companies). Everyone else is still struggling at level 3, because cloud technologies and frameworks change every month and every year brings new ones.
- This is the **ideal** level of data maturity.

### What changes as you go up the levels
- You get insights **closer to real time**: "what is happening right now?" and an immediate response.
- That is why only roughly **10 to 15% of organizations use true real-time processing**. Real-time realistically arrives at the **peak of level 3 or at level 4**.
  - You cannot do real-time at level 2.
  - You cannot do it while you are just entering level 3 or have only just learned to integrate sources with a tool like Azure Data Factory. Expecting a real-time solution from that team is unrealistic.

### Side advice that came with this topic
Instead of asking "what is the future of data engineering?" or counting LinkedIn job postings, **look at the big picture**: how the industry is moving and what organizations are actually handling right now. You are a data professional. Use data to analyze the trend. Nobody knows the future.

> **Quick memory hook:** *Reactive (scattered) → Centralized (one source of truth) → Analytical (cloud, automated pipelines, governance, lineage) → Optimized (onboard anything fast, switch architectures easily).*

---

## 4. Architecture Design Session (ADS)

If I had to pick the **backbone** of everything, it would be the ADS. Everything after it is delivery against what was agreed here.

### The situation
Ask a data engineer to build a pipeline that pulls from a SQL source or an API, and it might take 10 to 15 minutes. Ask someone to "create the data architecture for the organization" and you **cannot** say "sure, here is a diagram in 15 minutes." The architecture must answer *every* important question. So you hold an **Architecture Design Session**.

### Who is in the room
- **You**: the data architect (or a senior data engineer playing that role).
- **Business stakeholders and leaders**: very few, often just **one or two**. They are the senior directors of the domain. If you are architecting for finance, the **finance director** is there.
- **Analytics managers** (technical managers who use the data or reports to give final insights to the leaders. Leaders usually do not build reports themselves; they consume end numbers. In a startup a leader might build dashboards, but this is the enterprise picture).
- Optionally, **1 or 2 senior developers** from your team.

### How long
Expect **6 to 8 hours**. It can be a whole day, two half-days, or even two days, depending on calendars. It needs that long to cover every angle.

### The kind of questions you ask (with the logic behind them)

Imagine you are building the architecture for the **finance domain**. The goal might be to build reports on finance data and take finance decisions. Your question list flows like this:

1. **How many sources do we have?** List *every* one. Managers talk to each other ("oh yes, we also have this source"). Examples: an Oracle database, a third-party API provider where financials are hosted, files in a file share or SharePoint. Write them all down.
2. **What stack?** Knowing the nature of the sources helps you decide. Ask: "Our organization uses Azure. Do you want to continue with Azure, or do you have specific capabilities in mind?"
   - **Check the developers' skill set.** In enterprises, each domain (finance, HR and so on) has its own developers while you, as IT, develop for the whole organization. Ask whether *their* developers are comfortable with the stack, then decide whether to switch or continue.
   - (The remark made here: Azure is considered the best for *data services* specifically, not every service. This is an opinion. AWS is not "bad".)
3. **How will the data be consumed?** Power BI? Tableau? (Tableau was very popular but fewer people choose it now.)
   - *Teaser mentioned:* a **new era of reporting** is coming where traditional dashboards get replaced, at least in large part, and it concerns every data professional, not just analysts. (It is not detailed in this material, so treat it as a trend note.)
4. **Who does the final modeling?** Will *their* developers model the data, or do **we (data engineers) have to**? If we model, you must ask the modeling questions too.
5. **Data volume.** How much data are we storing *and ingesting*? (We have all the sources and APIs; how big is it?)
6. **Ingestion and processing.** This is where the session turns **technical**:
   - Do you need **real-time** ingestion/processing and real-time decisions, or is **batch** fine?
   - **How frequently** should dashboards refresh? How closely must dashboards match the source? This is **latency**, and you design the architecture around it.
7. **Serving.** Streaming dashboards, ad hoc queries and so on. Also: catalogs, and how reports will be built on top of the data.

### Worked example: volume drives the tool choice
- If the data volume is small, why spin up **Apache Spark**? Spark is for big data processing, and it is true many solutions *default* to Spark, but not every organization is big, and not every organization wants to pay for a cluster just to process a small dataset.
- If a **single machine** can handle the data, **Polars** is a very good alternative. People also mention **pandas**, which is fine, but Polars is arguably better because it builds an **optimized plan for the whole workflow** (lazy-style), whereas pandas executes immediately. That mimics a bit of the optimization you see in Spark.
- If the data is truly big, go with Spark and distribute the work.
- If you pick Polars, you also have to think about **data catalogs** and **how reports are built** on top of it. These all get answered in the ADS.

### Rules of engagement for the session
- **Leaders decide** on things like whether they want real-time data. Managers will usually just say "yes, yes, yeah." So have the real conversation with the **leaders/directors**. They know these requirements well, and you are the technical person who can push back.
- **Be realistic. Do not try to impress the director.** Do not say "we'll do it, sir, we'll make it work" if you know the organization has a drawback that makes something infeasible. Say plainly: "We do not have this, it is not possible as-is. To make it possible we need to involve X, which would need a separate effort, and we are not sure. We can test it and see." Once the session ends *you* will be building that architecture, so promise only what is realistic.
- Leaders will **not read the technical architecture** (they do not know what Redis, Azure Data Factory or Databricks are). They only care about the questions you agreed on and whether those needs are met.
- **Make the session as detailed as possible.** Ask more and more questions. Write plenty in your notebook. Use a whiteboard if it helps.

> **Side advice that came along:** the speaker recommends starting your career at a **startup**. You learn many times more than at an enterprise, and the big product companies will reach out to you later if you have the skills. Focus on learning, not on chasing big names.

---

## 5. Evolution of data architecture (and *why* each step happened)

The point of this section is not to memorize dates. It is to understand **what problem each evolution solved**, so you can see what problems still need solving today.

### Step 1: The database (mid-1970s to early 1980s)
- A database stores data in **rows and columns**, managed by a **DBMS**. Popular ones: Microsoft SQL Server, Oracle, MySQL, PostgreSQL, MariaDB.
- It worked perfectly, but it was **optimized for writes**: quickly insert, update, delete, manipulate. (The term OLTP did not even exist yet; it was just "the database".)
- **The problem:** now people want **reports** on the data. With small data, running reports directly on the database works. But as data grows, the *same database instance* is shared by two very different jobs: the application writing data **and** reports reading it. **Performance degrades.**

### Step 2: OLAP data warehouse (mid-1980s)
- Fix: **separate the copies for writing and reading.** Keep the **OLTP** database for writes. Run some **ETL** and load data into a separate **OLAP** database / data warehouse for reporting.
- Important detail: back then you were still using the **same kind of database server** (SQL Server, Postgres, MySQL) for the OLAP side. Those were the only options available.
- People then recognized they needed **heavy reads**: 10 or 20 years of data, terabytes (petabytes did not really exist back then).

### Step 3: Dedicated relational data warehouse (RDW) (1990s to early 2000s)
- The industry created **dedicated data warehouse engines** built for heavy-read queries. **Teradata** is the well-known name. This is also called a **relational data warehouse**.
- Note this is also OLAP, and it is "relational", but now you use a **third-party data warehousing provider**, not a general-purpose DB server.
- This is the **pre-cloud** era (not the cloud era, which began in the early 2000s).
- This approach worked fine for roughly **1 to 1.5 decades**.

### Step 4: Data lake (around 2010)
- The concept changed completely: *"We don't need to put everything in a database at all."* Use a **data lake**: for example **ADLS Gen2** (Azure) or an **S3 bucket** (AWS). Same concept on both.
- **Why it was needed:** in the 2010s we started generating not only structured data but also **text, PDFs, videos** and so on. You cannot store all of that in a database, yet you still need it for analysis and decisions.
- A data lake is the go-to place for **structured, semi-structured and unstructured** data. Think of a file system (folders and uploads) on your computer, but on the cloud. Under the hood it uses **object storage**, a flat-namespace storage accessed through APIs.
- Data lakes started **on-prem**, but within a year or two the cloud giants (AWS first with S3) made it easy to spin one up on the cloud, and it is **very cheap**. People often equate "data lake" with "cloud data lake", but you can build one on your own cluster too, since it is just object storage accessed through APIs.

### Step 5: Modern data warehouse (MDW) (around 2015 to 2018)
**The data lake's drawback:** you cannot apply database properties. No **ACID** guarantees, no **schema enforcement**, no **commit and rollback**, no **indexes**. So how do you build a production-ready dashboard on a lake? You can't, but you still *want* the lake, because it handles every data type and is cheap.

**The workaround, the Modern Data Warehouse approach:**
1. Dump all data into the **data lake**, and do all your **transformations** in the lake.
2. Prepare the **final data** in the lake.
3. Then load that final data into a **relational data warehouse (RDW)** layer (Teradata or any traditional RDW).
4. The **reporting / Power BI / analytics team** uses the RDW.
5. In parallel, the **data science team** is happy to use the **lake directly** (they do not need ACID or schema enforcement; they want raw files), using lake compute such as **Apache Spark** or **Trino**.

**The problem:** you are maintaining *duplicate layers*, the lake plus the RDW.

### Step 6: The lakehouse (around 2021)
The lakehouse said: *"Why create duplicate layers? We don't need the RDW layer. Let the data science team and the reporting team use the **same source**."* Many people said that was impossible. The lakehouse made it possible.

**How:**
- Store data in the **data lake** (cheap, handles all data types).
- Add the missing database-like capabilities with an **open table format**. The three popular ones:
  1. **Delta Lake** (note: despite the name, it is *not* a data lake. It is an open table format.)
  2. **Apache Iceberg**
  3. **Apache Hudi**
- **Mechanism:** the format creates a **log folder** inside the data lake. That folder records all the information about **commits, additions, updates and deletes**, stored as a stack of **JSON files**. That log is what gives you:
  - **ACID** capabilities
  - **Schema enforcement**
  - **Time travel**
  - **Commits and rollbacks**
- So the lakehouse = **data warehouse capabilities on top of a data lake**, hence the name *data lakehouse*.

**Why it dominates now:**
- **Storage is cheap.** With petabytes you pay a few dollars a month for storage. In a traditional database you pay for the data *whether or not you process it*. In a lake you pay for storage, and only pay for processing when you actually process.
- Data science and AI teams get **raw-format** data; reporting teams get warehouse-like behavior.
- It is described as the most stable architecture found so far (no one knows the future; a new one could appear).

### MDW vs Lakehouse: do not confuse them
These are **different things**. People often treat "modern data warehouse" and "lakehouse" as the same.
- **MDW** = lake **plus** a separate RDW layer for reporting.
- **Lakehouse** = **one** storage layer (lake + open table format) serving everyone.

### One practical note on how long an architecture lives
Architecture is not redrawn every day. You build it once and it is referred to for months or years. Not every data engineering project takes years; some finish in 2 to 3 months. It depends on the project's scope.

---

## 6. Timeline cheat sheet

```
Database (OLTP)              mid-1970s / early 1980s   optimized for writes; reports slowed it down
        |  problem: reads + writes fight on one DB
        v
OLAP data warehouse          mid-1980s                 separate read copy; same DB engines; ETL
        |  problem: heavy reads over 10-20 yrs of data
        v
Dedicated RDW (Teradata)     1990s - early 2000s       purpose-built engines for heavy reads
        |  problem: unstructured data (text/PDF/video), cost
        v
Data lake (ADLS Gen2, S3)    ~2010                     any data type, cheap, object storage
        |  problem: no ACID / schema enforcement / commits / indexes
        v
Modern data warehouse        ~2015-2018                lake for transform + RDW for reporting
        |  problem: duplicate layers (lake AND RDW)
        v
Lakehouse (Delta/Iceberg/Hudi)  ~2021                  one source; log folder of JSON files adds ACID etc.
```

## 7. Quick-recall Q&A for this part

- **What is data architecture?** A blueprint for the entire data solution: how data is stored, collected, integrated, transformed, modeled, served and governed.
- **Architecture vs engineering?** Architecture is the design ("how"). Implementing that "how" is data engineering.
- **Five areas of an architect?** Blueprints, technology stack, data models, standards, governance (plus optimization and continuous improvement).
- **Why plan governance early?** Retrofitting masking, RLS and access control at the end is nearly impossible.
- **Four maturity levels?** Reactive, Centralized, Analytical, Optimized.
- **Where are most organizations?** Moving from level 2 to level 3 (about 80%).
- **Which levels allow real-time?** Peak of level 3 or level 4.
- **What is an ADS?** A 6 to 8 hour session with leaders, analytics managers, you and optionally 1 or 2 seniors, to settle sources, stack, consumption, modeling, volume, ingestion, latency and serving.
- **Small data, no cluster?** Consider Polars (or pandas) on a single machine instead of Spark.
- **What problem did each step solve?** DB → OLAP (reads vs writes), OLAP → RDW (heavy reads), RDW → lake (unstructured and cost), lake → MDW (need ACID for dashboards), MDW → lakehouse (remove duplicate layers).
- **What makes a lakehouse work?** An open table format (Delta, Iceberg, Hudi) keeping a log of JSON commit files in the lake.

---

### Where we go next
**Part 2** picks up right after the lakehouse. A lakehouse is only the *core* of an architecture, not the final blueprint, so we will wrap it with data marts, data fabric, data mesh and medallion, and then design the processing side (batch vs streaming, Lambda vs Kappa). Tell me when you want Part 2.
