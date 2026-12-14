# Data Architecture and Data Modeling: Revision Notes

## Part 2 of 5: Architecture Wrappers (Data Marts, Data Fabric, Data Mesh, Medallion) and Processing Design (Batch, Streaming, Lambda, Kappa)

> **Where we are:** Part 1 ended with the lakehouse. Now I want you to see that a lakehouse is only the *core* idea. It is not the finished blueprint. This part is about everything we wrap around it, and then about how data is *processed* (batch vs streaming).

---

## 1. Why we need "wrappers"

Remember wrapping a gift as a kid? The gift inside is the main thing. But you add wrapping paper, a name tag and a ribbon around it before you hand it over.

Same idea here:
- The **core** of your architecture might be a **lakehouse**.
- But the lakehouse is just *the concept you are implementing*. It is **not the final blueprint of the project.** A real architecture has many components you need to stitch together.
- So an architect **wraps** the core with other patterns, chosen according to the requirements.

The wrappers we cover: **data marts, data fabric, data mesh, medallion**.

---

## 2. Wrapper 1: Data marts

**A data mart is a subset of the data warehouse.** (We say "data warehouse" even when it is technically a lakehouse. The warehouse is the concept of centralized data; the lakehouse is the modern way to do it.)

**The problem it solves:**
- You have one big centralized warehouse for the whole company, and many domains (finance, HR, accounts and so on) all use it.
- At first that is fine. As the organization grows rapidly, it is not: constraints start to **conflict**. Different rules, different policies, different data masking, different access control.

**The fix:**
- Give each domain its **own mini data warehouse**, a **subset** of the central warehouse. Finance queries the finance mart, HR queries the HR mart.

**Why that is better:**
- Easier to **manage**
- More **secure**
- More **scalable**
- Lower chance of **human error**. Each domain has its own AD (Active Directory) groups to manage **access policies**.

Most enterprise-level organizations use data marts today.

---

## 3. Wrapper 2: Data fabric

Many of you will hear this word for the first time, and here is the first thing to get right: **data fabric is not a technology.** It is a **conceptual / integrated architecture layer** you build for the organization.

### Definition in one go
> **Data fabric is an integrated architecture layer that uses metadata, automation and orchestration to connect data across multiple environments.**

Notice the word **environments**, not just sources. Your data lives on-prem, in cloud servers, in databases, in data lakes (some organizations even span multiple clouds), in file servers, in APIs and so on.

### What it is, picture-wise
Draw all your sources (on-prem, cloud, SQL databases, file servers, files, APIs). All of them connect to **one centralized layer**: that layer is the **data fabric**.

### What lives in that layer (its pillars)
- **Metadata** (non-negotiable): information about your data, such as where it is stored, its size, its columns, its URL.
- **Governance** (a broad topic)
- **Lineage**
- **Discovery**
- **Security**
- **Data integration**
- **Orchestration**
- **Catalog**
- **Virtualization** (a popular newer thing in data solutions; the idea is noted here but not expanded in this material, so treat it as "to read up on later")

Roughly five to six of those are called the "major pillars" of data fabric.

### What it gives you
Whatever your organization uses, you have proper governance, quality, orchestration, lineage, catalog and discovery in place. You know **where data is moving from, where it is going, and what exactly is happening to it.**

### The key point: it is *integrated*, not a step
You do **not** build it before ingestion or after defining sources. It is **integrated with every layer**: sources, transformation, serving, everything. Whenever you have a metadata layer, a catalog layer, an automation layer, dependencies and lineage, you are in fabric territory.

### Real-world example you already know
**Unity Catalog in Databricks** uses a **fabric-style architecture.** Databricks' own material describes it as a unified governance solution that functions as a *fabric-style metadata and governance engine*. With it you can find **lineage**, do **data discovery**, see which **roles/permissions** each user needs, and everything is **centralized**. (Note the careful wording: it is *fabric-style*, not a complete data fabric.)

### Link back to maturity levels
In Part 1, I said the most important thing to achieve at **level 3** is data fabric-style capability. That is exactly why maturity levels were introduced first.

---

## 4. Wrapper 3: Data mesh

Data mesh is becoming very popular, and it deserves the attention. It is unique because **every other wrapper focuses on a centralized approach. Data mesh is decentralized.**

> **Data mesh = a decentralized data architecture where you treat data as a product.**

### First, understand the traditional (centralized) setup
Picture a big enterprise with domains: **HR, Finance, Accounts**, plus a product the organization sells. There is **one central IT department** that does all the development.

Flow: HR wants a data warehouse or a new feature → raises a **ticket** to IT → IT analyzes, allocates someone → that person works on it → delivers.

**The bottleneck:** even a tiny change, say promoting one new file, must go through the IT department's **change process**, which typically takes **2 to 3 days of approval**. This slows internal teams down.

### What data mesh changes
**Decentralize the ownership.** Each domain (HR, Finance, Accounts, the product team) gets its **own**:
- data
- data products
- developers (their own mini IT team)
- services

This is the **big shift**: they own everything about their data. For example, an HR team can no longer complain "why am I not seeing the data correctly?" to someone else. They own it, their own team knows why.

### "So do we still need the IT department?" Yes!
IT does not disappear. What stays **centralized**:
- **Federated governance**: the domains cannot just pick any service they like. They follow rules set centrally.
- **Infrastructure**, **networking**, **security**.

So: **ownership is decentralized, data is decentralized, but infrastructure governance is still centralized.** That is why the phrase is *federated governance and infrastructure*.

### Why IT still enforces rules
Imagine the HR team says "we accept the risk, deploy this change immediately," and IT says "rules are rules, 2 to 3 days." The mesh answer: *if you want to do all this yourself, you also take ownership.* If something breaks, IT is not responsible. That is the trade.

Also think about scale: with 10 to 15 departments, each with their own team and infrastructure, who makes **organization-wide** decisions or integrates things? The IT department makes sure everything is governed, every standard is followed, **compute is governed, networking is right, security is not compromised.**

### Different organizations define it differently
Data mesh is flexible and new, with no strict rule book. Common variants:
1. IT manages **only** federated governance and infrastructure. Everything else belongs to the department.
2. IT manages governance and infrastructure **and also lends some developers** (a couple per project) for guidance and senior expertise. But **ownership stays with the department**. IT is not responsible if reports are not refreshing or numbers look wrong.

### The four principles of data mesh
1. **Decentralized data ownership** (domain ownership)
2. **Data as a product** (the domain treats its data as a product others consume)
3. **Federated governance**
4. **Self-serve data infrastructure as a platform** (this one is **optional**, in my experience)

About the fourth: self-serve infrastructure means a domain is not even dependent on IT for infrastructure. This typically only happens when one domain wants to use something **not used by the rest of the organization** (for example, to test a new technology). In an enterprise this is rare, because common sense says use the services the whole organization uses. In some definitions IT handles that new infrastructure; in others the domain does. It is "semi-decentralized", since fully decentralizing infrastructure is next to impossible.

### When NOT to use data mesh
If the organization is small (an IT team of 2 to 5 developers), data mesh makes no sense. It is for **big organizations with enterprise-level scale.**

Data mesh is not a tool and not a specific layer. It is an **approach to how you organize your projects and ownership.**

---

## 5. Wrapper 4: Medallion architecture

### The problem it solves
Every data engineering workflow does: extract from many sources → transform → store into many destination tables. That is a **multi-step process**, and if every project invents its own number of steps (4 steps in one project, 2 in the next), there is **no standard**. You move to a new project and think "what is this?"

### The standard
**Medallion says: use three layers, and make sure you manage everything inside those three stages.** To be clear, it is a **standard, not a rule.** Names follow medals, hence "medallion".

| Layer | What happens |
|---|---|
| **Bronze** | Ingest and dump the data **as-is** (no transformation). In a lakehouse, you store it in S3 / ADLS Gen2 and so on. |
| **Silver** | **All your transformations** happen here. Some organizations create **two silver layers** depending on needs. |
| **Gold** | **Serve** the data, in the form of **data models**. You cannot serve raw or merely-transformed files, because performance matters: the final serving layer does lots of joins. Reporting and any other team use the gold layer. |

(We go deep on *what kind of data models* in Parts 4 and 5.)

---

## 6. How all of these fit together (the confusion cleared)

When you are new, people say "we use medallion", "we use data fabric", "we use data mesh", "we use lakehouse", and you wonder which architecture is the real one. **All of them. They are not competing options. They are integrated pieces of one architecture.**

- **Lakehouse** → the core storage/architecture concept
- **Medallion** → how we stage the data (bronze, silver, gold)
- **Data fabric** → unified governance, metadata, lineage across everything
- **Data mesh** → decentralized ownership
- **Data marts** → domain-specific subsets for the consumers

Combine them and that becomes **the final data architecture**. That is why architecture is not just a piece of paper with a drawing. You have to think about it at **every layer, every step, every angle** of the data solution. These wrappers are the backbone of modern data architecture that any architect considers.

---

## 7. Processing design

Not "system design" (that is a different topic). **Processing design** is about *how often and in what way data gets processed.* Remember the ADS from Part 1: I asked whether you need real-time, whether you are fine with batch, and how often dashboards must refresh. Those answers drive what follows.

### 7.1 Batch processing
- A **batch** is a collection of something (students, files, anything). Here it is a collection of **transactions** (inserts, updates, changes) accumulated in a database.
- Idea: **let data accumulate, then process it together.** Example: process everything **every day at 9:00 AM**. Whatever accumulated until 8:59 is ingested/processed together as one batch. "Processing" can mean transformation, storage, anything.
- About **80% of solutions** are built this way.
- Typical latency here: **12 or 24 hours**, because we deliberately wait for data to accumulate.

### 7.2 Stream processing
- We want to take decisions in real time, and data is being generated at a high pace, so we want to use it **as soon as possible**.
- Here we mostly work with **message queues / event streams**: **Kafka**, or **Event Hub** in the Azure ecosystem. We store **events** instead of transactions. (You *can* also use a database for streaming, but usually it is Event Hub or Kafka.)
- One event arrives → **process it immediately** instead of waiting.
- **"Real time" is really near real time.** There is always some latency of some milliseconds. There is no true "real time"; books just use the term.
- Streaming pipelines typically refresh every **1, 3 or 5 seconds**, depending on requirements.

### 7.3 Lambda architecture

**Concept:** a **design practice** that combines **both batch and streaming** in one architecture. You get a **batch layer** and a **stream (speed) layer**.

**Running example: a shopping app (the recommendation system).** You browse shoes, click categories, add to wishlist, add to cart. Next time you open the app you see shoe recommendations, in real time. That requires capturing and processing your events instantly.

**The speed layer (real-time path):**
1. All your clicks, searches, wishlist actions and add-to-carts are stored as events in **Event Hub** (Azure's managed way to work with Kafka-style streaming).
2. They are processed by a processing engine, for example **Apache Spark (Structured Streaming)**. (Flink is another option. Spark Structured Streaming is the streaming component of Spark, separate from Spark's batch processing.)
3. Results are stored in an **in-memory database such as Redis**, because this is *quick information to use immediately*, not long-term transaction storage.
4. A **machine learning model** does real-time recommendation using that data.
5. The recommendation goes **back to the application.** Pure streaming.

**The problem:** managers also want to analyze data and take decisions. But the speed layer has no long-term persistent layer. So we add:

**The batch layer (slow layer):**
1. **Sync** the events into a **data lake** (ADLS Gen2). In Azure, Event Hub has a **direct option** to sync/capture to the lake. In AWS you need two services (Kinesis plus Firehose).
2. Use **batch Spark** (normal Spark, not Structured Streaming) to process that lake data.
3. Write the results back to the data lake.
4. Users and managers read from there, since the data is persisted for a long period.

**The merge / serving layer (the third piece):**
- The two layers are not strictly separated at serving time. Before serving, many designs create an **aggregated or merge layer** that has data from both, with **views** for each consumer: a view for the application, for users, for managers and so on.
- **Why merge?** A raw event is not enough on its own. A click only carries a shoe ID. To recommend other shoes you must **join** it to the shoe's category, which lives in the company database or lake (the central/historical data). Those joins and combinations happen in the merge layer. Managers get aggregated information such as what the events were.
- **Reality check:** many organizations do **not** build a merge layer and keep a hard separation. Books always define one, but in the data world *we do not always follow the books*. We serve our stakeholders, and we have freedom.
- The merge layer is **getting more popular**, because managers also want dashboards refreshed in real time, and with AI, agents may consume those dashboards or data and trigger agentic workflows.

> **Lambda summary:** speed layer (events → Spark Structured Streaming → Redis → app) + batch layer (events → lake → batch Spark → lake) + merge/serving layer (views joining both).

### 7.4 Kappa architecture

**Concept:** instead of two layers, **only a streaming layer**. The same stream layer serves **everyone**: the application, business stakeholders, managers, dashboards.

- Same events in Event Hub; **no sync to a data lake**; one stream layer (Spark, Flink, etc.); serve from there (Redis or similar).

**On paper it looks very simple**, because there are no separate layers to manage. In practice it is **complex**, and I would say **only about 5% of solutions** use it.

**Why it is hard:** think about **historical data** and **backfill**.
- *Backfill* = reprocessing data from a past time frame, for any reason.
- In Kappa you need to enable **replay** in the streaming layer to take care of historical data.
- Picture this: a year later a manager says "there was a fault in the data for the third month last year; reprocess it." If your architecture cannot do that, the project is not useful for maintenance. It serves users today (Power BI, Redis and so on), but **maintaining it is not easy.**

**Where it is heading:**
- Kappa is getting more mature over time. Apache Spark's **Structured Streaming** is under active development, and Spark has even added a **real-time mode** that did not exist earlier.
- **Apache Flink** is a very good, increasingly popular alternative. But the **ecosystem** matters: for Spark you have Databricks, Microsoft Fabric and so on; Flink has no equally well-integrated ecosystem, so you would integrate it manually. If it gets an ecosystem, expect it to grow.
- About 90% of solutions the speaker has seen use Spark Structured Streaming.

---

## 8. Quick-recall Q&A for this part

- **Is lakehouse the full architecture?** No. It is the core; you wrap it with marts, fabric, mesh and medallion.
- **Data mart in one line?** A domain-specific subset of the warehouse, easier to secure and manage.
- **Is data fabric a tool?** No. It is an integrated architecture layer (metadata, automation, orchestration, governance, lineage, discovery, security, catalog, integration, virtualization) connecting data across environments.
- **Which Databricks feature is fabric-style?** Unity Catalog.
- **What is data mesh centralizing and decentralizing?** Decentralizes ownership and data; keeps federated governance and infrastructure central.
- **Four principles of mesh?** Domain ownership, data as a product, federated governance, self-serve infrastructure (optional).
- **When not to use mesh?** Small organizations (a handful of developers).
- **Medallion layers?** Bronze (as-is), Silver (transform), Gold (serve as data models). A standard, not a rule.
- **Batch vs streaming latency?** Batch: hours (12 to 24). Streaming: milliseconds to a few seconds ("near real time").
- **Lambda = ?** Batch layer + speed layer (+ optional merge/serving layer).
- **Kappa = ?** Streaming layer only; needs replay for backfills; hard to maintain; used by only ~5%.
- **Why is Kappa risky?** Reprocessing historical data (backfill) is hard unless replay is built in.

---

### Where we go next
**Part 3** moves into the data warehouse itself: Inmon vs Kimball, how a database differs from a warehouse, ETL, staging and core layers, and incremental loading with CDC. Say the word when you want it.
