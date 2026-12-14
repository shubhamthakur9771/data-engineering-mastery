# Declarative Pipelines (SDP / DLT): Revision Notes
## Part 1 of 6: Foundations, the Big Picture and the Building Blocks

> **How to read these notes:** read them like I'm sitting next to you explaining the topic. Everything here is meant to bring the whole course back to you quickly, in the same order a learner would meet it. Code and hands-on work start in Part 2 onward; this part builds the mental model you need before touching any code.

### The 6-part map

| Part | What it covers |
|---|---|
| **1 (this one)** | Why declarative pipelines exist, naming/history, Spark recap, benefits, key components (flows, datasets, pipelines) |
| 2 | Free Edition workspace, UI and settings, the pipeline editor, project/folder structure, how to run and dry-run |
| 3 | Datasets hands-on: streaming tables, materialized views, views, and the experiments that prove how each one processes data |
| 4 | Special flows and rules: append flow, Auto CDC (SCD type 1 and 2), expectations (data quality), parameters |
| 5 | Capstone project: a sales data warehouse with bronze, silver and gold (dimensions, fact, business view) and incremental validation |
| 6 | Operating it: monitoring, development vs production, notifications, settings/YAML, scheduling, jobs, deployment, plus a final cheat sheet |

---

## 1. What are we even learning? (names, history, timing)

Let's start with the naming, because it confuses everyone at first.

- There used to be a framework called **Delta Live Tables (DLT)**. It was a revolutionary ETL framework and it became hugely popular.
- Databricks then launched **Databricks Declarative Pipelines**, also called **Lakeflow Declarative Pipelines**. It is built **on top of DLT** with major changes and some amazing add-ons.
- Databricks then **contributed this framework to Apache Spark**. In open-source Spark it is called **Spark Declarative Pipelines (SDP)**. So DLT is now, indirectly, part of Apache Spark.

So we have three names for one family:

| Name | Where you'll hear it |
|---|---|
| Delta Live Tables / **DLT** | The old and still-popular word. People will keep saying "DLT" for a long time. |
| Lakeflow / Databricks Declarative Pipelines | The Databricks product name today |
| **Spark Declarative Pipelines (SDP)** | The open-source Apache Spark framework |

In these notes I'll use **SDP**, **DLT** and **declarative pipelines** interchangeably, because that's how people talk.

**Is SDP the same as DLT?** Short answer: yes. Smart answer: not really. The underlying architecture and the core idea are the same, but there are many new APIs, renewed syntax and changed decorators, so it is not just a rename.

**Why it's a big deal:** Spark 3.0 (adaptive query execution and friends) changed the data engineering industry. Declarative pipelines are being treated as the next shift of that size, a change that only comes every few years. Databricks improved a lot in 2024 and again at the mid-2025 summit, and declarative ETL frameworks are expected to become the standard way to build pipelines.

> **Timing note:** the material was recorded in mid and late 2025. Some details (what is available in open-source Spark vs only on Databricks, exact API names) are still moving. I'll flag those spots; always cross-check the current docs before relying on them.

### Prerequisites
- Basic **PySpark**: reading data, filter, join, union, groupBy, aggregations.
- Basic **Databricks** knowledge (what it is, why we use it).
- Very basic Python **or** SQL. No advanced level needed.
- **Zero** DLT experience is needed; everything is built from scratch.
- If you already know DLT, treat the newer API changes as the "what's new" part.

### Why it helps your career
Everyone writes "I know Databricks" on a resume. "I built a solution using declarative pipelines" signals you learn modern things. Spark has had both a hands-on skill (writing transformations) and a deep skill (optimizing jobs). We'll see below why the second one matters less now.

---

## 2. Quick Spark recap (just enough to place SDP)

**Apache Spark** is a framework for **distributed computing**.

Imagine 1 TB of data. You can't process it on one machine in one go, so you distribute the data and the load.

- **Hadoop MapReduce (the traditional way):** mappers distribute the data, reducers collect and aggregate and return results. The drawback was that **intermediate results were written to disk** and read back again and again. That back-and-forth was slow.
- **Apache Spark (around 2008/2009):** do the processing **in memory (RAM)** instead of writing every intermediate result to disk. Spark can still write to disk sometimes (this is called **spilling**), but that's the exception, not the rule.

**PySpark** is the **Python API/wrapper** on top of Spark. Spark is a framework, not a way to write code. Code was first written in Scala and Java, and later a Python module was built so Python developers could use it. You write Python (the `pyspark` library); behind the scenes it talks to Spark, which builds the **unresolved logical plan → logical plan → physical plan** and executes it.

> **Where SDP fits:** SDP is a Python package on top of PySpark (`from pyspark import pipelines`). PySpark is not going away. What changes is the *way you write* PySpark code.

### The two halves of Spark work
1. **The "what" part:** transformations, filters, joins, groupings, aggregations.
2. **The "how" part:** optimizing jobs, number of partitions, coalescing, salting, caching, executors, memory, task scheduling.

SDP takes over **the second half**. You only focus on the first. That has a hiring consequence: people used to be selected because they knew how to **optimize** Spark jobs (everybody can write basic PySpark, especially with AI assistants in the editor). Now the differentiator becomes knowing **how to write PySpark with SDP**. You still need the PySpark fundamentals (filter, join, union, groupBy, aggregations), but you don't need to obsess over partitions, coalescing and salting.

---

## 3. What is SDP? Declarative vs imperative

When you work with data in Spark you want to focus on **what** you want to do with the data, not **how** Spark executes it under the hood. That is exactly what declarative pipelines give you.

- **Imperative** (traditional): you give step-by-step instructions *and* worry about execution (partitions, executors, memory, caching).
- **Declarative** (SDP): you define a series of transformations and actions in a clean, readable way, and Spark/the framework figures out the **most efficient execution plan**.

The catchphrase to remember:

> **You declare *what* you want. The framework takes care of *how* it's done.**

### Example: top products by revenue
A declarative description of a sales requirement reads like this:

`read the dataset → filter for completed orders → calculate revenue → group by product → sort → write results`

You never tell Spark how to shuffle or partition. It decides the best way to run the plan.

> **Compare:** this is the same mindset as writing SQL, or dbt models. You describe the result; the engine plans the execution. Notice also that the dependencies between your steps are *discovered* from your code (more on this soon), unlike an orchestrator where you wire task A to task B yourself.

---

## 4. Why SDP? (the overhead it removes)

### 4.1 Less operational overhead
With imperative Spark code you spend time on:
- manually creating **partitions**,
- **coalescing** data before writing,
- **caching** tables,
- **tuning** performance,
- worrying about **task scheduling** and **memory optimization**.

Declarative pipelines handle these automatically. You describe a flow of operations (filtering, joining, aggregating) and Spark handles the rest. That:
- **reduces bugs** (you only define what you want),
- **improves performance** (the framework's authors know the best techniques, better than most of us),
- makes pipelines **more robust**.

**Industry impact (the motivation):** historically, Spark was a niche area where "you need 5 or 10 years of experience" because of advanced optimization. When even partitioning, coalescing and caching are automatic, the barrier drops. Companies don't want to spend resources figuring out how to optimize Spark jobs; they want people who can write the logic. Knowing SDP becomes the key skill.

### 4.2 Less code
SDP doesn't only remove optimization work; it **shortens the code itself**.

Take **Slowly Changing Dimension (SCD) Type 2**. Built the traditional way it needs lots of steps: detect changes, update records, mark old rows as expired, maintain history, handle duplicates and ordering. It's easily **300 to 500+ lines** that you must then optimize.

With SDP there's a special API, **Auto CDC**, that reduces all of that to a few lines of configuration (about 10 lines per dimension).

**Why this matters for teams (a real situation):**
- Developer A writes 500+ lines for SCD2 in a notebook.
- Developer B joins and says "my coding style is different, please explain yours."
- A bug shows up a month later and you explain again. And again.

A framework API fixes this. Everyone's SCD logic looks the same: a short, standard call. There is real code behind that API, but the front-end you see is one standard function. Understand the concept first; the code in Part 4 will then feel easy.

**Numbers worth remembering:** one SCD type (1 or 2) in hand-written Spark is roughly 300+ lines; both together roughly 800 to 900 lines. With SDP, both are about 20 to 30 lines including comments and blank lines. The only difference between the type 1 and type 2 call is a single value.

---

## 5. The benefits, one by one

When people say "everyone's asking about DLT in interviews", these are the reasons. Learn them as a list; they are classic interview material.

1. **Built-in data quality checks (expectations).**
   Rules you attach to your datasets. Example: "this column must never be null". If a record violates the rule you decide the action: **warn** (keep the record, raise a warning), **drop** the record, or **fail** the whole flow. No extra handling code is required. (Full treatment in Part 4.)

2. **Automatic dependency management.**
   Every ETL pipeline has a DAG (a fancy name for "which activity runs after which"). Normally you maintain it. With declarative pipelines you don't: the framework works out what runs first, second and third and builds the whole **lineage** for you. How it knows is simple, and we'll prove it in Part 3: it looks at what each dataset **reads from**.

3. **Incremental processing (change capture).**
   In the big data era you can't reprocess everything every time. The pipeline processes **only new data**. You sit back.

4. **Unified batch and streaming.**
   Normally you write separate code for batch and for streaming. Spark Structured Streaming makes that easier (same APIs) but you still manage a lot. With declarative pipelines it's the **same code**. Whether you read incrementally (stream) or in batches depends on **how you read and which kind of dataset you create**: `read` vs `readStream`, streaming table vs materialized view.

5. **Declarative simplicity.**
   Only basic Python or SQL is needed. You don't manually orchestrate, don't manually configure each load, transform, monitor and quality-check step.

6. **Built-in operational features** (you'll see these in Part 6): a pipeline monitoring UI, per-dataset metrics, email notifications on failure, scheduling, and easy embedding inside jobs.

---

## 6. The key components (the three words you must own)

SDP revolves around three concepts: **Flows**, **Datasets** and **Pipelines**.

```
Source ──► [ FLOW: read + transform + write ] ──► DATASET (streaming table / materialized view / temporary view)
                                    \
        many flows + datasets together = a PIPELINE (a DAG)
```

### 6.1 Flows
Whatever you do in Spark, the high-level goal is the same: **read data from somewhere → process it → write it to a target**.

> A **flow** is the foundational data processing concept in SDP. It **reads from a source, applies your processing logic (transformations, filtering, cleaning...), and writes the result to a target dataset.** A flow supports **both streaming and batch semantics**.

So: *reading + transformation + writing = a flow.* That's it.

**Flow types:**
- In Spark Structured Streaming there are three output modes: **append, update, complete**.
- With SDP's streaming flow today, the plain flow is **append**.
- On top of that there are **special flows** you'll learn: the **append flow** (many sources into one target) and **Auto CDC** (upserts / SCDs).

### 6.2 Datasets
> A **dataset** is a queryable object that is the **output of a flow** in a pipeline.

When a flow writes its result, it creates something: a table or a view. That "something" is a dataset. There are three main types, plus a newer fourth one:

| Dataset | What it is | Behaves like |
|---|---|---|
| **Streaming table** | A managed table (a Unity Catalog managed table) that is also a **streaming target**. Built on Spark Structured Streaming. | Processes only new data, exactly once |
| **Materialized view** | A managed table that is a **batch target**. It stores the query *result*. | Batch, but usually **incremental** under the hood |
| **Temporary view** | A normal view. It **stores no data**; it only holds the query and recomputes it. | Just the query |
| **Sink** (newer, 4th type) | For when you don't want a table-like object but just want to **dump data to cloud storage** (for example a data lake). | An output destination |

Some details to lock in:

**Streaming table**
- Think "streaming target", like in Spark Structured Streaming.
- It handles **incremental ingestion**: only new data is read each run.

**Materialized view**
- In general SQL, a normal **view** is just a saved query. A **materialized view** also **stores the result** of the query somewhere. It is not "a view in the air"; it is a query plus its stored output.
- In general SQL you'd recompute everything every time. In SDP, **most of the time it does not recompute everything**; it computes only the new data. (Part 3 explains exactly how and when it falls back to a full recompute.)

**Temporary view**
- Only the query is stored, no data.
- In the declarative world views come in two flavours: **batch views** and **streaming views**. Which one you get depends on whether you read the source with `read` or `readStream`.

**Sink**
- Introduced as the newer fourth type. Remember it as "write straight to storage (for example a data lake) instead of creating a table-like object", and note that append flows combine well with sinks. It is only introduced conceptually in the course.

So, **whatever you build in SDP, the output of a flow is a streaming table, a materialized view or a temporary view** (and sinks in the newer API). Almost all code revolves around these three.

> **One-line summary to memorize:**
> - **Streaming table** = streaming target (incremental, append-oriented).
> - **Materialized view** = batch target (stored result, incrementally refreshed).
> - **Temporary view** = just a query, no storage.

### 6.3 Pipelines
When people say "pipeline" they mean ETL. In SDP:

> A **pipeline** can contain one or more flows, streaming tables, materialized views and views. It is basically **a DAG of all the components.**

Example: you create a streaming table, then a materialized view on top of it, then another materialized view on top of that. Those objects form a DAG. **You don't build that DAG.** The pipeline works out dependencies and execution order from your code, creates the DAG, and runs it for you.

> **Don't compare it to an Airflow DAG:** in Airflow you *define* every task and dependency. Here you define nothing about the DAG. It's declarative, and the dependencies are inferred from the code.

You can also run **multiple flows (dependent or independent) inside one pipeline**. In real projects you will have many.

---

## 7. A first look at the syntax (so Part 3 doesn't surprise you)

You don't need to memorize this yet. It's here because two generations of the API exist, and you'll meet both when you read tutorials and docs.

**Import style**
- Newer / open-source style: `from pyspark import pipelines as dp`  (the alias `dp` stands for declarative pipelines; some material uses `sdp`, it's just an alias like `pd` for pandas).
- Older DLT style: `import dlt`

**Decorators (what turns your function into a dataset)**

| Goal | Newer `dp` style | Older `dlt` style |
|---|---|---|
| Streaming table | `@dp.table` (read with `readStream`) | `@dlt.table` (read with `readStream`) |
| Materialized view | `@dp.materialized_view` | `@dlt.table` (read with plain `read`) |
| Temporary view | `@dp.temporary_view` | `@dlt.view` |
| Empty streaming table | `dp.create_streaming_table(...)` | `dlt.create_streaming_table(...)` |
| Append flow | `@dp.append_flow(target=...)` | `@dlt.append_flow(target=...)` |
| Auto CDC | `dp.create_auto_cdc_flow(...)` | `dlt.create_auto_cdc_flow(...)` (earlier called `apply_changes`) |
| Expectations | `@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail` | `@dlt.expect_all...` |

Two older habits you can drop in the new style:
- You no longer need the `live.` keyword to reference another dataset in the same pipeline; you just use its name.
- The materialized view now has its own explicit decorator.

In the notes that follow I'll write code in the newer `dp` style and mention the older name where it differs.

**What a decorator does (Python refresher in one line):** a decorator takes your function and wraps it in extra behavior. Here, it takes the DataFrame your function returns and turns it into the dataset you chose. That is why the framework is "declarative": you write a plain function that returns a DataFrame, and the decorator decides what object gets created and manages it.

---

## 8. Where does SDP run? (open source vs Databricks)

You have two options to practice:

1. **Open-source Apache Spark on your machine.** Doable, but you must install Spark and the pipelines package and set up a pipeline project. Installation errors can become a hurdle to learning. In open-source Spark, a pipeline project is described by a **YAML pipeline-spec file** (the "pipeline project" configuration).
2. **Databricks Free Edition.** Recommended for learning. It requires **no cloud subscription, no credit card, no work email** (a normal Gmail works), and SDP / Lakeflow declarative pipelines are available in it.

The guidance: start where installation effort is minimal and focus on learning SDP; once you understand SDP you can explore local setup. In industry you'll normally use a **managed** version (Databricks), not your own Spark install.

**Availability caveats (as of recording):**
- **Auto CDC is only available on Databricks**, not in open-source SDP.
- **Expectations**: it wasn't clear whether they were available in open-source SDP at the time. Treat them as certainly available on Databricks and check the open-source docs for current status.

> **Free Edition vs the 14-day trial:** the 14-day trial is *not* the free edition. When signing up, make sure you pick the **personal-use Free Edition**, which stays free after 14 days.

---

## 9. Part 1 revision checklist

You should now be able to answer these without looking:

1. What are the three names (DLT / Lakeflow-Databricks declarative pipelines / SDP) and how are they related?
2. What do you stop worrying about when you move from imperative Spark to SDP? (the "how": partitions, coalesce, caching, tuning, scheduling, memory)
3. Why does SDP reduce **code** as well as optimization work? (Auto CDC turning 300 to 500 lines of SCD logic into a few lines; same standard API for everyone)
4. List the main benefits: quality checks (expectations), automatic dependency management, incremental processing, unified batch and streaming.
5. Define **flow**, **dataset**, **pipeline** in one line each.
6. Name the dataset types and the difference between a **streaming table**, a **materialized view** and a **temporary view**.
7. What does `read` vs `readStream` decide?
8. What is a sink?
9. Which special flows exist so far? (append flow, Auto CDC)
10. What's only on Databricks? (Auto CDC; and check expectations)

**Next up: Part 2** takes you into the workspace: creating the Free Edition account, the settings you must switch on, the pipeline editor, project/folder structure (root folder, source code folder, explorations, utilities), and how to run and dry-run a pipeline.
