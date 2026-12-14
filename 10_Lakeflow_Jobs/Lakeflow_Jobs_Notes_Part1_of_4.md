# Databricks Lakeflow Jobs – Revision Notes
## Part 1 of 4: Fundamentals (What are Jobs, Orchestration, DAG, Why Lakeflow Jobs, Tasks)

> **Series map**
> - **Part 1** – Concepts: orchestration, DAG, jobs vs pipelines, why Lakeflow Jobs, tasks *(this file)*
> - **Part 2** – Free Edition setup, first job hands-on, task settings, "run if" dependencies, if/else conditions
> - **Part 3** – Loops (For Each), dynamic values, task values (set/get), repair run
> - **Part 4** – Passing values with SQL, real-time ingestion scenario (array → loop), mapping table, alerts, scheduling/triggers, task types, job parameters, compute, notifications, wrap-up

---

## 1. What this course is about

This is a roughly 3-hour masterclass that takes you from zero to being an advanced Databricks data engineer **on the orchestration side**.

- Databricks has recently added an **orchestration framework inside Databricks itself**: **Lakeflow Jobs**.
- It is in high demand in 2025 and the demand will keep growing in 2026, because it **removes the dependency on third-party orchestration tools**.
- Everything is covered **from scratch**. You do not need experience with any orchestration tool. We start with fundamentals and then keep adding challenges and real-world scenarios.
- Goal: a one-stop solution to master orchestration inside Databricks.

### Naming changes you should know about
Databricks has been changing its naming (small naming changes, but big changes underneath), especially after mid-2025:

- **Lakeflow Jobs**
- **Lakeflow Pipelines**
- **Lakeflow Designer**
- **Lakebase**

So if you haven't heard the term "Lakeflow Jobs" – don't worry, by the end you'll be comfortable with it.

### Is this the same as "Declarative Pipelines"?
**No.** It's *not* the same thing and not even 1% the same – don't assume it's just a rename. Declarative pipelines (Delta Live Tables / ETL pipelines) are a different topic. Lakeflow Jobs is a completely different feature (orchestration).

### Prerequisites
- Works whether you're already using Databricks day to day, or you only know a bit of it.
- Helpful basics: **what a notebook is**, **basic SQL**. (If you've used Jupyter notebooks and can write SQL queries, you're fine.)
- **PySpark is not required** for this course.
- Understanding of **ETL pipelines** is *good to have, not mandatory*.
- Tip: keep a notebook/notes handy – take notes as you go.

---

## 2. Jobs vs Pipelines – the key confusion to clear first

This is a major point of confusion (even for the instructor in the past), so understand the base properly, otherwise the rest of the course will feel lost.

### What are Jobs?
> **Jobs = the tool/way to orchestrate your work.** They are for **orchestration**.

### What is "orchestration"?
- The word is borrowed from the **music industry**: an orchestrator (conductor) tells everyone what to do and **when** – "you are the singer, sing this", "you are the guitarist, play now", "you on piano, play at that point".
- Jobs do the same for your data work.

Concretely: you have developed code (in Databricks, that means notebooks, SQL queries, etc.). Now you need to **create a flow that starts at point A and ends at point B**, and everything that happens between A and B is your **orchestration**.

### DAG – the more technical name
Another (more technical) name for orchestration is **DAG = Directed Acyclic Graph**.

- Think of a graph with **nodes** (points): point A, point B, point C.
- **Directed**: you tell B "run only if A is completed", and C "run only after B". Example: A → B → C is a complete DAG.
- **Acyclic**: it **never goes back** – C will not trigger A again.

**Orchestration vs DAG (the instructor's opinion):**
- *Orchestration* is the broader word – an orchestrator **could** build cyclic workflows (e.g. "after the last verse, go back to the singer again").
- *DAG* is the more accurate term in data engineering because pipelines **don't loop back to the start**. (Infinite loops are possible in rare, exceptional organizations, but are very uncommon.)
- Scheduling does **not** make it cyclic: if you schedule a run at 5 PM and again at 6 PM, the 6 PM run is simply **a new instance of the DAG starting from A** – it is not "C going back to A".
- "Orchestration" is used widely because it's a fancy, easily adopted word, but understand the behind-the-scenes meaning: in practice, we build **acyclic** flows.

### In Databricks, what are Jobs called?
- Databricks jobs = **Workflows** (technical word). "Jobs" and "Workflows" are the same thing.

### How are Jobs different from Pipelines (in Databricks)?
(Note: this is specific to Databricks – in some other tools "pipelines" are equivalent to "jobs", in others not.)

| | **Pipelines (Databricks)** | **Jobs / Workflows** |
|---|---|---|
| Purpose | **Process your data** (can also have a DAG inside) | **Orchestrate** work |
| Scope | Typically built for one purpose/item | Can orchestrate many things, including pipelines |

**Example to lock it in:**
- You build one pipeline for the **Bronze** layer, another for **Silver**, another for **Gold** – three different pipelines.
- You want to run **Silver after Bronze**, and **Gold after Silver** (the pipelines themselves, as whole units).
- You can orchestrate these pipelines **inside a Job**.

So: *pipelines are like "many small units of work"; jobs sit on top and orchestrate them.*

### What can a Job orchestrate? (Almost anything)
Not only pipelines. You have a lot of freedom:
- **Conditionals** (if/else) – "if this happens run this, else run that".
- **Control flow / loops** – run something in a loop.
- **Individual activities** – notebooks, SQL, etc. (covered in detail later).
- You can even run **jobs inside jobs**.

---

## 3. Why Databricks Jobs? (Why were they introduced?)

Questions you may have:
1. Many companies already use Databricks – how were they orchestrating before?
2. If Lakeflow Jobs are new, what do companies use instead?
3. Why do we need them at all?

**How it works today in most organizations:**
- **Azure Data Factory (ADF)** (very popular orchestration tool in the cloud industry, very compatible with Databricks) – also Azure Synapse Analytics pipelines (same idea from the pipeline point of view).
- **Apache Airflow**, and many other orchestration tools.

**Why Databricks built its own:**
- Demand for Databricks is growing rapidly – companies rely on it as an amazing platform for big data, data engineering, data science, data analytics.
- Since Databricks can already do almost everything, they thought: *why not orchestration too?* → so there's **the least dependency on any other tool**.
- Big advantage: Databricks is available on multiple clouds. If orchestration lives **inside Databricks**, it's **equally compatible and efficient on all clouds**, because orchestration is no longer tied to one cloud's separate tool.
- Companies are moving to Databricks quickly, so they will use Databricks Jobs **more and more in the future**.

**Maturity:** It existed earlier in **public preview / testing** and nobody talked about it. Now it's **generally available (production-ready)** – that's why it's the hottest topic now and an even more important skill.

**Career angle:**
- Lakeflow Jobs aren't only for data engineers. A data engineer who knows them can **orchestrate work for data scientists** too (who are usually less proficient with pipelines). So you contribute to **data science / AI projects** as a data engineer as well.
- This is how you **stand out**: Databricks isn't just about writing PySpark code – it keeps adding things you need to master.

---

## 4. What are Tasks? (Core technical term)

> A **Job** is made up of one or more **Tasks**. A task is one unit of work inside the job (e.g. run a notebook).

### Example 1 – simplest job
- You have one notebook to run daily at 8:00 AM.
- Create a job → create **one task** (e.g. "task A") that runs the notebook.
- That's the simplest Databricks job possible.

### Example 2 – two tasks in sequence
- Notebook A and Notebook B; B must run **after** A.
- Create two tasks: Task (Notebook A) → Task (Notebook B).

### Example 3 – parallel tasks
- Notebook A, B, C. Run A first; **after A**, run **both B and C**.
- You can't chain them as A → B → C (that would make C wait for B). Instead make **B and C parallel tasks**, both depending on A.
- Result: A runs first, then **B and C run together** (parallel, not in series).

Key points:
- There can be **many tasks, no limit**.
- These are very basic examples; later we'll cover complex, industry-level pipelines.

---

## 5. Quick revision checklist (Part 1)

- [ ] Jobs = orchestration = Workflows (same thing in Databricks).
- [ ] Orchestration word comes from music; DAG = Directed **Acyclic** Graph (more technical, never loops back).
- [ ] Scheduling a job twice = two separate instances of the DAG, not a cycle.
- [ ] **Pipelines process data; Jobs orchestrate** (including pipelines, loops, conditionals, other jobs).
- [ ] Bronze → Silver → Gold example: three pipelines orchestrated inside one job.
- [ ] Why: reduce dependency on ADF/Airflow/etc., cloud-agnostic orchestration inside Databricks, now GA, useful for data science/AI work.
- [ ] Job = collection of **tasks**; tasks can be sequential or **parallel**.
- [ ] Lakeflow Jobs ≠ Declarative Pipelines.

**Next → Part 2:** setting up Databricks Free Edition, creating the first job, task settings, "run if" dependencies, and if/else conditions.
