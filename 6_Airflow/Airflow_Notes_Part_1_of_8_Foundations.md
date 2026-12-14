# Apache Airflow Revision Notes — Part 1 of 8
## Foundations: What Airflow Is, What It Is Not, and Why It Exists

> **Covers video:** 00:00 → ~35:00
> **Series map:** 1 Foundations → 2 Core Components & Architecture → 3 Concepts, Docker & Installation, UI Tour → 4 First DAG, Versioning & Operators → 5 XComs, Parallel Tasks & Branching → 6 Scheduling → 7 Incremental Load, Templating & Special Dates → 8 Assets & DAG Orchestration

---

## 0. How to use these notes

Read them like a conversation. Each part follows the same order the course follows, so if you forget *why* something exists, scroll up a section and the answer is usually there. The code files from the repo are tied to the parts where they are first built (Part 4 onwards). This first part is pure concepts, and it is the foundation for everything else, so don't skip it.

---

## 1. Why this course, and what to expect

- Airflow has been **upgraded heavily**. Versions **3.0 and 3.1** changed a lot: new SDK, new architecture, new UI, new concepts. This course is built on the **modern Airflow SDK**.
- It is **beginner friendly**. You don't even need to know what Airflow means yet.
- If you worked with Airflow **2.x**, it is still for you, because many things you knew have changed.
- The way to learn: **follow along with every lab.** Watching is not enough; you need to type the code and run it.
- The end goal: you can confidently build **ETL-style pipelines (DAGs)** with Airflow.

Topics you will meet along the way: DAGs and tasks, operators, XComs, parallel tasks, branching, scheduling (presets, cron, delta), catchup, incremental loading with templating, special-date schedules, **assets**, and **orchestrating one DAG from another**.

---

## 2. What is Airflow?

### 2.1 The one-line answer

**Apache Airflow is an open-source framework (platform) that acts as an _orchestrator_.**

The word *orchestrator* is the important one. To understand it, forget Airflow for a minute and look at a normal data engineering situation.

### 2.2 The problem Airflow solves

Imagine you are a data engineer with this job:

```
 Source 1: SQL database ─┐
                         ├──►  Python script  ──►  S3 / Data Lake (e.g. ADLS Gen2)
 Source 2: some API    ──┘      (extract & load)            │
                                                            ▼
                                                  PySpark job (clean / transform)
                                                            │
                                                            ▼
                                       Data warehouse (Redshift, Snowflake, ...)
                                                            │
                                                            ▼
                                  Downstream users: data analysts, data scientists
```

Say your job ends once the warehouse is loaded. Even in this small example you face **two big problems**:

**Problem 1 — Sequence.**
The extract step must finish *before* the process-and-load step starts. You cannot run the second task before the first. Something has to enforce the order.

**Problem 2 — Repetition.**
Suppose you somehow solved the order. Now this whole workflow has to run **again and again**: daily, hourly, weekly... Something has to repeat it on a schedule, automatically.

These two problems (order + repetition) are the main ones Airflow solves. They are not the *only* things it does, but they are the core.

### 2.3 What "orchestration" means

The word comes from **music**. Picture an orchestra conductor with musicians who play different instruments:

- The flute player must play **after** the guitarist.
- Two players must play **in parallel**.
- The pianist plays only **after** those two are done.

The conductor doesn't play any instrument. They just tell everyone **what to do and when**. That is orchestration, and that is what Airflow does for your tasks.

> **Remember:** Airflow *directs* the work. It does not do the work itself. This idea comes back strongly in Section 3.

### 2.4 Why use Airflow? (the benefits)

1. **It is very Pythonic.** Airflow is basically a Python library (a Python SDK). If you know Python, you can work with it. You don't have to learn some out-of-the-box language.
2. **It gives you a great UI** where you can see, run, and monitor your workflows. (You will tour it in Part 3.)

---

## 3. What Airflow is NOT

This section is important because, once you start using Airflow, you will feel tempted to do many things with it "because you can." Knowing what it is *not* keeps you from misusing it. It is also a very common interview topic.

### 3.1 Airflow is **not a data processing framework**

- **Never rely on Airflow to process your data.** Data processing is the job of frameworks like **Apache Spark**.
- *Why do people get confused?* Airflow's architecture distributes the processing of **DAGs** (the workflows) across workers. People see that and assume "so I can distribute my *data* processing here too." That is wrong. Distributing *workflow execution* is not the same as processing *data*.

### 3.2 Airflow is **not a real-time / streaming framework**

Think about how often your data arrives:

| Data arrival pattern | Is Airflow a good fit? |
|---|---|
| Daily | ✅ Yes |
| Hourly | ✅ Yes |
| Every 15 / 20 / 30 minutes | ✅ Still fine |
| **Continuous stream** (IoT sensors, smart thermostats, microsecond-level events) | ❌ **No** |

With IoT-style data, events keep arriving without stopping, like a never-ending stream. Airflow cannot handle "dump my data in real time." It works with discrete **runs** of a workflow, not endless streams.

### 3.3 Airflow is **not an ETL tool**

This one confuses almost everyone, because the pipeline above *looks* like Extract → Transform → Load. So can we call Airflow an ETL tool? **No.**

A real **ETL tool** can do all three steps *by itself*:

- **Azure Data Factory** can extract, transform, and load data. It's an ETL tool.
- **AWS Glue** can extract, transform, and load data. It's an ETL tool.

**Airflow can only schedule and orchestrate.** It will say things like:

- "Run this Python script to extract data." Done. It just *invokes* the script.
- "Now process the data." It will **not** process it using Spark on its own. It only makes an API call, or invokes a function, that tells *some other system* to process the data.

In other words, Airflow says: *"Whoever is responsible for processing this data, go process it. I don't care how. I only tell you **when** and **what**."* It has no built-in capability to process data itself.

| | ETL tool (ADF, Glue) | Airflow |
|---|---|---|
| Can orchestrate | ✅ | ✅ |
| Can itself process / transform data | ✅ | ❌ (it only triggers other systems) |
| Category | Complete ETL tool | **Orchestration tool only** |

### 3.4 Then why use Airflow instead of ADF or Glue?

It comes down to your **requirements**. Airflow is:

- **Open source.**
- Very good at running **parallel tasks** and running **many DAGs in parallel**, with strong **scaling**.
- **Code-first**, so you get much more control.

A good real-world signal: **Microsoft Fabric**, a very low-code/no-code platform, has its own Data Factory, and it *still* introduced **managed Airflow jobs**. Why? Because when you want to orchestrate with more control and more scale through code, Airflow is the answer. If a low-code platform makes room for Airflow, Airflow clearly matters.

Airflow also supports practical patterns such as **incremental loading**, which you will build later in the course.

---

## 4. "I know Python. Why can't I just write a script?"

This is a fair question, and the answer shows whether you learned the *concept* or only the *tool*.

### 4.1 A simple flow — a script is fine

```
Task 1 ──► Task 2 ──► Task 3
```

You can write three Python functions and call them one after another. No problem. Airflow is not needed for this.

### 4.2 A realistic flow — the script gets painful

```
              ┌──► Task 2 ──┐
Task 1 ───────┤             ├──► Decider ──┬──► Task 4
              └──► Task 3 ──┘   (if/else)  └──► Task 5
```

Now you have:

- Tasks that run **in parallel**
- A step that runs **only after both** parallel tasks succeed
- A **condition** (if this, run Task 4; if not, run Task 5)

You *could* build this in Python. It is not impossible. But it becomes **complex**, and the complexity is not only about ordering:

- You must maintain the order and parallelism.
- You must also manage **state / context**: how data and status travel from one step to the next.

### 4.3 A side note for people with an AI-engineering background

If you have used **LangGraph**, Airflow will feel familiar in one way: both orchestrate **nodes and edges**, and both pass **state** from one node to another. (LangGraph later added things like long-term memory, short-term memory, and human-in-the-loop, but that's a different topic.) If you haven't heard of LangGraph, skip this point; nothing depends on it.

**Bottom line:** a script can run steps in order, but orchestration is about much more than automating an order. It includes parallelism, conditions, state, retries, and scheduling.

---

## 5. How Airflow actually runs a workflow (walkthrough)

Two small vocabulary items first:

- **Node** = one box in the diagram (a task, an isolated piece of work).
- **Edge** = one line/arrow connecting the boxes (a dependency).

Now walk through the example flow from Section 4.2:

1. **Task 1 runs first.** Not because it is "at the top", but for the technical reason that it has **no upstream dependency**. Nothing needs to finish before it.
2. When Task 1 succeeds, **Task 2 and Task 3 start in parallel.** Both are now free to run, so they run at the same time.
3. **The step after them waits for both.** If **either** parallel task **fails**, the next step will **never run**. It needs *all* upstream tasks to succeed.
4. If both succeed, the flow reaches the **Decider** (the branching node). The decider *chooses* which path to follow. For example: "run Task 4 if the data came from the SQL source, run Task 5 if it came from the API."
5. The chosen path **runs**, and the other path is **skipped**.

So you now know the basic rules of how Airflow thinks:

- A task runs only when **all its upstream tasks have succeeded**.
- A failed upstream task **blocks** everything downstream of it.
- A decision node **picks** which branch runs; the rest are skipped.

You will build every one of these patterns in code (parallel tasks and branching in Part 5).

---

## 6. Quick recap

- **Airflow = open-source orchestrator.** It decides **what** runs and **when**; it doesn't do the heavy work.
- Problems it solves: **ordering** tasks and **repeating** them on a schedule.
- Benefits: **Pythonic**, great **UI**, open source, strong parallelism and scaling.
- **Not** a data processing framework (use Spark), **not** real-time/streaming, **not** an ETL tool (ADF/Glue can transform data themselves; Airflow only triggers).
- A script can handle simple flows, but **parallelism + conditions + state** make orchestration necessary.
- A task runs only when all its upstream tasks succeed; failure blocks downstream; branches pick one path and skip the other.

### Self-check questions (answer out loud)

1. In one sentence, what does "orchestrator" mean in Airflow?
2. Name the two problems from the data-engineer scenario that Airflow solves.
3. Why shouldn't you process big data *inside* Airflow?
4. Why is Airflow a poor fit for IoT sensor streams, but fine for 15-minute batches?
5. ADF and Glue are ETL tools; Airflow is not. What is the difference?
6. Why does Task 1 run first in a flow? (Hint: it's not because it's drawn at the top.)
7. If one of two parallel tasks fails, what happens to the task that depends on both?

---

*Next: **Part 2 — Core Components & Architecture** (metadata database, DAG file processor, API server, scheduler, executor, workers, queue, triggerer, and how they all work together).*
