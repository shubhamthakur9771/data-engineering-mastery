# Apache Airflow Revision Notes — Part 2 of 8
## Core Components & Architecture

> **Covers video:** ~40:00 → ~1:37:00
> **Why this part matters:** Airflow architecture is one of the most important topics in Airflow, much like Spark architecture is in Spark. A lot of interview questions come from here. The good news: once you understand each component on its own, the architecture is just those pieces talking to each other.

---

## 1. Plan of attack

First we meet the **core components** one by one, each with a simple real-world analogy. Then we **put them all together** into the full architecture and trace one DAG from the moment you write it until a worker runs it.

The components, in the order we'll learn them:

1. Metadata database
2. DAG file processor
3. API server
4. Scheduler
5. Executor
6. Workers
7. Queue
8. Triggerer

---

## 2. The components, one by one

### 2.1 Metadata database

**First, what is metadata?** Metadata means **data about data**.

Example: you have a table of **orders**. The orders themselves are the data. But there is also information *about* that data: the **table name**, the **schema name**, the **catalog/database name** where it lives. All of that is metadata.

**What is the metadata in Airflow?** Airflow doesn't process your data and it isn't a data store, so the "data about data" here is information about **your workflows (DAGs)**. Think of a DAG for now as a simple workflow (we define it properly in Part 3). Airflow needs to remember:

- The **definition** of each DAG: its tasks (task 1, task 2, ...) and how they connect
- **When it is scheduled** (say, every day at 2 a.m.)
- **DAG runs**: this DAG ran, and it succeeded or failed
- **Task instances**: each individual task's status. A DAG can fail, and so can a single task (API down, connection failed, etc.)

All of that must be stored somewhere, and the place is the **metadata database**.

- Ideally this is **PostgreSQL**. (The course uses Postgres.)
- It is the **backbone** of Airflow. It was important before, and in the new architecture it is **even more important**, because everything now goes through the database (via the API).

### 2.2 DAG file processor

You write your workflows as **Python files**. Airflow has a special folder for them called **`dags`**.

The **DAG file processor**:

1. **Continuously scans** the `dags` folder.
2. **Parses** (reads / renders) each DAG file.
3. **Extracts the DAG's structure**.
4. Stores a **serialized DAG** in the metadata database.

**What is a serialized DAG?** Your code is Python, but the database needs a storable form. The processor converts the DAG (just that one DAG, not the rest of the file's content) into a **JSON-like representation**: keys and values describing the DAG. That JSON-like object is what gets saved. (You'll see the actual table in Part 4.)

> Writing the code is the easy part today, since AI can generate it. What makes you valuable is understanding what happens behind the scenes: how your DAG is parsed, serialized, stored, and shown.

### 2.3 API server

This is your **front door**, and it is also the **centre point** of the architecture.

- It is the Airflow **web server**. You can use either name.
- It serves the **web UI**, available locally at **`localhost:8080`** (you'll see this in Part 3).
- The front end is built in **React**, and the back end uses **FastAPI**. You don't need to master either; just know that the UI is "fancy boxes and colours" and the real work happens through **API calls** behind each button.

**Example:** you click the **DAGs** button in the UI. That button is attached to an API call. The API server goes to the metadata database, fetches your DAG information, and sends it back to the UI.

But the API server does more than serve the UI. It is the **middleman for everything**:

- You (the user) talk to Airflow through it.
- The **scheduler** and **workers** talk to the rest of the system through it.
- Even the **DAG file processor**, when it wants to write a serialized DAG to the database, does so through the API. It doesn't "magically" write to the database.

> **Rule to remember:** whatever component wants to do something, it calls the API. The API is the middleman.

### 2.4 Scheduler

The scheduler does exactly what its name says: it **schedules**.

> **Scheduler = WHAT and WHEN.**
> It decides **what** tasks need to be executed and **when**. That's it. Nothing else.

If you've defined a DAG to run daily at 4 p.m., the scheduler is the one that figures out "it's time; this DAG's tasks need to run now."

### 2.5 Executor

This is the **most confusing** component, so read carefully.

From the name, you'd assume the executor *executes* your DAG. **It does not.**

> **Executor = HOW and WHERE.**
> It decides **how** and **where** tasks should run. It does **not** execute them.

**Analogy: the building contractor.** When a building is being built, the people who actually build it are the **workers**. Above the workers there is a **contractor** who manages them: "you come tomorrow for the painting, you do the plumbing." The person who ordered the building (here, the scheduler) tells the contractor *what* to build. The contractor then arranges the workers.

- **Scheduler** = the person who orders the work ("run this DAG at 4 p.m.")
- **Executor** = the contractor (the middleman between scheduler and workers)
- **Workers** = the ones who actually do the work

**What do "how" and "where" mean?** It depends on the **type of executor**. There are several, for example:

- **Local executor**
- **Celery executor**
- **Kubernetes executor**

(You don't need the details of each yet.) Examples:

- Running Airflow **locally**: the executor decides tasks can run in parallel, depending on how many CPU cores your machine has.
- Running on **Kubernetes** (common in real-world setups): each task could go to a **different machine**, and there can be many workers. The executor decides which task goes where.

The executor does no work itself. It takes the scheduler's orders, attaches the "how and where" strategy to each task, and **puts them in a queue**. In short, the executor is a **strategy layer** that defines how tasks are submitted for running.

### 2.6 Workers

> **Workers = the components that actually execute (process) the tasks.**

Whatever a task contains (an API call, a bash command, a Python function), the **worker** is the layer where it really runs. The executor is just the strategy; the worker does the real work.

### 2.7 Queue

Your scheduler can generate lots of tasks. This DAG has several tasks, and maybe ten other DAGs are running too. You need a system to **prioritise** them. That is the queue.

**Analogy:** you and two teammates are the only developers (the "workers"). Your manager (the "contractor") keeps throwing tasks at you. One person can't do ten things in parallel, so you need a **queue** so that you take tasks in order of **priority**, and the manager also knows what's really being worked on first. (This doesn't always exist in the corporate world, but Airflow has it.)

With a queue, a free worker **doesn't pick a random task**. It picks the **highest-priority** one.

**Important:** there are **two types of queue**, which will be clear in the architecture section:

1. **Execution queue**: the queue for the **executor**.
2. **The actual queue (Redis)**: the queue that **workers** read from.

> The queue is described as the "second last" or optional component: some setups don't need it, but in the setup used in this course (Redis) it is present.

### 2.8 Triggerer

**Analogy:** you're a developer. You send an email to a stakeholder asking about their problem, and now you're **waiting for their reply**. You are not busy, you are **idle**. You can't say "I'm working" because you're only waiting. So you hand that waiting task to a **junior developer** who shadows you:

1. You send the email, then hand the task to the junior: "please watch for the reply."
2. You're now free, so you take another task (say, an API call or a data-processing script).
3. When the stakeholder replies, the junior tells you: "reply received."
4. You say "I'm busy with the current task, but I'll take it **next, according to priority**." The task goes back into your bucket, and the **scheduler** decides the order.

That junior is the **triggerer**.

> **Triggerer = handles tasks that are waiting (idle) so workers aren't blocked.**

In Airflow terms: if a task is going to wait for something (say it calls an external service to run a long notebook and then waits), you mark it as **deferrable** using a **defer** function in the DAG. The waiting is handed to the triggerer so the worker is freed for other work.

---

## 3. Components cheat sheet

| Component | One-line job | Memory hook |
|---|---|---|
| **Metadata DB** | Stores info about DAGs, runs, task instances, status | The memory / backbone |
| **DAG file processor** | Scans `dags` folder, parses files, stores **serialized DAG** | The reader |
| **API server** | Front end + the middleman for everyone | The front door |
| **Scheduler** | Decides **what** runs and **when** | The planner |
| **Executor** | Decides **how** and **where** tasks run (doesn't run them) | The contractor |
| **Worker** | **Actually runs** the task code | The labourer |
| **Queue** | Orders tasks by priority (execution queue + Redis queue) | The waiting line |
| **Triggerer** | Watches waiting/idle (deferred) tasks | The junior who waits |

By this point you already understand more than half of the architecture.

---

## 4. The full architecture: one DAG's journey

Here is the whole flow, from writing code to execution. (This reflects the **latest** Airflow architecture; if you come from an older version, don't be alarmed that it looks different.)

```
 You (developer)
     │ write Python files
     ▼
 dags/ folder
     │ scanned continuously
     ▼
 DAG file processor ──(parses → serialized DAG)──► API ──► Metadata DB (Postgres)
                                                              ▲
 Scheduler ──(reads DAGs, creates DAG runs)───────────────────┘
     │
     ▼
 Execution queue
     │
     ▼
 Executor ──(adds strategy: how & where)──► Queue (Redis)
                                               │
                                               ▼
                                            Worker ──(runs task, reports status via API)──► Metadata DB
                                               │
                                               └─ if task is deferred ──► Triggerer
```

### Step by step

1. **You write DAGs** in the `dags` folder. These are simply Python files (name them whatever you like, e.g. `dag.py`).
2. The **DAG file processor** parses those files and prepares the **serialized DAG**.
3. It stores that in the **metadata database**, but **via the API**. In the latest versions, components don't talk to the database directly. (This is built in; you don't call any API yourself.)
4. As soon as a DAG is stored, the **scheduler** takes over. It **reads the DAG** from the database (again via the API) to see what the DAG contains and at what time it needs to run. It then **creates DAG runs** and puts the tasks into the **execution queue**.
5. The **executor** picks up those tasks, decides the **strategy** (how and where), and puts them into the **real queue**, which is **Redis**, along with that strategy.
6. A **worker** takes a task from the Redis queue, respecting the **priority order**, and **executes** it.
7. The worker writes the **result/status** back to the metadata database, again through the API.

### The deferred-task loop (triggerer)

Say one task makes an API call to process a big notebook (on a cloud service such as AWS, Databricks, or Azure, for example). Big data processing takes time, so the task would sit idle. You mark it **deferrable** with the defer function:

1. The idle waiting is handed to the **triggerer**.
2. When the wait is over, the rest of the task's code still needs to run. **The triggerer cannot run it** (it is only the junior who monitors). It also does **not** hand the task directly to a worker.
3. Instead, the triggerer **changes the task's state** and that is saved in the **metadata database**.
4. The **scheduler** sees the updated state, puts the task back into the **execution queue**, then it goes through **Redis** again, and a **worker** finishes the remaining code.

That is the complete cycle.

---

## 5. "Why does the official diagram look different?"

You may notice that the official documentation shows **only the API server** talking to the metadata database, while other diagrams draw arrows from the scheduler, processor, and workers to the database too. Both are correct. Here is the resolution:

- In **Airflow 3.0+ / 3.1+**, **no component talks to the metadata database directly**. Everything goes through the **API**.
- The scheduler, DAG processor, and workers **do** call APIs, but those are **in-place (internal) API calls** that happen automatically and require no explicit action from you.
- The API server is the explicit one: **you** click a button and an API call is triggered.

So the extra arrows in the more detailed diagrams just show those internal API calls. Every communication is still made through the API.

> When explaining architecture (in an interview, for example), present the detailed version and mention that component-to-database communication happens via in-place API calls. The latest published Airflow book shows this same architecture too.

---

## 6. Single-node vs multi-node setups

- In this course you run everything on **one machine** (a **single-node** architecture) through Docker. This is just for learning.
- In the **real world** you have more resources, so each component can be **isolated**: a dedicated machine for the API server, one for the database, one or more for workers (there may be *many* workers), one for the executor, and so on. This is a **distributed / multi-node** setup, where parsing, scheduling, and executing can each live in a different environment.
- There is **no single fixed layout**. It depends on your requirements. For instance, you might run everything on one machine and the database on another. The trade-off: **you must take care of communication between those machines**.

So the official documentation has several diagrams: one for **component-level communication** (the standard one) and others for **multi-node** layouts.

---

## 7. Quick recap

- **Metadata DB** (Postgres): stores DAG definitions (serialized), schedules, DAG runs, task instances, statuses.
- **DAG file processor**: scans `dags`, parses files, writes **serialized DAGs** to the DB.
- **API server**: the UI plus the **middleman** between everything (React front end, FastAPI back end, port 8080).
- **Scheduler**: **what** and **when**.
- **Executor**: **how** and **where**. It's a strategy layer, **not** the thing that runs your code.
- **Worker**: **actually runs** the tasks.
- **Queue**: prioritisation. **Execution queue** (executor side) and **Redis queue** (worker side).
- **Triggerer**: handles **deferred (waiting)** tasks so workers aren't blocked. It only changes state; it doesn't run the rest of the code.
- In Airflow 3.x, **components reach the database only through the API**.

### Self-check questions

1. What is metadata, and what is the metadata in Airflow?
2. What exactly does the DAG file processor do, and what is a serialized DAG?
3. Why is the API server called "the middleman"?
4. Scheduler vs executor: what does each one decide? (Use "what/when" and "how/where".)
5. Does the executor run your code? Who does?
6. What are the two queues, and which component feeds each?
7. When is a triggerer useful, and why can't it run the rest of a deferred task by itself?
8. Walk through the full journey of a DAG, from the `dags` folder to a worker finishing a task.
9. Why do some diagrams show arrows to the database from every component while the official one shows only the API server?

---

*Next: **Part 3 — Core Concepts (DAG, task, operator), Docker & installation, and the Airflow UI tour.***
