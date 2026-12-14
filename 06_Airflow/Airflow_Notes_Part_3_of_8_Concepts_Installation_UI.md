# Apache Airflow Revision Notes — Part 3 of 8
## Core Concepts (DAG, Task, Operator), Installation with Docker, and the UI Tour

> **Covers video:** ~1:37:00 → ~2:24:00
> **Repo files used in this part:** `docker-compose.yaml`, `.env`, `pyproject.toml`, `.python-version`, plus the empty `dags/`, `logs/`, `config/`, `plugins/` folders.

---

## 1. Core concepts (the vocabulary you'll use constantly)

In Part 2 we studied **components** (things that are deployed and run). Now we study **concepts** (things that you build, deploy, render, and parse). There are three to know right now: **DAG**, **task**, and **operator**.

### 1.1 DAG

**DAG** is just a fancy technical name for a **workflow**. It stands for **Directed Acyclic Graph**. Break the name into pieces:

- **Graph**: a set of **nodes** (boxes = tasks) and **edges** (lines/arrows = dependencies).
- **Directed**: each edge has a **direction**. It tells you the order: from here to here, then from here to here.
- **Acyclic**: there are **no cycles**. After running the last tasks, the flow **cannot go back** to an earlier task and loop.

**Why can't a DAG loop?** Imagine task 4 or 5 finishing and then jumping back to task 1. Task 1 would create another run, then another, and so on: an endless **recursive loop**. So the "acyclic" rule prevents that.

> **Is every workflow a DAG?** No. A workflow is a DAG only if it has **no cycle**. That is the *only* difference between a general workflow and a DAG. Remove the loop-back arrow and it becomes a DAG.

Practical meaning: you **cannot restart the workflow from inside your own logic**; a DAG always moves forward.

### 1.2 Task

A **task** is a **single unit of work** you want to perform. For example:

- make an API call
- run a SQL script
- run a bash script

Each box in your workflow diagram is a task.

**Pro tip: make each task as granular as you can.**
Suppose one task holds 50 lines of code doing lots of things and it fails. You now have to dig through all 50 lines to find what went wrong. With small, specific tasks, you see *which* task failed and debug quickly. (You *can* write a thousand lines in a single task, but you'll be debugging for a long time.)

*(A **task instance** is one specific run of a task. You saw the idea in Part 2: the metadata database stores a status for every task instance.)*

### 1.3 Operator

People often confuse tasks and operators.

> **Operator = the category (type) of a task.** It tells Airflow *what kind* of task you're running.

- Want to run Python? → **Python operator**
- Want to run a shell command? → **Bash operator**
- Want to run SQL? → **SQL operator**
- And so on; there are many operators.

An operator is a **predefined template** for a specific type of task. The official documentation describes it as a *conceptual template for a predefined task that you can define declaratively inside your DAG.* In plain words: it's just a **category of task**, and a **pre-built template** that saves you time.

**Why templates save time. Example with SQL:** if you wrote it all yourself you would: create a connection to the database → create a cursor → write the command → execute it → close the connection. The **SQL operator** does the connection, the query run, and the connection closing for you. You *can* do everything on your own, but using operators makes development efficient.

Airflow ships with a lot of operators built in (core operators plus operators from pre-installed providers).

**One-liner to remember:** *Task = the work. Operator = the type of work it is.*

---

## 2. Installing Airflow

### 2.1 Why installation needs care

Installation is the most critical step, because one small mistake can mess up the whole setup. Deploying and managing Airflow is **not easy**, which is why managed solutions exist: **Astronomer**, **managed Airflow on AWS**, and **managed Airflow in Microsoft Fabric**. (It is similar to Apache Spark: scaling it takes a lot of networking and resources.)

For learning locally, the best way is **Docker**. Without Docker, running Airflow locally is next to impossible.

### 2.2 Step 1: Get Docker working (Windows path shown)

Install **Docker Desktop** (not just Docker Engine). Pick the right build for your machine: Mac, Windows (AMD64 or ARM64), or Linux (e.g. Ubuntu). If you get stuck with Docker, a Docker course with a dedicated installation chapter will help, but you don't need to learn Docker deeply for this course.

**Before installing, check the prerequisites:**

**a) Virtualization must be enabled.**
Open **Task Manager → Performance** and look for "Virtualization: Enabled." It is usually auto-enabled on Windows 11 (and on Windows 10 too in most cases). If not, enable it through the BIOS.

**b) Enable WSL 2 (Windows Subsystem for Linux).**
Docker needs a Linux machine under the hood. In the Windows search bar, type **"Windows features"** → **Turn Windows features on or off**, then tick both:

- **Windows Subsystem for Linux**
- **Virtual Machine Platform**

Click OK and **restart** your machine (the change takes effect after a restart).

**c) Install Docker Desktop, then restart again.**
Open it. It will ask you to sign up. Signing up is optional but useful, since it lets you push images to Docker Hub later.

**d) If it asks to install WSL 2, say yes.**
If you skipped that, install it manually from PowerShell or Command Prompt:

```bash
wsl --install
```

Verify with:

```bash
wsl -l -v
```

At this point you should see at least **docker-desktop** running.

**e) Check Docker uses the WSL 2 backend.**
In Docker Desktop: **Settings → Resources**. You should see that you're using the **WSL 2 backend** (resource limits are managed by Windows).

**f) Install Ubuntu (a Linux distribution):**

```bash
wsl --install -d Ubuntu
```

It will ask you to create a **username and password**; choose anything. Then run `wsl -l -v` again. You should now see **Ubuntu** and **docker-desktop** both running. Docker setup is done.

> **Docker pro tip:** if you close the Docker Desktop window and then can't reopen it by clicking the app, it's because it's *still running in the background*. Click the **small upward arrow** in the bottom-right of the taskbar ("show hidden icons"), find the white **Docker icon** (hovering says "Docker Desktop running"), and click it. In the worst case, restart your computer. Always make sure Docker Desktop is up and running before you start Airflow.

### 2.3 Step 2: Create the project folder

1. Open any code editor (VS Code, PyCharm, any AI editor).
2. Create an **empty folder** (the course uses `airflow tutorial`) and open it.
3. Inside it, create exactly **four folders** (spelling matters):

```
airflow-tutorial/
├── dags/       ← your DAG files go here
├── plugins/    ← custom plugins (operators, hooks, sensors, macros)
├── config/     ← configuration (airflow.cfg gets created here)
└── logs/       ← all logs (DAG processor logs, task logs, ...)
```

They are empty for now and will fill up as we go.

### 2.4 Step 3: Get the official `docker-compose` file

Search for "airflow docker compose" and download the **official `docker-compose.yaml`** that Airflow provides for running on Docker. (The repo already includes a copy.)

> Place it at the **root** of your project, at the same level as the four folders. This is easy to mess up.

This file will create **all the Docker containers**, i.e. all the components from Part 2: web/API server, database, workers, scheduler, executor setup, and so on.

In the repo's version, key things to notice:

- Image: `apache/airflow:3.1.6`
- Executor: **CeleryExecutor**, with **Redis** as the broker (the "real queue" from Part 2) and **Postgres** as the metadata database
- The four local folders are mapped into the container at `/opt/airflow/...` (`dags`, `logs`, `config`, `plugins`)
- Default web login: user `airflow`, password `airflow`

### 2.5 Step 4: Make two changes to the compose file

**Change 1: expose the Postgres port (port mapping).**

Everything in Docker runs in an **isolated environment** and is unaware of your local machine. Postgres normally listens on port **5432**, but from your machine you can't reach it unless you map the port. So, under the `postgres` service, add:

```yaml
    ports:
      - "5432:5432"
```

This means "container port 5432 is available on my machine's port 5432." In the repo it is already there (`postgres` service, `ports: - "5432:5432"`).

**YAML warning:** be careful with indentation. Use spaces only, **no tabs**, and put `ports:` at the **same level** as the other keys of that service (like `image`, `environment`, `volumes`).

**Change 2: turn off the example DAGs.**

By default, Airflow creates **80+ sample DAGs** when it starts. They are annoying: with so many sample DAGs it's nearly impossible to find your own. Search the file for `load_examples` (`AIRFLOW__CORE__LOAD_EXAMPLES`) and set it to **`'false'`**. (In the repo this is already `'false'`.)

### 2.6 Step 5: Create a virtual environment with `uv`

Airflow runs in Docker, so you don't *need* Python packages locally. But when you write DAGs you'll import Airflow libraries, and without them the editor shows lots of warnings and type errors. A local virtual environment with Airflow installed just **removes those warnings**. It has **nothing to do with the Airflow running in Docker**; it's purely for your development comfort.

The course prefers **`uv`**: a very fast, modern, Rust-based Python package manager.

```bash
pip install uv          # install uv
uv                      # shows the help guide → install succeeded
uv init                 # creates project files (pyproject.toml, etc.) and starts git
uv sync                 # creates the virtual environment automatically
```

Activate the environment (VS Code usually does this automatically when you open a new terminal):

```bash
# Windows
.venv\Scripts\activate
# macOS / Linux
source .venv/bin/activate
```

When active, your terminal shows the project folder name in brackets, which tells you you're in the virtual environment and not the global one.

Then add Airflow (the package is now named **`apache-airflow`**; it used to be just `airflow`):

```bash
uv add apache-airflow
```

You can confirm it in **`pyproject.toml`** (the repo shows `apache-airflow>=3.1.6`, with `requires-python = ">=3.12"` and `.python-version` set to `3.12`). With `uv` you don't need a `requirements.txt` — that's the old-school way.

### 2.7 Step 6: Create the `.env` file and start Airflow

Create a file named **`.env`** at the root (same level as the folders) containing:

```
AIRFLOW_UID=50000
```

This is an environment variable Airflow expects (it matters for file permissions). Without it you can run into permission-related errors later.

Now, with Docker Desktop running and the terminal opened **in the folder containing `docker-compose.yaml`** (you must run this command from where the compose file is), run:

```bash
docker compose up -d
```

`-d` means **detached mode**: containers run in the background so your terminal isn't flooded with logs. It's good practice.

What happens:

- Docker **pulls the images** from Docker Hub (Airflow, Postgres, Redis...). The images are big (the Airflow image is around 631 MB), so the first run takes about **2–3 minutes**.
- Containers start. Wait until all the services are **healthy** and your terminal is free again.

**If you hit a config-related error on the first run:** this can happen if you had a previous Airflow container setup. Stop and remove the old containers from Docker Desktop, then run the same command again. The second time it won't re-download the images, and it only needs to become healthy.

### 2.8 What you should see in Docker Desktop

You'll see **one stack** (a group of containers) because the compose file defines all containers together. Expand it and you'll find the components you already know:

| Container | Component from Part 2 |
|---|---|
| `postgres` | Metadata database |
| `redis` | The real queue (broker) |
| `airflow-dag-processor` | DAG file processor |
| `airflow-apiserver` | API server / web UI |
| `airflow-scheduler` | Scheduler |
| `airflow-worker` | Worker |
| `airflow-triggerer` | Triggerer |
| `airflow-init` | One-time initializer (see below) |

They all run in isolated environments but **can talk to each other**, because they're created from the same compose file and share a network.

- **Postgres** is reachable on port **5432** (because of the port mapping you added).
- The **Airflow UI** is reachable on port **8080**. Other ports are not exposed to your machine, and you don't need them.
- **`airflow-init`** turns grey / "exited" once initialization is finished. That is **normal**: it's only an initializer. All the other containers should stay green and running.

---

## 3. Opening the Airflow UI

1. In your browser go to: **`http://localhost:8080`**
   - If your browser complains "not secure", remove the **`s`** from `https` — locally it's plain `http`.
2. Log in with the default credentials defined in the compose file: **username `airflow`**, **password `airflow`**.

Done: this is the new Apache Airflow 3 UI (rebuilt in React, with a much nicer design).

### 3.1 Quick tour of the UI (2–3 minutes)

You don't need to memorise this; you'll become familiar with it naturally as you code.

| Section | What you'll find |
|---|---|
| **Home** | Quick overview: failed DAGs, running DAGs, active DAGs (all zero right now because there are no DAGs yet) |
| **Dags** | Your main panel; you'll spend most time here. Lists all DAGs. Empty now (because we turned off examples). With examples on, you'd see ~80 sample DAGs |
| **Dag Runs** | Every run of every DAG: failed, succeeded, etc. |
| **Task Instances** | Every task from your DAGs, per run |
| **Assets** | A **new addition in Airflow 3** (covered in Part 8) |
| **Browse** | Audit logs, **XComs**, required actions. (XComs are better accessed inside DAGs, covered in Part 5) |
| **Admin** | Variables, pools, providers, plugins, **connections** |
| **Security** | Users, roles, actions (admin features, e.g. controlling who can see or run which DAGs) |
| **User menu** | Dark/light mode, language, **default DAG view** (grid vs graph — enable graph view, it's helpful), time zone, log out, documentation links |

**What is a "connection" (in Admin)?** Suppose your DAG needs to talk to a Postgres database, Synapse Analytics, S3, etc. You first create a **connection** to that service. Click **Add connection**, give it a **connection ID**, and pick the **connection type** (Amazon Web Services, Athena, Redshift, blob storage, Postgres and many more). Many types are pre-built.

---

## 4. Quick recap

- **DAG** = workflow as a *directed acyclic graph* (direction + no loops). **Task** = a single unit of work (keep tasks granular). **Operator** = the *type/template* of a task.
- Install path: **virtualization on → WSL 2 + Virtual Machine Platform → Docker Desktop → Ubuntu on WSL**.
- Project layout: root folder with `dags`, `plugins`, `config`, `logs`, plus `docker-compose.yaml` and `.env` (`AIRFLOW_UID=50000`).
- Compose edits: **map Postgres port 5432** and set **`LOAD_EXAMPLES` to false**.
- `uv init` → `uv sync` → `uv add apache-airflow` gives a **local environment just for editor support**, not for running Airflow.
- Start with `docker compose up -d` (run from the compose file's folder). `airflow-init` exiting is normal.
- UI: `http://localhost:8080`, login `airflow` / `airflow`.

### Self-check questions

1. Break down "Directed Acyclic Graph" into its three words. Why can't a DAG contain a cycle?
2. What's the difference between a task and an operator?
3. Why is it a good idea to keep tasks granular?
4. Which two Windows features must be enabled for Docker (WSL 2)?
5. Why do we map port 5432 in the compose file? Why do we turn off `LOAD_EXAMPLES`?
6. Why create a `uv` virtual environment if Airflow runs in Docker anyway?
7. What does `-d` do in `docker compose up -d`, and where must you run it from?
8. Which container is expected to exit by itself, and why?
9. What are the default UI URL and login?

---

*Next: **Part 4 — Writing your first DAG, how DAG files sync into Docker, where DAGs live in Postgres, DAG versioning, and operators** (repo files `1_first_dag.py`, `2_dag_versioning.py`, `3_operators.py`).*
