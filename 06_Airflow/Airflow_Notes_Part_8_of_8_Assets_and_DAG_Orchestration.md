# Apache Airflow Revision Notes — Part 8 of 8
## Assets (the Data-Driven Approach), DAG Orchestration, and Shutting Down

> **Covers video:** ~5:14:00 → end (~6:10:00)
> **Repo files:** `dags/asset_13.py`, `dags/14_asset_dependent.py`, `dags/dag_orchestrate_1.py`, `dags/dag_orchestrate_2.py`, `dags/dag_orchestrate_parent.py`
> **Heads-up:** assets are the newest and most conceptually tricky topic in the course. If it doesn't click the first time, re-read Section 1 slowly, then do the lab. That's completely normal.

---

# PART A: ASSETS

## 1. The idea: from a *task* focus to a *data* focus

### 1.1 What we've done so far: the task approach

Everything up to now was **task-focused**:

```
Task 1 ──► Task 2 ──► Task 3 ──► Task 4
```

We only cared: *"Did this task succeed? Yes? Then move to the next."*

### 1.2 Where the task approach falls short

Sometimes you care about the **end result** rather than the task. Think in terms of **goals**:

- **Goal 1:** extract data from an API and **store** it in a data folder.
- **Goal 2:** **process** that data.

With the task approach, Goal 2 runs when Goal 1's *task* is complete. But think about what can go wrong:

- **Scenario A:** the extraction code ran fine, **but the folder was never populated** (the end goal wasn't actually achieved). Should processing run? Logically, no, because you only want to process data **once the data is there**.
- **Scenario B:** the first task fails, **but another DAG** (say one that pulls from a different source) **has already populated that same data folder**. Processing should run now, because the data exists. But your task dependency on the *failed* task blocks it.

In both cases the real dependency is on the **data**, not on the **task that is supposed to produce it**.

### 1.3 What is an asset?

An **asset** is something **meaningful**: the end goal. A task that just runs code isn't meaningful by itself; **the data it produces is**.

> **Asset = the code *plus* the pointer to the data it produces (the end goal).**
> The whole thing (code → pointing at that data location) is the asset, not just the code.

So we shift to the **data-set (asset) focused approach**:

```
Asset 1: [code that extracts] ──points to──► data folder / table / file
                                                  │ when this is updated...
                                                  ▼
Asset 2: [code that processes]  ← runs automatically
```

**The advantages:**

- You create each asset and can **run it independently**.
- You link dependencies to the **data**, not to a task.
- When an asset's data is **updated**, the assets that depend on it are triggered **automatically**, with no manual dependency wiring between tasks.

(If you know Airflow 2: this is similar to **datasets**, with many enhancements.)

### 1.4 The big secret: assets aren't magic

Under the hood, **an asset runs a DAG with just one task**: a Python task. That's it. It's your DAG, simplified. You've just learned to build dependencies based on **data** instead of tasks.

---

## 2. Building the first asset (`asset_13.py`)

```python
from airflow.sdk import dag, task, asset
from pendulum import datetime
import os

@asset(
    schedule="@daily",
    # This is optional but good to include for clarity about the asset's location
    uri="/opt/airflow/logs/data/data_extract.txt",
    name="fetch_data"
)
def fetch_data(self):

    # Ensure the directory exists
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    # Simulate data fetching by writing to a file
    with open(self.uri, 'w') as f:
        f.write(f"Data fetched successfully")

    print(f"Data written to {self.uri}")
```

### 2.1 The pieces

- **`@asset`**: the decorator that creates an asset (imported from `airflow.sdk`).
- **`schedule`**: when to run it, exactly like before (`@daily`, cron, etc.).
- **`uri`**: the **location of the data the asset points to**. It's **optional but strongly recommended**.
  - It can be a file path, an S3 location, a table name, a database name... anything that identifies the data.
  - It helps you and other developers understand **what the asset produces**.
- **`name`**: optional; if omitted, the **function name** is used (same rule as DAG ids).
- **`self` parameter**: optional. Adding `self` lets you read the asset's own properties, e.g. **`self.uri`**. Good practice: define the path once in `uri` and read it via `self.uri`, rather than hard-coding it again (hard-coding still works).

### 2.2 What the function does

1. `os.makedirs(os.path.dirname(self.uri), exist_ok=True)`: makes sure the **folder** exists (`dirname` gives the path without the file name).
2. Opens `self.uri` in write mode (`'w'`; the file is created if it doesn't exist) and writes "Data fetched successfully".
3. Prints where the data was written.

*(During the lab, a first version used a `datetime.now()`-style call that didn't exist in the library used and made the run fail. Simplifying the message fixed it. A reminder to read the task log when a run fails.)*

### 2.3 Where do you see assets?

- Assets are DAGs underneath, so you'll find **`fetch_data` in the Dags list** as a one-task DAG.
- They also have their own **Assets** tab in the UI. Since real projects may have hundreds of DAGs but only a few assets, the dedicated tab makes sense.
- From inside a container's terminal, you can list them with:

```bash
airflow assets list
```

You'll see each asset's **name** and **URI**.

### 2.4 Materializing an asset

You don't "run" an asset; you **materialize** it. That's just a fancy word for running the asset so that its data gets created/updated. (For simplicity, you can think of it as "run.")

1. Open the `fetch_data` DAG and click **Trigger**.
2. Check the log: "Data written to /opt/airflow/logs/data/data_extract.txt".
3. Verify in the container (`docker` → **Exec**):

```bash
cd /opt/airflow/logs/data
ls            # data_extract.txt is there
```

Because `logs/` is bind-mounted from your project, you can also see the file locally under your project's `logs/data/` folder. The asset's end goal has been fulfilled: **the asset is materialized**.

---

## 3. A dependent asset (`14_asset_dependent.py`)

Now the requirement: **process** the data, **automatically as soon as the first asset is materialized**. Create a second file.

```python
from airflow.sdk import dag, task, asset
from pendulum import datetime
import os
from asset_13 import fetch_data

@asset(
    schedule=fetch_data,
    # This is optional but good to include for clarity about the asset's location
    uri="/opt/airflow/logs/data/data_processed.txt",
    name="process_data"
)
def process_data(self):

    # Ensure the directory exists
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    # Simulate data processing by writing to a file
    with open(self.uri, 'w') as f:
        f.write(f"Data processed successfully")

    print(f"Data processed to {self.uri}")
```

### 3.1 The crucial line: `schedule=fetch_data`

Instead of a time-based schedule, we set the schedule to **the first asset itself**. This means: *"run this asset whenever `fetch_data` is materialized."*

- You must **import** the first asset (`from asset_13 import fetch_data`). That's why the first file is named `asset_13.py` (a name without a leading digit can be imported as a Python module).
- Give the new asset its own **URI** (`data_processed.txt`) and **name** (`process_data`).

### 3.2 See it work

1. Wait for both assets to be parsed. The **Assets** tab should list **both**.
2. **Trigger only `fetch_data`.** Do *not* touch `process_data`.
3. Open `process_data`: its **schedule** shows **`fetch_data`** with the asset symbol (not a time). In its **Runs**, the latest run's **run type is "asset triggered"**: Airflow ran it by itself.
4. In the container: `ls` now also shows **`data_processed.txt`**, a file made without you triggering that asset.

That's the **data-driven approach**: update the upstream data, and the downstream assets run.

### 3.2.1 Why not just use DAG-to-DAG dependencies?

You *can* chain DAGs and tasks to get a similar result. But in real projects you can add **data validation** to your assets, e.g. checks that the extracted data is fine before the dependent asset is triggered. Those validation capabilities aren't available the same way with a plain DAG chain. If you just want to dump data and then run the next DAG, the traditional DAG/task approach is perfectly fine too. Pick based on your requirement.

---

# PART B: ORCHESTRATING DAGs (parent and child DAGs)

## 4. The scenario

In real projects you'll have **many DAGs**: one for sales, one for marketing, and so on. Often **DAG 1 must run first, then DAG 2**. So far we orchestrated *tasks* inside one DAG and looked at *assets*. Here we orchestrate **DAGs**, without using assets.

The pattern: create a **parent DAG** that triggers the **child DAGs** in order.

```
parent DAG:  trigger child DAG 1 ──► trigger child DAG 2
```

## 5. The child DAGs

Two ordinary DAGs (`dag_orchestrate_1.py` and `dag_orchestrate_2.py`), each with three tasks. The third task writes a file so that we can **prove** the DAG really ran.

`dag_orchestrate_1.py`:

```python
from airflow.sdk import dag, task
import os

@dag(
        dag_id="first_orchestrator_dag",
)
def first_orchestrator_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
    # Ensure the directory exists
        os.makedirs(os.path.dirname("/opt/airflow/logs/data"), exist_ok=True)

        # Simulate data processing by writing to a file
        with open("/opt/airflow/logs/data/output_1.txt", 'w') as f:
            f.write(f"Data processed successfully")


    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

# Instantiating the DAG
first_orchestrator_dag()
```

`dag_orchestrate_2.py` is identical, except the id is **`second_orchestrator_dag`**, the function is `second_orchestrator_dag`, and it writes **`output_3.txt`**.

> **Gotcha:** `os.path.dirname("/opt/airflow/logs/data")` returns `/opt/airflow/logs`, so this line does **not** create the `data` folder. It works in the lab only because the asset DAGs already created `/opt/airflow/logs/data`. If you run the child DAGs on a fresh setup without it, create the folder with `os.makedirs("/opt/airflow/logs/data", exist_ok=True)`.

## 6. The parent DAG: the wrong way first (a useful lesson)

The first idea: import the child DAG functions and call them inside tasks of the parent (one task per child DAG, which gives a clean **lineage** view, useful in big projects):

```python
@task.python
def first_orchestrate_task():
    first_orchestrator_dag()   # just a function call
```

The parent runs and shows **success**, but **the child DAGs never actually run**. No output file appears.

**Why?** Calling the DAG function just builds the DAG object; it doesn't *run* it. It's only a Python function call that creates a DAG definition. **To run a function or action in Airflow, it has to go through an operator.** For triggering another DAG, there's a specific operator.

## 7. The right way: `TriggerDagRunOperator`

```python
from dag_orchestrate_1 import first_orchestrator_dag
from dag_orchestrate_2 import second_orchestrator_dag
from airflow.sdk import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

'''Before triggering this parent DAG, ensure that both child DAGs
are enabled in the Airflow UI. Otherwise, this parent DAG will trigger
both the DAGs but they will be in the 'queued' state and won't execute
'''


@dag
def dag_orchestrate_parent():

    trigger_first_dag = TriggerDagRunOperator(
        task_id="trigger_first_orchestrator_dag",
        trigger_dag_id="first_orchestrator_dag",
        wait_for_completion=True # Optional (This is slow): Waits for the triggered DAG to complete
    )

    trigger_second_dag = TriggerDagRunOperator(
        task_id="trigger_second_orchestrator_dag",
        trigger_dag_id="second_orchestrator_dag",
        wait_for_completion=True # Optional (This is slow): Waits for the triggered DAG to complete
    )

    trigger_first_dag >> trigger_second_dag



# Instantiating the DAG
dag_orchestrate_parent()
```

### 7.1 The pieces

- **`TriggerDagRunOperator`** (imported from `airflow.operators.trigger_dagrun`; ignore the editor warning if the package isn't installed locally. It exists in the Docker image).
- **`task_id`**: the name of this task in the parent DAG.
- **`trigger_dag_id`**: the **`dag_id` of the child DAG to trigger**. It must match exactly (`first_orchestrator_dag`).
- **`trigger_first_dag >> trigger_second_dag`**: runs the first, then the second.
- `@dag` is used without brackets and without a `dag_id`, so the DAG's name is the function name: **`dag_orchestrate_parent`**.

### 7.2 The gotcha: enable the child DAGs first

Remember DAGs are **paused by default**. If you trigger the parent while the child DAGs are paused, the children get triggered but sit in the **queued** state and never execute. In the lab they showed "queued" until they were **enabled** (toggled on). Once enabled, they started running by themselves. So: **enable both child DAGs before triggering the parent.**

The expected proof: after triggering the parent, `ls` in the container's `logs/data` folder shows the output files (`output_1.txt`, `output_3.txt`).

### 7.3 `wait_for_completion=True`

DAG runs can happen **asynchronously**: the parent triggers a child and immediately moves on without waiting. For a simple linear chain that's usually fine, but in complex setups it can cause confusing, suspicious errors (the second child starting before the first has finished).

Setting **`wait_for_completion=True`** makes the parent **wait until the triggered child DAG completes** before continuing. It's a good **guardrail**:

- **Optional**.
- **Slower**: the parent waits rather than moving on, so it's not running things asynchronously and keeps its resources occupied while waiting.

In the demo, with it on, the parent showed "running" while the first child ran, then moved on to the second, and finally `output_3.txt` appeared.

---

# PART C: WRAPPING UP

## 8. Turning everything off

When you're done, don't leave the containers running in the background:

```bash
docker compose down
```

This stops and **removes all the containers** (Docker Desktop will then show nothing). To start again later, from the same folder:

```bash
docker compose up -d
```

It comes back up within a few seconds because the images are already downloaded.

## 9. Where you stand now

You now have what you need to **start building** Airflow DAGs and assets. You'll hit errors; you'll need to learn more as you build. That's expected. The goal of this course was to make you capable and confident enough to begin: concepts first, then code, then practice.

---

## 10. Quick recap (this part)

- **Task approach** = depend on whether a task succeeded. **Asset approach** = depend on whether the **data** was produced/updated.
- **Asset = code + pointer (URI) to the data.** Under the hood it's a **one-task DAG**.
- `@asset(schedule=..., uri=..., name=...)`; the `self` parameter gives access to `self.uri`.
- You **materialize** (run) an asset. A dependent asset sets **`schedule=<upstream asset>`** and runs automatically (**run type: asset triggered**).
- Assets have their own **Assets** tab; `airflow assets list` lists them in the container.
- **DAG orchestration:** a **parent DAG** triggers **child DAGs** with **`TriggerDagRunOperator(task_id, trigger_dag_id, wait_for_completion)`**. Merely *calling* a DAG function doesn't run it.
- **Enable the child DAGs first**, or the triggered runs stay **queued**.
- `wait_for_completion=True` = optional guardrail; makes the parent wait (slower).
- Shut down with **`docker compose down`**; restart with **`docker compose up -d`**.

### Self-check questions

1. Describe two situations where depending on a task is worse than depending on data.
2. What is an asset, in one sentence? What does it become under the hood?
3. What are `uri`, `name`, and `self` used for in `@asset`?
4. What does "materialize" mean?
5. How does the second asset know when to run? Which run type does it get?
6. When would you still prefer plain DAG/task dependencies to assets?
7. Why did calling the child DAG's function inside a parent task not trigger anything?
8. Which operator triggers another DAG, and which parameter names the DAG to trigger?
9. Why did the child DAGs stay "queued" at first, and how do you fix it?
10. What does `wait_for_completion=True` do, and what's the trade-off?
11. How do you stop and restart the whole Airflow environment?

---

# MASTER REVISION SHEET: THE WHOLE COURSE ON ONE PAGE

| Part | Topic | Repo file(s) | One thing to remember |
|---|---|---|---|
| 1 | What/why of Airflow | n/a | Orchestrator only: not a processor, not streaming, not an ETL tool |
| 2 | Components & architecture | n/a | Scheduler = what/when; Executor = how/where; Worker = runs; everything via the API in 3.x |
| 3 | DAG/task/operator, Docker install, UI | `docker-compose.yaml`, `.env`, `pyproject.toml` | Map port 5432, turn off examples, `AIRFLOW_UID=50000`, `docker compose up -d`, UI on :8080 |
| 4 | First DAG, sync, Postgres, versioning, operators | `1_`, `2_`, `3_` | `@dag` + `@task` + `>>` + call the DAG function; bind mount syncs `dags/` |
| 5 | XComs, parallel, branching | `4_`–`7_` | `return` (auto) or `ti.xcom_push/pull` (manual); list = parallel; branch returns a task_id |
| 6 | Scheduling | `8_`, `9_`, `10_` | start_date, end_date, catchup, schedule; presets / cron / delta |
| 7 | Incremental load, templating, special dates | `11_`, `12_` | Interval run happens at interval end; `data_interval_start/end`; `{{ }}` in bash |
| 8 | Assets, DAG orchestration | `asset_13`, `14_`, `dag_orchestrate_*` | Depend on data, not tasks; `TriggerDagRunOperator` runs child DAGs |

*That's the end of the notes. All 8 parts are done.*
