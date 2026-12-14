# Apache Airflow Revision Notes — Part 4 of 8
## Your First DAG, How It Reaches Docker, Where It Lives in Postgres, Versioning, and Operators

> **Covers video:** ~2:24:00 → ~3:09:00
> **Repo files:** `dags/1_first_dag.py`, `dags/2_dag_versioning.py`, `dags/3_operators.py`
> **Prerequisite:** Docker is running (`docker compose up -d`) and you can open `http://localhost:8080` (Part 3).

The first DAG is always special. We build it in the simplest possible form, then spend time on *what happens behind the scenes*, because that understanding is what separates "I can write DAG code" from "I understand Airflow."

---

## 1. Writing the first DAG

Inside the `dags/` folder, create a new Python file. The numbered file names (`1_`, `2_`, `3_`...) are just there so you know the learning order. Our first one is `1_first_dag.py`.

### 1.1 The code (from the repo)

```python
from airflow.sdk import dag, task


@dag(
        dag_id="first_dag",
)
def first_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task. DAG complete!")


    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

# Instantiating the DAG
first_dag()
```

### 1.2 Walking through it, piece by piece

**The import: `from airflow.sdk import dag, task`**

- Use the **lowercase** `dag` and `task` (not a capital `DAG`).
- This is the **new Airflow SDK** that comes with Airflow **3.1+**. It is the recommended API, and the course teaches it so you are **future-proof**, since Airflow will migrate more and more code to it.

**The `@dag` decorator**

- There are several ways to write DAGs. Earlier you'd write `with DAG(...) as dag:` (a context manager). That still works, but the course uses the **decorator** style because it is what Airflow now recommends, and it is far better for **readability and maintainability**.
- A decorator is a basic Python feature: it takes your function and "decorates" it (a function that wraps another function).
- **DAG name:** if you don't give one, Airflow registers the DAG using the **function name**. You *can* set it explicitly with the `dag_id` parameter, as done here. In practice people usually let the function name be the DAG name, because it's obvious.

**The `@task` decorator**

- Similar to `@dag`: you don't need to create a separate variable, wrap things in a Python callable parameter, and so on. Just write a normal Python function with `@task` on top, and Airflow turns it into a task.
- Airflow needs to know *what type* of task it is. That's what the dot-option is for: `@task.python`, `@task.bash`, `@task.branch`, `@task.virtualenv`, `@task.external_python`, and more.
- If you write plain `@task` with nothing after it, it **defaults to a Python task**. We write `@task.python` anyway, so anyone reading the code knows what it is.
- `@task.branch` is the "decider" task. We use it in Part 5.

**Defining dependencies**

- First we create variables by calling each task function: `first = first_task()`, and so on.
- Then we connect them with the **`>>` operator** (Python's right-shift operator, used here to mean "then"): `first >> second >> third`. That says: first, then second only if first succeeded, then third only if second succeeded.
- Do this **at the DAG function level, not inside a task**, because dependencies belong to the DAG.

**Instantiating (registering) the DAG**

- The last line, `first_dag()`, **calls the DAG function**. That is what registers the DAG with Airflow. Forget it and Airflow won't see your DAG.

---

## 2. What happens when you save the file (the behind-the-scenes story)

As soon as you save, several things happen automatically. Let's trace them.

### 2.1 Local `dags/` folder → container (bind mounts)

You write the file on **your machine** (in VS Code). But Airflow runs **inside Docker**. How does the container get your file?

- The compose file **bind-mounts** your local `dags/` folder onto `/opt/airflow/dags` inside the containers.
- A **bind mount** links a folder on your machine directly into the container (it is *not* a Docker "volume" that persists its own data). Both are storage mechanisms, but they are different. With bind mounts, whatever you change locally is **immediately visible** in the container.
- Same for `logs/`, `config/`, and `plugins/`.

You can verify this yourself:

- In **Docker Desktop**, open any container (any one of them works) and go to the **Bind mounts** tab. You'll see your local paths mapped to `/opt/airflow/...`.
- Or go inside a container: open a container (say, the scheduler) → **Exec** tab, then:

```bash
pwd                       # /opt/airflow
ls                        # config  dags  logs  plugins
cd /opt/airflow/dags
ls                        # all your DAG files, listed
```

(Going further up with `cd ..` and `ls` shows normal Linux folders like `bin`, `home`, `proc`, `opt`: these come with the Airflow image. Your mounted folders live under `opt/airflow`.)

> Everything runs in Docker; **nothing runs on your machine**. The bind mount is how your code gets in.

### 2.2 The DAG processor picks it up

From Part 2: the **DAG file processor** keeps scanning the `dags` folder, parses your file, and stores the serialized DAG in the metadata database via the API. Once the database knows about the DAG, the **UI shows it**.

**How you can see it happen:** look in the `logs/` folder. A `dag_processor` folder appears with dated sub-folders and a log for your DAG file. That log tells you the DAG was parsed. (The `logs/` folder was empty before you saved your first DAG.)

**How long does it take?** Parsing is periodic. By default it takes somewhere in the range of **10–30 seconds**, and sometimes longer, especially if your DAG imports heavy libraries. Be patient: *"where's my DAG?"* is usually just a matter of waiting.

> **Config note (as shown in the course):** after the first DAG, Airflow auto-creates `config/airflow.cfg`. In it you can find the DAG-bag setting (`dagbag_import_timeout`), default **30 seconds**. In the course it was set to 10 seconds for faster feedback, and later put back to **30 seconds** when DAGs importing heavier libraries kept timing out. In short: if your DAG sometimes fails to appear or takes ages to parse, raising this value to 30 is the fix. (Strictly speaking this setting is the *time allowed to import/parse a file*, rather than how often the folder is rescanned.)

### 2.3 "My DAG isn't showing in the UI": checklist

1. **Wait** at least 30 seconds (sometimes longer).
2. Check the **`logs/dag_processor/<date>/`** folder for your file's log. If it's not there, it's not parsed yet.
3. If the log exists but the DAG is still missing from the UI, you likely have a **syntax/import error**. Airflow shows these in the UI as DAG import errors (e.g. "too many positional arguments"). Fix the code.
4. In the DAG's menu (the three lines/dots) you can click **Reparse DAG** to force it to re-read the file instead of waiting.

---

## 3. Running your first DAG from the UI

1. Go to **Dags**: your `first_dag` appears. Open it.
2. Switch between **Grid view** and **Graph view** (top of the page) to see the tasks: first → second → third.
3. **DAGs are paused by default.** That is a deliberate **safety** feature: you should never have a freshly deployed DAG start running immediately. Toggle it on to enable it. Once enabled and scheduled, it keeps running on its schedule; you don't need to re-enable it. (Later you'll see a DAG parameter, `is_paused_upon_creation=False`, which auto-enables a DAG.)
4. Click **Trigger**. You get options such as "single run" or "backfill". Choose **single run**; there is no date range here, so a backfill isn't needed.
5. Watch the states move: **queued → running → success**.

**If a run fails oddly** (error mentioning the Celery executor or a state mismatch, such as stuck "queued"): restart your containers and make sure there's nothing conflicting. Also check that the **`.env` file exists** (`AIRFLOW_UID=50000`), since missing it can cause permission-related problems.

### 3.1 Looking at a run

Click a task to see its details:

- **Logs**: your `print` output ("This is the first task"). The end of the log shows *Done. Returned value was: None*.
- **Render templates / XCom**: used when you pass arguments, and for passing data between tasks. We treat these in Parts 5 and 7.
- **Asset events**: empty for now (no assets yet).
- **Audit log**: detailed history of actions and errors.
- **Code**: the DAG code as Airflow has parsed it.
  - *Why this matters even though you have the code in your editor:* when you change a DAG, verify that the **updated code is reflected here** before expecting the new behaviour. Sometimes it takes a moment.
- **Details**: start date, end date, **duration** (e.g. ~0.04 s), map index, run type (here **manual**, because you triggered it by hand), and other metadata.

Also, under `logs/` you'll now see folders named after `dag_id=...`, `run_id=...`, and `task_id=...`: the logs of the **DAG runs**, separate from the **parsing** logs in `dag_processor`.

---

## 4. Where does the DAG live in the database?

All DAG information is stored in Postgres. You can look at it yourself.

**Option 1: pgAdmin** (if installed): connect to Postgres directly (that's why we mapped port 5432). You get a full interactive SQL environment.

**Option 2: use the Postgres container's shell** (no extra tools needed):

```bash
docker ps                                           # find the postgres container name
docker exec -it <postgres-container-name> psql -U airflow
# password: airflow
```

You are now inside PostgreSQL. Useful commands:

```sql
\dt          -- list tables (press space/q to page through the list)
```

You'll see about **65 tables** in the `public` schema (names like `ab_group`, `ab_user`, and more).

- **`serialized_dag`**: where the **serialized DAGs** are stored.
- The **`dag`** table also holds some DAG metadata, so the two are related.

Now you know the whole chain: *code → parsed → serialized → stored in Postgres → displayed in the UI.*

---

## 5. DAG versioning

New in Airflow 3: Airflow **keeps versions of your DAGs**. Let's see it in action.

### 5.1 Version 1

Copy the first DAG into `2_dag_versioning.py` and rename the DAG to `versioned_dag`. Wait for it to parse, open it in the UI, and trigger it. The DAG shows **v1**.

### 5.2 Make a change → version 2

Now add a new task and chain it at the end (this is what `2_dag_versioning.py` in the repo contains):

```python
from airflow.sdk import dag, task


@dag(
        dag_id="versioned_dag",
)
def versioned_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task. DAG complete!")


    @task.python
    def version_task():
        print("This is the version task. DAG version 2.0!")


    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    version = version_task()
    first >> second >> third >> version

# Instantiating the DAG
versioned_dag()
```

After it's re-parsed, the UI shows **v2**. You can also click **Reparse DAG** if you don't want to wait.

**Key points about versioning:**

- By default, Airflow runs the **latest parsed version** of the DAG. Each run records which version it ran with.
- A **significant change** (like adding a task) creates a new version. Very **minor changes** may not create a new version; Airflow sometimes skips those.
- You can open the version dropdown, pick **v1**, look at that version's code/state, and even **trigger a run for v1**. That run uses the v1 structure.
- You can switch back to a previous version if "the previous one was right."
- **In real life** you don't do this kind of version-hopping casually. Doing it on an already-scheduled DAG can mess things up. It's a handy tool mostly **during development**.
- Every further change creates v3, v4, and so on.

---

## 6. Operators in practice

Back to the concept from Part 3: an operator is the *category* of a task. We've been using the Python one; now we'll mix in **Bash**. The file is `3_operators.py`.

### 6.1 The code

```python
from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(
        dag_id="operators_dag",
)
def operators_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org/"

    bash_task_oldschool = BashOperator(
    task_id="bash_task_oldschool",
    bash_command="echo https://airflow.apache.org/",
    )



    # Defining task dependencies
    first = first_task()
    second = second_task()
    bash_modern = bash_task_modern()
    bash_oldschool = bash_task_oldschool

    first >> second >> bash_modern >> bash_oldschool

# Instantiating the DAG
operators_dag()
```

### 6.2 Two ways to create a Bash task

**Way 1: the "modern" decorator, `@task.bash`.**
You write a function, and **whatever string it returns is run as the bash command**. Bash isn't Python, but this still works because the returned string goes straight to the bash command. So be careful with what you return.

**Way 2: the "old-school" `BashOperator` class.**
Import it, then create an instance with:

- `task_id`: the task's name
- `bash_command`: the command to run

Notice that this is an **object, not a function**, so you don't call it with brackets when you set dependencies: `bash_oldschool = bash_task_oldschool`.

The course prefers **`@task.bash`** because it's more readable (and the official docs steer you to it). Both work.

### 6.3 Seeing the result

Parse, trigger, and open the bash tasks' logs. You'll see the command being run (`echo https://airflow.apache.org/`) and its output. **Bash**, by the way, is the shell/interpreter used to run GNU utilities and talk to the Linux system.

### 6.4 The deprecation warning (and why you can ignore it here)

In the logs, you'll see a warning along the lines of: *`airflow.operators.bash.operator` is deprecated; use `airflow.providers...` instead.* That's the "modern" import path for `BashOperator`.

- In the course, trying to install the providers package into the **local** environment ran into version conflicts with the installed Airflow, so it was skipped.
- It doesn't matter: the local environment is only for editor help. **Everything actually runs in the container, which already has all the dependencies**, so the DAG runs fine either way. The warning is only a warning.

(You may see an "unresolved import" warning in your editor for `airflow.operators.bash` if the local environment lacks it. Installing the operators package locally clears it, but again it's cosmetic.)

---

## 7. Quick recap

- Use `from airflow.sdk import dag, task` and the **decorator** style (`@dag`, `@task.python`).
- The DAG id defaults to the **function name**, or set `dag_id`.
- Set dependencies with `>>` at **DAG level**, and **call the DAG function at the bottom** to register it.
- Save → **bind mount** puts the file into `/opt/airflow/dags` → **DAG processor** parses (wait 10–30 s) → serialized DAG saved to **Postgres** (`serialized_dag`) → shows in UI.
- DAGs are **paused by default** for safety. Enable, then **Trigger → single run**.
- Not showing up? Wait, check `logs/dag_processor`, look for syntax errors, or **Reparse DAG**.
- **DAG versioning**: every significant change creates a new version; you can view and run older versions (mostly a development convenience).
- **Operators**: `@task.bash` (return a command string) or the old-school `BashOperator(task_id=..., bash_command=...)`. The deprecation warning is harmless here.

### Self-check questions

1. Why use lowercase `dag`/`task` from `airflow.sdk` and the decorator style?
2. If you don't pass `dag_id`, what name does the DAG get?
3. What does plain `@task` default to?
4. What does the `>>` operator mean, and why define dependencies at the DAG level?
5. What's the last line of the file for (`first_dag()`)?
6. What is a bind mount, and how do your local DAG files appear inside the container?
7. Which table holds serialized DAGs? How would you look at it from the terminal?
8. Why are new DAGs paused by default?
9. What causes a new DAG version, and can you run an older one?
10. In `@task.bash`, what happens to the string your function returns?
11. Why don't you put parentheses after `bash_task_oldschool` when setting dependencies?

---

*Next: **Part 5 — XComs (automatic and manual via kwargs), parallel tasks, and branching** (repo files `4_XCOMs_auto.py`, `5_XCOMs_kwargs.py`, `6_parallel_tasks.py`, `7_branches.py`).*
