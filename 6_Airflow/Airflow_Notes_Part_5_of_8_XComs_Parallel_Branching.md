# Apache Airflow Revision Notes — Part 5 of 8
## XComs (Auto & Manual), Parallel Tasks, and Branching

> **Covers video:** ~3:09:00 → ~3:59:00
> **Repo files:** `dags/4_XCOMs_auto.py`, `dags/5_XCOMs_kwargs.py`, `dags/6_parallel_tasks.py`, `dags/7_branches.py`
> **Big picture:** until now our tasks ran independently and only *waited* for each other. In real pipelines a task needs the **output of the previous task**, may run **alongside others**, and sometimes needs to **choose a path**. This part covers exactly those three things.

---

## 1. XComs: passing data between tasks

### 1.1 The idea

Say task 1 makes an API call. Task 2 should run **after** it, but this time task 2 also needs to **use the output** of task 1 (to clean it, transform it, etc.).

```
Task 1 (API call) ──output──► Task 2 (uses that output as its input) ──output──► Task 3 ...
```

So the **output of one task becomes the input of the next**, travelling along with the dependency. That mechanism is called **XCom** (short for *cross-communication*). Whenever information must travel between tasks, you use XComs.

There are **two ways** to do it: **automatic** (let Airflow handle it) and **manual** (you take charge). We'll do both.

> XComs are one of the topics that make you stand out: many people are afraid of them. They also let you build **stateful DAGs**.

---

## 2. Method 1: Automatic XComs (`4_XCOMs_auto.py`)

### 2.1 The code

```python
from airflow.sdk import dag, task


@dag(
        dag_id="xcoms_dag_auto",
)
def xcoms_dag_auto():

    @task.python
    def first_task():
        print("Extracting data... This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data


    @task.python
    def second_task(data:dict):
        fetched_data = data['data']
        transformed_data = fetched_data*2
        transformed_data_dict = {"transf_data":transformed_data}
        return transformed_data_dict


    @task.python
    def third_task(data:dict):
        load_data = data
        return load_data


    # Defining task dependencies
    first = first_task()
    second = second_task(first)
    third = third_task(second)



# Instantiating the DAG
xcoms_dag_auto()
```

### 2.2 How it works

- **`first_task`** pretends to *extract* data and **returns** a dictionary: `{"data": [1, 2, 3, 4, 5]}`.
- **`second_task`** takes a normal Python parameter `data` (type-hinted as `dict`). It pulls out the list with `data['data']`, "transforms" it (`* 2` just for demonstration; on a Python list this *repeats* the list, giving `[1,2,3,4,5,1,2,3,4,5]`), puts it in a new dictionary, and returns it.
- **`third_task`** takes that dictionary and "loads" it (returns it).
- **Wiring it up:** `first = first_task()` stores the *returned value* of the function. Then `second_task(first)` passes that value in as the argument, exactly like ordinary Python.

> **Tip:** returning a **dictionary** is better than returning a bare list. It's easier to work with.

### 2.3 Airflow builds the dependencies for you

Notice there is **no `first >> second >> third`** in this file. In Airflow 3, because `first` is passed as an argument to `second_task`, Airflow is smart enough to know `first_task` must run before `second_task` and creates the dependency automatically. Same for `second` → `third`.

### 2.4 Where is the data? Look at the XCom tab

Run the DAG, open a task, and go to its **XCom** tab:

- Key: **`return_value`**: created **automatically** by Airflow.
- Value: exactly what that function returned (e.g. the dictionary with the list).

Each task's XCom shows *its own* returned value, e.g. the second task's XCom shows `transf_data` with the doubled list.

> **Remember:** in automatic mode there is **only one key: `return_value`**. Airflow injects the previous task's return value into the next task for you.

### 2.5 When to use it

It's a great method for **simple DAGs**. In a very complex graph it can get messy, and you can't see what's happening behind the scenes. That's why the manual way exists.

---

## 3. Method 2: Manual XComs with `**kwargs` (`5_XCOMs_kwargs.py`)

### 3.1 What is `kwargs` here?

`kwargs` is the **context dictionary**. For every task, Airflow has a bunch of context information available: the return value, the **logical date**, the **execution date**, run metadata, the task instance, and more. Each task can access all of it, but only through a **special argument** you add: `**kwargs`.

- The name `kwargs` is not magic; it's the double-star (`**`) that collects the dictionary. You could call it `context` or anything else. (In LangGraph this is the fixed name `state`; in Airflow the variable name is up to you. Same idea: the state travelling between nodes.)
- Inside that dictionary, the most important entry is **`ti`**: the **task instance**.

### 3.2 `ti.xcom_push` and `ti.xcom_pull`

With the task instance you take manual control of XComs:

| Method | What it does |
|---|---|
| `ti.xcom_push(key=..., value=...)` | Save a value under a key |
| `ti.xcom_pull(task_ids=..., key=...)` | Read the value that a given task pushed under a given key |

Because you choose the **key**, you can use any name instead of the default `return_value`. In this example the key is **`return_result`**.

### 3.3 The code

```python
from airflow.sdk import dag, task


@dag(
        dag_id="xcoms_dag_kwargs",
)
def xcoms_dag_kwargs():

    @task.python
    def first_task(**kwargs):

        # Extracting 'ti' from kwargs to push XComs manually
        ti = kwargs['ti']

        print("Extracting data... This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key='return_result', value=fetched_data)


    @task.python
    def second_task(**kwargs):

        ti = kwargs['ti']

        # Pulling XComs pushed by the first task
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']
        print("Transforming data... This is the second task")

        transformed_data = fetched_data*2
        transformed_data_dict = {"transf_data":transformed_data}

        ti.xcom_push(key='return_result', value=transformed_data_dict)


    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids='second_task', key='return_result')
        return load_data



    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third



# Instantiating the DAG
xcoms_dag_kwargs()
```

### 3.4 Walkthrough

- Each task accepts `**kwargs`, then does `ti = kwargs['ti']` (you're reading the task instance out of the dictionary).
- **`first_task`** no longer returns anything. It **pushes** the data with `ti.xcom_push(key='return_result', value=fetched_data)`.
- **`second_task`** **pulls** from `first_task` with the same key: `ti.xcom_pull(task_ids='first_task', key='return_result')`. It then immediately takes `['data']` from the result, because it's just a dictionary. It transforms and **pushes** a new dictionary under the same key name (that's fine, since keys are stored per task).
- **`third_task`** pulls from `second_task` and returns it (so it also gets a `return_value` XCom).

### 3.5 Important differences from the auto version

1. **You must define the dependencies yourself** (`first >> second >> third`). In this version the tasks don't take parameters, so Airflow can't infer anything. (If you leave the old `second_task(first)` style arguments in, you get a *"too many positional arguments"* error. The DAG then shows up as a DAG with an import error. This is a good example of what a syntax-type error looks like in the UI.)
2. In the **XCom tab** you'll now see the key **`return_result`** (the one *you* chose), not `return_value`.

### 3.6 Auto vs manual: which one?

| | Automatic | Manual (`kwargs` / `ti`) |
|---|---|---|
| Code | Shorter, like plain Python | More lines |
| Dependencies | Inferred from arguments | You write them (`>>`) |
| Key name | Always `return_value` | Whatever you choose |
| Visibility | Hidden behind the scenes | You know exactly what is pushed/pulled |
| Best for | Simple DAGs | Complex DAGs, more control |

The course author prefers **manual** because you know exactly what you're accessing, instead of relying on "returned results" magic. But it's your personal choice. Data engineering is about picking the best solution for the **requirements**; there's no strict rule.

---

## 4. Parallel tasks (`6_parallel_tasks.py`)

### 4.1 The scenario

```
                  ┌──► transform_task_api ──┐
extract_task ─────┼──► transform_task_db  ──┼──► load_task
                  └──► transform_task_s3  ──┘
```

Task 1 extracts. Then **three tasks run in parallel**. Only **after all three finish** does the final task run. And since we know XComs now, the final task also uses the results of all three.

The good news: this is **only about defining dependencies**, which you already know how to do.

### 4.2 The code

```python
from airflow.sdk import dag, task


@dag(
        dag_id="parallel_dag",
)
def parallel_dag():

    @task.python
    def extract_task(**kwargs):
        print("Extracting Data.....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data":[1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9]}
        ti.xcom_push(key='return_value',value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        ti = kwargs['ti']
        api_extracted_data = ti.xcom_pull(task_ids='extract_task')['api_extracted_data']
        print(f"Transforming API data: {api_extracted_data}.....")
        transformed_api_data = [i*10 for i in api_extracted_data]
        ti.xcom_push(key='return_value',value=transformed_api_data)

    @task.python
    def transform_task_db(**kwargs):
        ti = kwargs['ti']
        db_extracted_data = ti.xcom_pull(task_ids='extract_task')['db_extracted_data']
        print(f"Transforming DB data: {db_extracted_data}.....")
        transformed_db_data = [i*100 for i in db_extracted_data]
        ti.xcom_push(key='return_value',value=transformed_db_data)

    @task.python
    def transform_task_s3(**kwargs):
        ti = kwargs['ti']
        s3_extracted_data = ti.xcom_pull(task_ids='extract_task')['s3_extracted_data']
        print(f"Transforming S3 data: {s3_extracted_data}.....")
        transformed_s3_data = [i*1000 for i in s3_extracted_data]
        ti.xcom_push(key='return_value',value=transformed_s3_data)

    @task.bash
    def load_task(**kwargs):
        print("Loading data to destination.....")
        api_data = kwargs['ti'].xcom_pull(task_ids='transform_task_api')
        db_data = kwargs['ti'].xcom_pull(task_ids='transform_task_db')
        s3_data = kwargs['ti'].xcom_pull(task_ids='transform_task_s3')

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"


    # Defining task dependencies
    extract = extract_task()
    transform_api = transform_task_api()
    transform_db = transform_task_db()
    transform_s3 = transform_task_s3()
    load = load_task()

    extract >> [transform_api, transform_db, transform_s3] >> load

# Instantiating the DAG
parallel_dag()
```

### 4.3 Walkthrough

- **`extract_task`** pushes one dictionary with **three keys** (API, DB, and S3 data) under the key `return_value` (the common default).
- **Three transform tasks**, one per source. Each **pulls only its own slice**, e.g. `ti.xcom_pull(task_ids='extract_task')['api_extracted_data']`. Because `key` isn't given, it uses the default `return_value`. Each transforms its slice (×10, ×100, ×1000) and pushes the result.
  - Results: API → `[10, 20, 30]`, DB → `[400, 500, 600]`, S3 → `[7000, 8000, 9000]`.
  - (The three are nearly identical; this is a good place to let an AI assistant help with repetitive code.)
- **`load_task`** is a **`@task.bash`** that uses `kwargs`: it pulls the three transformed results and **returns an `echo` command** with an f-string. Yes, you can use `kwargs` in a bash task too. (The `print` line runs as Python in the function body, while the returned string is the bash command.)

### 4.4 The key line

```python
extract >> [transform_api, transform_db, transform_s3] >> load
```

**A list in a dependency chain means "run these in parallel."** The join task `load` runs only when **all** list members are done (and all succeeded).

### 4.5 What you see when you run it

- **Graph view:** a clean fan-out and fan-in shape. Using `xcom_push` / `xcom_pull` (instead of passing arguments) keeps the graph accurate. With the automatic method, arguments can make the graph's connections look misleading, even though it still runs fine.
- **XCom tab** of `extract_task`: three items (API, DB, S3).
- **Transform tasks**: each shows its transformed list.
- **`load_task`**: the bash output "Loaded Data: ..." with all three lists. In **Render templates** you can check the exact bash command that ran.

---

## 5. Branching (`7_branches.py`)

### 5.1 The idea

Now suppose that after the three transforms we **don't always want to load**. For example: *don't load data on weekends.* So we add a **decider** between the transforms and the final steps:

```
extract ─► [transform_api, transform_db, transform_s3] ─► decider ──┬──► load_task      (weekday)
                                                                      └──► no_load_task   (weekend)
```

This is a **branch**, also called a **conditional task**. In diagrams, branches are drawn with **dotted lines**, because which one runs depends on the **answer** the decider returns.

### 5.2 The code

```python
from airflow.sdk import dag, task


@dag(
        dag_id="branch_dag",
)
def branch_dag():

    @task.python
    def extract_task(**kwargs):
        print("Extracting Data.....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data":[1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9],
                               "weekend_flag":"false"}
        ti.xcom_push(key='return_value',value=extracted_data_dict)

    # ... transform_task_api / transform_task_db / transform_task_s3 are the same as in the parallel DAG ...

    # Creating the Decider Node
    @task.branch
    def decider_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_task')['weekend_flag']
        if weekend_flag == "true":
            return 'no_load_task'
        else:
            return 'load_task'


    @task.bash
    def load_task(**kwargs):
        print("Loading data to destination.....")
        api_data = kwargs['ti'].xcom_pull(task_ids='transform_task_api')
        db_data = kwargs['ti'].xcom_pull(task_ids='transform_task_db')
        s3_data = kwargs['ti'].xcom_pull(task_ids='transform_task_s3')

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"

    @task.bash
    def no_load_task(**kwargs):
        print("No loading on weekends.....")
        return "echo 'No Load Task Executed'"


    # Defining task dependencies
    extract = extract_task()
    transform_api = transform_task_api()
    transform_db = transform_task_db()
    transform_s3 = transform_task_s3()
    load = load_task()
    no_load = no_load_task()

    extract >> [transform_api, transform_db, transform_s3] >> decider_task() >> [load, no_load]


# Instantiating the DAG
branch_dag()
```

*(The three transform tasks are exactly as in Part 5 §4.2; the repo file includes them in full.)*

### 5.3 Walkthrough

1. **A new key in the extracted data:** `"weekend_flag": "false"`. This is our hypothetical condition. (A string, so we compare it with `"true"`.)
2. **A new task `no_load_task`**: a `@task.bash` that just echoes "No Load Task Executed." (Don't forget it needs `@task.bash`; a plain function wouldn't run as bash.)
3. **The decider: `@task.branch`.** It's a normal function, but with the `branch` decorator. It pulls `weekend_flag` from the extract's XCom. If it's `"true"` → return `'no_load_task'`; otherwise → return `'load_task'`.

### 5.4 The golden rule of branch tasks

> **The decider must return the exact `task_id` of the task to run.**

Here the function names are the task IDs, so `'load_task'` and `'no_load_task'` must match the names **character for character**. If you return something like `'no_load_task_weekend'`, Airflow won't know what that is and it breaks.

### 5.5 Two lists, two different meanings

```python
extract >> [transform_api, transform_db, transform_s3] >> decider_task() >> [load, no_load]
```

- The **first list** means: **run all three** in parallel.
- The **second list** (after the decider) does **not** mean "run both." It means: *"here are the candidates; the decider will pick **only the one whose task ID it returns**."*

### 5.6 What happens when you run it

With `weekend_flag = "false"`: extract runs → all three transforms run → the decider runs → **`load_task` runs and `no_load_task` is skipped.** Flip the flag to `"true"` and you'd get the reverse. That's how you build conditional DAGs.

---

## 6. Quick recap

- **XCom** = how data travels between tasks.
- **Auto XCom:** `return` a value and take it as a function argument. Airflow infers the dependency, and the key is always `return_value`.
- **Manual XCom:** add `**kwargs`, get `ti = kwargs['ti']`, then `ti.xcom_push(key, value)` / `ti.xcom_pull(task_ids, key)`. You define `>>` dependencies yourself and choose key names.
- `kwargs` = the **context dictionary** (task instance, dates, run info...).
- **Parallel tasks:** put them in a **list** in the dependency chain: `a >> [b, c, d] >> e`. The join waits for all.
- **Branching:** `@task.branch` returns the **task ID** to follow; the other branch is **skipped**. A list after a decider = candidates, not "run all."
- Return dictionaries rather than bare lists when passing data.

### Self-check questions

1. What does XCom stand for, and what problem does it solve?
2. In automatic mode, what key does Airflow use, and why don't you need `>>`?
3. What is `kwargs`, and what's inside it that we used? (`ti`)
4. Write the push and pull calls from memory.
5. Why does the manual XCom version raise "too many positional arguments" if you still pass arguments?
6. What does a list inside `a >> [b, c, d] >> e` mean?
7. What must a `@task.branch` function return?
8. In `... >> decider_task() >> [load, no_load]`, why isn't the second list "run both"?
9. In the branch DAG with `weekend_flag = "false"`, which task runs and which is skipped?

---

*Next: **Part 6 — Scheduling:** `start_date`, `end_date`, `catchup`, `schedule`, presets, cron expressions, and delta schedules (repo files `8_schedule_preset.py`, `9_schedule_cron.py`, `10_schedule_delta.py`).*
