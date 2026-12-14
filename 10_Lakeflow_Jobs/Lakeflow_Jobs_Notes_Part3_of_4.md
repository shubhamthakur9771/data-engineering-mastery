# Databricks Lakeflow Jobs – Revision Notes
## Part 3 of 4: Loops (For Each), Dynamic Values, Task Values (set/get), Widgets, Repair Run

> **Series map**
> - Part 1 – Concepts (done)
> - Part 2 – Free Edition setup, first job, run-if, if/else (done)
> - **Part 3** – Loops, dynamic values, task values, repair run *(this file)*
> - Part 4 – SQL values, real-time scenario, mapping table, alerts, scheduling, task types, job parameters, compute, notifications

---

## 1. Loops in Lakeflow Jobs (For Each)

### Why loops / what you need
Say you have a task (e.g. `task A`) and you want to run it **repeatedly, once per item** of some list. A loop needs something **iterable**:
- **List/array**, e.g. `[1, 2, 3, 4, 5]`
- **Tuple**, e.g. `(1, 2, 3, 4, 5, 6)`
- **String** (also iterable)

In practice, **99% of the time you'll use an array** as the parent data type (it can contain tuples/dictionaries inside, but the outer type is an array). Tuples are rarely used.

Goal: run a task for each element of `1 2 3 4 5`. This is done with the **For Each** task.

### Hands-on: build a loop
> Reminder (Free Edition): delete old jobs first; keep only one job to avoid resource errors.

**Way 1 – quickest:** create a normal notebook task (e.g. `loop task` pointing to notebook A). Once created, click the **"Loop over this task"** button on the task. That's the best/simplest way.

**Way 2 – from scratch (shown in the video):**
1. Add task → **For each**. Name it e.g. `my loop`.
2. **Inputs**: the array to iterate over. Hard-code `1 2 3 4 5` for now.
3. **Concurrency** (optional): how many iterations can run **in parallel**.
   - Default is **1** → iterations run one by one (1, then 2, then 3 …).
   - If you set concurrency to 5 with 5 items, all would run together.
   - **Ideal concurrency: between 10 and 20 – not more than that.** (Don't just set it to the array size.) With only 5 records you don't need any concurrency.
4. It then asks **"Add a task to loop over"** → choose **Yes**.
   - Name it e.g. `looped task`, type Notebook, path → notebook A. Create task.
5. The original standalone task is no longer needed (delete it).

### Running it
- Before running, make sure **Performance optimized** is enabled (otherwise it sits "pending"/takes a long time). If you started a run without it, cancel the run, enable it under the job settings, and run again.
- **Run now → View run**. The For Each shows the inputs `1 2 3 4 5` and concurrency `1`.
- Iterations are numbered **0 to n−1** (0, 1, 2, 3, 4 for five elements). Each iteration runs notebook A once, so the notebook runs **5 times** instead of once.
- You can cancel a task run or edit a task from the run page.

### Why would you run the same notebook many times?
Looks pointless with a plain list, but in real life each iteration gets a **different value** (e.g. a different file name) – that's the real-time scenario in Part 4.

---

## 2. Level up: Dynamic values (passing values between tasks)

Now moving from basics to **intermediate**. This is the backbone of real-world jobs – your pipelines will constantly reference values from previous tasks. If you understand this section, roughly 50% of the work is done. (It may feel confusing at first; rewatch it as many times as needed.)

### The problem
- **Notebook X** produces some value (a variable, a parameter, an array – anything).
- **Notebook Y** must use that value, **through a parameter**.
- **Notebook Z** must use that value **inline in its code** (no parameter).

The value passed between tasks is called a **task value**; referencing it from another task is a **dynamic value reference**.

Docs reference: *"Use task values to pass information between tasks."*

### Setup
1. Create a folder `intermediate` (inside `databricks jobs`).
2. Create notebooks **X**, **Y**, **Z** there.

### Notebook X – produce the value
- Create a small (pseudo) data frame:
  ```python
  df = spark.createDataFrame([...])   # a few sample rows
  display(df)
  ```
- As a good data engineer you add **monitoring**: log how many records you process each run (daily/weekly/every run).
  ```python
  total_records = df.count()      # e.g. 3
  print(total_records)
  ```
- But a plain variable inside a notebook can't be used elsewhere. You need a **utility** to publish it:
  ```python
  dbutils.jobs.taskValues.set(key="total_records", value=total_records)
  ```
  (You can also write it as `set("total_records", total_records)` – the video prefers the shorter positional style because it's more readable; either is fine.)
- **`key`** = an identifier name for the value. Anyone who wants the value later uses this key.
- You can set **multiple keys** from one notebook – no limit of one key.

### Notebook Y – receive the value via a parameter (widget)
How to create a parameter (widget) in Databricks:
```python
dbutils.widgets.text("records_processed", "")   # name, default value (empty)
```
- A box appears at the top of the notebook – that's the widget/parameter.
- Get its value in code:
  ```python
  value = dbutils.widgets.get("records_processed")
  print(value)
  ```
- Widgets make code **modular**. Try it by typing values like `3` or `10` in the box and rerunning – it prints what you typed.
- **Important:** `widgets.text` always returns a **string**. Even if you type a list like `[1,2,3,4]` you get the string form of the list. You can convert with Python (e.g. `eval(...)`) if you need a real list.
- Currently the value is hard-coded in the box; in the job we'll **not** hard-code it – we'll pass the count dynamically from notebook X (the count depends on how many records come from the source on each run). Notebook Y acts as the "monitoring notebook" that uses that value.

### Notebook Z – read the value directly in code (no parameter)
```python
dbutils.jobs.taskValues.get(taskKey="<task name>", key="total_records")
```
- `taskKey` = the **task name** in the job (this is only known after you create the task in the job – so you fill it in later).
- `key` = `total_records` (the same key that was set).
- Both `taskKey` and `key` are required parameters per the docs.

### Dynamic value reference syntax (used in the job UI)
The general pattern:
```
{{tasks.<task_name>.values.<key>}}
```
i.e. curly braces → `tasks` → task name → `values` → key.
- Docs list many reference options (tasks.*, job.*, date/time functions, SQL output options, parameters, etc.).
- You don't have to memorize it: in the UI, click the **dynamic value reference button**, scroll to the task-related entries, and pick.

### Build the job
1. Create a new job.
2. **Task X** – Notebook, path = `intermediate/notebook X`. No parameters (it just *creates* the value).
3. **Task Y** – Notebook, path = `notebook Y`.
   - **Parameter key:** `records_processed` (must exactly match the widget name – copy it).
   - **Parameter value:** a dynamic reference. Start typing `tasks` and suggestions appear → choose `tasks.task_X.values` → then the key **`total_records`** (the key you set, *not* the widget name).
   - Resulting value: `{{tasks.task_X.values.total_records}}`.
   - Tip: use the **UI** to build it (you get suggestions). If you type it freehand in the JSON editor you won't get suggestions and you must type the exact code. The easy workflow is: build in UI → convert to JSON only if you want to view it. In JSON, both key and value are in double quotes, and the dynamic reference is also inside double quotes.
4. **Task Z** – Notebook, path = `notebook Z`. No parameters. Set **depends on = task X** (not Y), because Z only depends on X's value, not on Y.

### Run it
- **Enable Performance optimized first** (otherwise it will take a long time; cancel and rerun if you forgot).
- Task X runs fine. Don't expect to see anything special in its output – it just sets the count.
- **Task Y** output shows **3** – this value wasn't hard-coded; it came dynamically from task X.
- **Task Z failed** – obvious reason: we never put the actual task name in notebook Z's `taskKey`. Fix by replacing the placeholder with **the real task name (task X)**, since the key comes from there.

### Repair run (pro tip!)
- Instead of rerunning everything, use **Repair run / Repair task**.
- It **reruns only the failed task(s)** (and anything downstream) – here only task Z; tasks X and Y are **not** run again.
- After repair, task Z also shows **3**.
- Tip: don't be afraid of failures in the data engineering world – failures are where you learn tricks like this.

### Summary of the two ways to pass values
| Where you need the value | How |
|---|---|
| In a **task parameter** (UI) | `{{tasks.<task>.values.<key>}}` dynamic reference |
| **Inline in notebook code** | `dbutils.jobs.taskValues.get(taskKey=..., key=...)` |
| Producer side (always) | `dbutils.jobs.taskValues.set(key=..., value=...)` |

**Order always:** first **set** the task value in the producing task, then **reference/get** it in later tasks.

> You don't need to understand everything in one go. Rewatch, practice, fail, repeat.

---

## 3. Quick revision checklist (Part 3)

- [ ] Loop = **For Each** task; needs an iterable (use an **array**); easiest via **"Loop over this task"**.
- [ ] Inputs = array; **concurrency** default 1 (sequential); ideal 10–20 max.
- [ ] Iterations are numbered from 0 to n−1; each runs the looped task once.
- [ ] Enable **Performance optimized** before running.
- [ ] `dbutils.jobs.taskValues.set(key, value)` publishes a value; you can set multiple keys.
- [ ] `dbutils.widgets.text(name, default)` creates a parameter; `dbutils.widgets.get(name)` reads it; widgets are always **strings**.
- [ ] `dbutils.jobs.taskValues.get(taskKey, key)` reads a value inline in code.
- [ ] Dynamic reference: `{{tasks.<task_name>.values.<key>}}` – build it via the UI helper.
- [ ] Parameter key = widget name; reference key = task-value key (don't mix them up).
- [ ] Set dependencies correctly (Z depends on X, not Y).
- [ ] **Repair run** reruns only failed tasks.

**Next → Part 4:** SQL parameters and output rows, the real-time ingestion scenario (array of dictionaries → For Each), the mapping table approach, alerts, scheduling & triggers, other task types, job parameters, compute, notifications, and wrap-up.
