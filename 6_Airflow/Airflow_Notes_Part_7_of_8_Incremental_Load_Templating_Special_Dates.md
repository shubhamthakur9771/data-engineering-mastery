# Apache Airflow Revision Notes — Part 7 of 8
## Incremental Load, Interval-Based Schedules, Date Variables, Templating, and Special Dates

> **Covers video:** ~4:39:00 → ~5:14:00
> **Repo files:** `dags/11_incremental_load.py`, `dags/12_special_dates.py`
> **Heads-up:** this chapter combines three ideas that only make sense together: **incremental load**, **context date variables**, and **templating**. Read it in order, and don't worry if it feels tricky on the first pass. It's the kind of thing senior engineers deal with, and you're learning it now.

---

## 1. Why we need this: the incremental load problem

### 1.1 The scenario

You're a data engineer at a large enterprise (many departments, many sources: SQL databases, files, S3, IoT...). To keep it simple, take one example, a **SQL database**, though everything here applies to any source. Your job: move data from the SQL database to a **data warehouse**.

Suppose the company has been operating since **2010**, and today is **1 January 2026**.

### 1.2 Initial load

First you load **all the history** (2010 → 1 Jan 2026). You can do this however you like: lift and shift, a custom script, replicating the database... There are many ways. This one-time full load is called the **initial load**.

### 1.3 Incremental load

The next day, **2 January**, the SQL database has new data. Do you load *everything* again?

**No.** That would waste resources, because you already have the old data in the warehouse. You only load the **new data** (what's been added since the last load). Loading only the **increment** is the **incremental load**.

> Incremental loading is a basic requirement for any data engineer, and one of the most important parts of any pipeline is how efficiently you manage it.

### 1.4 What do we need for it?

For each run you need a **from date** and a **to date**: "load data from *this* to *that*." Once you have those two dates you can do an incremental load.

**Fortunately, Airflow provides these two dates by default.** We access them through **context date variables** and **templates**.

### 1.5 A personal note on how people do CDC

The course author's own approach (and many data engineers') is to **manage CDC (change data capture) markers manually**: for example keep a small **JSON config file in the data lake** holding the "last loaded" value, and update it after each load. You'd write a function that reads and writes that file. That's a perfectly valid approach and gives you full control.

Airflow's built-in dates are an **alternative**, useful when:

- you don't have access to a data lake, or
- you don't want to involve one, and you can just pass the dates straight into the source query.

And you should know how it works **because it's a common interview question** ("how do you do incremental load in Airflow?"). It all depends on requirements.

---

## 2. How Airflow does it: interval-based schedules

### 2.1 Trigger-based vs interval-based

All the schedules in Part 6 (presets with cron under the hood, `CronTriggerTimetable`, `DeltaTriggerTimetable`) were **trigger-based**: the DAG fires **at a point in time**.

For incremental loading we need an **interval-based** schedule, because we're not loading data for a *moment*, we're loading it for an **interval** (from → to).

### 2.2 The key behaviour (a classic interview question)

Look at the timeline:

```
        interval 1                 interval 2
  |<--------------------->|<--------------------->|
 Jan 1                   Jan 2                   Jan 3
(start_date)         (run #1 happens here)   (run #2 happens here)
```

- The **`start_date`** is 1 January. Nothing runs on that day, because there's no *interval* yet. We only have a starting point.
- On **2 January** the interval **1 Jan → 2 Jan** is complete. **That's when the DAG run is triggered**, and it processes that interval.
- On **3 January** the next run executes for the interval **2 Jan → 3 Jan**. And so on.

> **An interval-based DAG run starts at the *end* of its interval**, never at the beginning. It waits until the whole interval has passed, so it can process it.

**Interview-style question:** *"The DAG's start date is 1 January. Today is 3 January. How many DAG runs have been created?"*
**Answer: 2**, not 3. The first run is for 1→2 Jan (triggered on the 2nd), the second for 2→3 Jan (triggered on the 3rd).

### 2.3 The two date variables

Each run knows its interval, exposed as two context variables:

| Variable | Meaning |
|---|---|
| **`data_interval_start`** | The **start** of this run's interval |
| **`data_interval_end`** | The **end** of this run's interval |

(The video refers to them loosely as "interval start" and "interval end.") These come to you through **templating** (Jinja in Bash, and `kwargs` in Python).

---

## 3. The code: `11_incremental_load.py`

```python
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    schedule=CronDataIntervalTimetable("@daily",timezone="America/Halifax"),
    start_date=datetime(year=2026, month=1, day=26, tz="America/Halifax"),
    end_date=datetime(year=2026, month=1, day=31, tz="America/Halifax"),
    catchup=True
)
def incremental_load_dag():

    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")

    @task.bash
    def incremental_data_process():
        return "echo 'Processing incremental data from {{ data_interval_start }} to {{ data_interval_end }}'"

    fetch_task = incremental_data_fetch()
    process_task = incremental_data_process()
    fetch_task >> process_task

# Instantiating the DAG
incremental_load_dag()
```

### 3.1 The schedule: `CronDataIntervalTimetable`

- Imported from **`airflow.timetables.interval`** (note: *interval*, whereas the trigger-based ones come from `airflow.timetables.trigger`).
- It takes a cron expression or preset (`"@daily"`) plus a **timezone**, just like the cron trigger version, but it creates **interval-based** runs.
- We keep `catchup=True` so past intervals are back-filled (the same catchup concept as in Part 6).
- The DAG has no `dag_id` here, so it takes the **function name**: `incremental_load_dag`.

### 3.2 Getting the dates in a **Python** task

Use the context dictionary you know from Part 5 (`**kwargs`):

```python
date_interval_start = kwargs['data_interval_start']
date_interval_end   = kwargs['data_interval_end']
```

In a real pipeline you'd **pass these two values into your query or notebook**. For instance, use them in a `SELECT ... WHERE date BETWEEN start AND end`, or hand them to a PySpark job. The end goal here is just to **access the two variables**; you can then send them anywhere.

### 3.3 Getting the dates in a **Bash** task: Jinja templating

In bash tasks it's even simpler. You use **Jinja templating**:

```python
return "echo 'Processing incremental data from {{ data_interval_start }} to {{ data_interval_end }}'"
```

- **Double curly braces `{{ ... }}`** mark a Jinja variable/macro.
- These are **rendered automatically for bash tasks**, so you don't have to fetch anything manually like you do in Python.
- Notice there is **no f-string** here. The `{{ }}` is not a Python variable; it's a Jinja placeholder that Airflow fills in when the task runs.

> **Summary:** Python tasks → read from **`kwargs`**. Bash tasks → use **Jinja `{{ }}`** templates.

### 3.4 What you'll observe

In the demo it was **29 January** with `start_date` 26 January and catchup on:

- You must **enable** the DAG first (this file doesn't set `is_paused_upon_creation=False`).
- Then **three runs** appear (and succeed): intervals **26→27**, **27→28**, **28→29**. Three, not four, because of the end-of-interval rule.
- Open each run's fetch-task log: *"Fetching data from 26 to 27"*, then 27→28, then 28→29.
- In the bash task's **Render templates** tab you can see the **rendered command** with the real dates filled in.

That's incremental loading with context date variables, and the whole trick is the **interval-based schedule**: you run for an entire interval, not for a moment in time.

---

## 4. Special dates (`12_special_dates.py`)

### 4.1 The problem

Sometimes you want a DAG to run on **specific dates that follow no pattern**: say your birthday, a friend's birthday, and a relative's birthday. In a company: quarterly events, ceremonies, special announcements.

- **Cron** can't express this cleanly (no pattern).
- **Delta** can't either (no fixed gap).

This is rare in practice, but you should know it: it can come up as a question, and some organizations do have such event-based schedules. Airflow calls these **events**, and the timetable for them is **`EventsTimetable`**.

### 4.2 The code

```python
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable


special_dates = EventsTimetable(
    event_dates=[
    datetime(2026,1,1),
    datetime(2026,1,15),
    datetime(2026,1,26),
    datetime(2026,1,30)
])

@dag(
    schedule=special_dates,
    start_date=datetime(year=2026, month=1, day=1, tz="America/Halifax"),
    end_date=datetime(year=2026, month=1, day=31, tz="America/Halifax"),
    catchup=True
)
def special_dates_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['logical_date']
        print(f"Running task for special event on {execution_date}")

    special_event = special_event_task()

# Instantiating the DAG
special_dates_dag()
```

### 4.3 How it works

1. Import **`EventsTimetable`** from **`airflow.timetables.events`**.
2. Build the list of dates (using `pendulum.datetime`) and pass it as **`event_dates=[...]`**. (Parameter and class names tend to shift slightly between versions, with an "s" added or dropped. Check the documentation when something doesn't match. That's normal when a framework changes significantly.)
3. Set the DAG's `schedule` to that timetable object.
4. Keep `start_date`, `end_date`, and `catchup` as usual. With catchup on, any event dates that already passed get run.

### 4.4 `logical_date`

Inside the task, the example reads **`kwargs['logical_date']`**, another context variable. It's the **logical (execution) date** of that run: here, the special date being processed. It's useful because you can see which event each run belongs to.

### 4.5 What you'll observe

The DAG shows **four events** (one per date in the list); each is a separate run for its special date.

---

## 5. Quick recap

- **Initial load** = full historical load once. **Incremental load** = only new data since the last load. Needs a **from** and **to** date.
- You can manage CDC yourself (e.g. a JSON marker in the data lake), but Airflow also provides the dates for you.
- **Trigger-based** schedules (Part 6) fire at a *point in time*. **Interval-based** schedules run for a *period*, via **`CronDataIntervalTimetable`** (`airflow.timetables.interval`).
- **An interval-based run happens at the end of its interval**, so start date 1 Jan and today 3 Jan means **2 runs**.
- Context variables: **`data_interval_start`**, **`data_interval_end`**.
  - Python task → `kwargs['data_interval_start']`.
  - Bash task → Jinja: `{{ data_interval_start }}`.
- **Special dates:** `EventsTimetable(event_dates=[...])` for irregular, pattern-less dates; **`logical_date`** gives the run's date.

### Self-check questions

1. What is the difference between an initial load and an incremental load? What two values does an incremental load need?
2. Trigger-based vs interval-based schedule: what's the difference?
3. The start date is 1 January and today is 3 January. How many interval-based runs exist, and for which intervals?
4. When does an interval-based run actually start: at the beginning or end of its interval?
5. Which two context variables give you the interval dates?
6. How do you read them in a Python task? How in a bash task?
7. What do the `{{ }}` mean, and why is there no f-string in the bash example?
8. Which module do you import `CronDataIntervalTimetable` from? How does that differ from `CronTriggerTimetable`?
9. When would you use `EventsTimetable` instead of cron or delta?
10. What does `logical_date` give you?

---

*Next (final): **Part 8 — Assets (the data-driven approach), dependent assets, orchestrating DAGs with a parent DAG, `TriggerDagRunOperator`, and shutting everything down.** (repo files `asset_13.py`, `14_asset_dependent.py`, `dag_orchestrate_1.py`, `dag_orchestrate_2.py`, `dag_orchestrate_parent.py`).*
