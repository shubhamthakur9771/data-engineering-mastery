# Apache Airflow Revision Notes — Part 6 of 8
## Scheduling: `start_date`, `end_date`, `catchup`, `schedule`, Presets, Cron, and Delta

> **Covers video:** ~3:59:00 → ~4:39:00
> **Repo files:** `dags/8_schedule_preset.py`, `dags/9_schedule_cron.py`, `dags/10_schedule_delta.py`
> **Mindset:** building a DAG is one skill; **scheduling** it is another. Real Airflow work needs both. Scheduling is fun, and honestly an endless game: someone always wants a different time or interval. We'll learn the three tools Airflow gives you, and then you can play.

---

## 1. Why scheduling?

You've built, tested, and deployed a DAG. Now you don't want to click "Trigger" again and again. You want it to run **automatically**, at the times you decide. That's what scheduling does.

---

## 2. The four scheduling parameters

These go inside the `@dag(...)` decorator.

| Parameter | Required? | Meaning |
|---|---|---|
| **`start_date`** | **Required** | From **which date** the DAG's execution begins. A starting point only. |
| **`end_date`** | Optional | The date after which the DAG **stops** running. If you don't set one, the DAG just **keeps running** on its schedule indefinitely. |
| **`catchup`** | Optional | Whether Airflow should run the DAG for **missed intervals**. |
| **`schedule`** | **Required** | The actual **timing**: interval, day, time. **The backbone of scheduling.** |

### 2.1 `start_date` vs `schedule`

- **`start_date`** = the starting point ("begin on 1 January 2026").
- **`schedule`** = *when and how often* it runs (daily at midnight, weekdays at 4 p.m., every 3 days...).

### 2.2 `catchup`: the important one

`catchup` tells Airflow to **run the DAG for the intervals that were missed**.

Example: you set `start_date` to **1 January 2026**, but the DAG is actually deployed on **28 January**. That leaves a **28-day gap**.

- **`catchup=True`** → Airflow runs the DAG for **all those previous intervals** (it "catches up").
- **`catchup=False`** → Airflow does **not** run for the missed intervals; it just starts from the **current** interval.

> **Version note:** in **Airflow 3.x, catchup is disabled by default**. In versions before 3.0 it was enabled by default. So if you want catchup, **set it to `True` explicitly**.

Catchup is also called the **initial load** or back-filling: use it when you want everything from the past loaded too.

---

## 3. Three ways to define `schedule`

1. **Presets**: ready-made, simple (`@daily`, `@hourly`...)
2. **Cron expressions**: flexible, the most widely used syntax
3. **Delta**: "every N days/hours", independent of the calendar

---

## 4. Method 1: Presets (`8_schedule_preset.py`)

Presets are predefined by Airflow:

| Preset | Runs |
|---|---|
| `@hourly` | every hour |
| `@daily` | every day at **12:00 a.m. (midnight)** |
| `@weekly` | once a week, at midnight |
| `@monthly` | once a month, at midnight |

### 4.1 The code

```python
from airflow.sdk import dag, task
from pendulum import datetime

@dag(
        dag_id="first_schedule_dag",
        start_date= datetime(year=2026, month=1, day=1, tz="America/Halifax"),
        schedule="@daily",
        is_paused_upon_creation=False,
        catchup=True
)
def first_schedule_dag():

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
first_schedule_dag()
```

### 4.2 Why `pendulum` for the date?

You *can* use Python's built-in `datetime`, but then you must handle **time zone conversions manually**. **`pendulum`** is a library Airflow supports well: you simply pass a **time zone** (`tz="America/Halifax"`, or your own, e.g. `Asia/Kolkata`) and it takes care of the conversion.

- If you don't set a time zone, **UTC** is used by default. That can produce surprises if you live elsewhere.
- Write the start date in full: `datetime(year=2026, month=1, day=1, tz="...")`.

### 4.3 `is_paused_upon_creation=False`

Remember that DAGs are paused by default (Part 4). This parameter **auto-enables the DAG as soon as it's created**, so you don't have to flip the toggle in the UI. That's handy while learning; just know that keeping DAGs paused at first is the safer production habit.

### 4.4 What you'll observe

- The DAG appears and **starts running right away**, without you pressing anything. In the demo it was ~4:15 p.m. on 28 January. Since the daily midnight time had already passed, Airflow ran it.
- In the **Runs** tab, the **run type is "scheduled"** (a manual Trigger would show "manual").
- The DAG's **schedule column** displays something like **`0 0 * * *`**: presets are really cron expressions underneath (minute 0, hour 0, every day).
- With **`catchup=True`**, and a start date days or weeks in the past, Airflow creates a run for **every missed interval** from the start date onward. That's why the next DAGs use a start date only a couple of days before "today" and an end date: to keep the demos small.

### 4.5 Practical tips from this lab

- **Every DAG needs a unique `dag_id`.** If you copy a file and forget to change the name, two files fight over the same DAG and you'll only see one.
- A new DAG can take **longer than 30 seconds** to appear, especially if the file imports libraries. If the processor can't finish parsing in time, it just retries, and may time out repeatedly. The fix is raising the DAG-bag import timeout in `config/airflow.cfg` to **30 seconds** (from Part 4).
- You can click **Reparse DAG** to speed things up.

---

## 5. Method 2: Cron (`9_schedule_cron.py`)

Presets only give you midnight (and hourly). What if you want **4 p.m. on weekdays**? Use **cron**.

### 5.1 The cron syntax (five fields)

```
┌──────── minute        (0-59)
│ ┌────── hour          (0-23, 24-hour clock)
│ │ ┌──── day of month  (1-31)
│ │ │ ┌── month         (1-12)
│ │ │ │ ┌ day of week   (Mon-Fri / 0-6 ...)
│ │ │ │ │
* * * * *
```

A `*` means "every." So `0 16 * * MON-FRI` means: **minute 0, hour 16 (4 p.m.), every day of the month, every month, Monday to Friday.**

> **Don't memorise cron.** Nobody should be asked to recite it. Look it up in a cron helper website (a "crontab guru"-style tool), in the docs, or ask an AI assistant: *"cron expression to run at 4 p.m. every weekday."* Verify the result in a cron helper. Learn the five positions (minute, hour, day, month, weekday) in 10–15 minutes and you're set.

### 5.2 The code

```python
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable


@dag(
        dag_id="cron_schedule_dag",
        start_date= datetime(year=2026, month=1, day=26, tz="America/Halifax"),
        schedule=CronTriggerTimetable("0 16 * * MON-FRI",timezone="America/Halifax"),
        end_date= datetime(year=2026, month=1, day=31, tz="America/Halifax"),
        is_paused_upon_creation=False,
        catchup=True
)
def cron_schedule_dag():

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
cron_schedule_dag()
```

### 5.3 Key points

- Import **`CronTriggerTimetable`** from `airflow.timetables.trigger` and pass it as the `schedule`.
  - Don't try to memorise class names and import paths; they change between versions. Copy them from the documentation.
- **You must pass the `timezone`** to `CronTriggerTimetable`. Forgetting it gives an error saying the keyword-only argument `timezone` is required. (UTC is the default elsewhere, but here you must state it.)
- `MON-FRI` works in the day-of-week field, so you get **weekday-only** runs. (Using `*` there would mean every day.)
- We also set an **`end_date`** (31 January) so the DAG doesn't run forever.

### 5.4 What you'll observe

With `start_date` 26 January, catchup on, and "now" being the 28th after 4 p.m.: **three runs** appear, for the **26th, 27th, and 28th**. Catchup in action. That also confirms the cron expression works.

---

## 6. Method 3: Delta (`10_schedule_delta.py`)

### 6.1 The problem cron can't solve

Suppose you want to run a DAG **every 3 days**, starting 1 January: 1, 4, 7, 10, 13 ... 28, and then the next one should be **31**, then 3 February, 6 February, and so on.

You might try cron with specific dates (`1,4,7,10,...` in the day-of-month field), but:

1. **Cron restarts every month.** After the 28th, the next month starts again from the **1st**, which breaks the 3-day spacing.
2. Months have **different lengths** (28/29/30/31 days), so you'd have to write a different cron for different months.
3. The "right" next dates after a month ends (e.g. the 2nd or 3rd) don't line up with a fixed day list.

So with cron you can't express "every N days" cleanly.

### 6.2 The solution: `DeltaTriggerTimetable`

It works like the cron timetable, but you give it a **duration** (a gap) instead of a cron string: "run every 3 days," regardless of where the month starts or ends.

```python
from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable


@dag(
        dag_id="delta_schedule_dag",
        start_date= datetime(year=2026, month=1, day=26, tz="America/Halifax"),
        schedule=DeltaTriggerTimetable(duration(days=3)),
        end_date= datetime(year=2026, month=1, day=31, tz="America/Halifax"),
        is_paused_upon_creation=False,
        catchup=True
)
def delta_schedule_dag():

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
delta_schedule_dag()
```

### 6.3 Key points

- Import **`DeltaTriggerTimetable`** from `airflow.timetables.trigger`, and **`duration`** from `pendulum`.
- `duration(days=3)` means "every 3 days."
- **Do not pass a time zone** to `DeltaTriggerTimetable` (unlike the cron one). Passing it caused an error in the lab, so remove it.
- The timing of the run time of day follows the start date's time; adjust as needed.

### 6.4 What you'll observe

In the UI, the schedule shows **"every 3 days"** (rather than a cron string). With the 26 January start date, there's a run for the **26th**, and the next one is on the **29th**, three days later, no matter what the calendar looks like.

### 6.5 Want more options?

The docs list **`CronTriggerTimetable`**, **`DeltaTriggerTimetable`**, and also **`MultipleCronTriggerTimetable`** (several cron expressions in one schedule). The documentation gives little example code; it mostly lists the classes. To see every parameter you can add, open the class's **source** link in the docs. It all depends on your requirements.

---

## 7. Choosing a schedule method

| Method | Use it when | Example |
|---|---|---|
| **Preset** | Simple, standard cadence at midnight/hourly | `schedule="@daily"` |
| **Cron** | A specific time, or specific days of the week/month | `CronTriggerTimetable("0 16 * * MON-FRI", timezone=...)` |
| **Delta** | A fixed gap, like every N days/hours, ignoring the calendar | `DeltaTriggerTimetable(duration(days=3))` |

Notice what all three have in common: they run the DAG **at a point in time** (they're **trigger-based**). In Part 7 you'll meet a different kind of schedule, **interval-based**, which behaves differently and powers incremental loading.

---

## 8. Quick recap

- Four parameters: **`start_date`** (required), **`end_date`** (optional), **`catchup`** (optional, default **False** in Airflow 3), **`schedule`** (required).
- **Catchup** = run for missed intervals between `start_date` and now.
- Use **`pendulum.datetime(..., tz="...")`** for dates, because it handles time zones (otherwise UTC).
- **Presets:** `@hourly`, `@daily`, `@weekly`, `@monthly` (midnight). Cron underneath: `0 0 * * *`.
- **Cron:** `minute hour day-of-month month day-of-week`. Use `CronTriggerTimetable(expr, timezone=...)`; **timezone required**. Look expressions up; don't memorise.
- **Delta:** `DeltaTriggerTimetable(duration(days=N))` for "every N days" (cron can't do it across months). **No time zone argument.**
- `is_paused_upon_creation=False` auto-enables the DAG. Scheduled runs show **run type "scheduled"**.
- Each DAG needs a **unique `dag_id`**.

### Self-check questions

1. Which of the four scheduling parameters are required?
2. What's the difference between `start_date` and `schedule`?
3. Explain catchup with the 1 January → 28 January example. What's the default in Airflow 3?
4. Why prefer `pendulum.datetime` over Python's `datetime`? What time zone is used if you set none?
5. What does `@daily` run at, and what cron expression is behind it?
6. Name the five cron fields in order. What does `0 16 * * MON-FRI` mean?
7. What error appears if you forget the `timezone` in `CronTriggerTimetable`?
8. Why can't cron express "every 3 days" properly? Which class solves this?
9. Which timetable should you *not* give a time zone to?
10. How can you tell in the UI that a run came from a schedule rather than a manual trigger?

---

*Next: **Part 7 — Incremental load, interval-based schedules, date context variables, Jinja templating, and special-date schedules** (repo files `11_incremental_load.py`, `12_special_dates.py`).*
