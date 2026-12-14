# Databricks Lakeflow Jobs – Revision Notes
## Part 2 of 4: Free Edition Setup, First Job, Task Settings, "Run If" Dependencies, If/Else Conditions

> **Series map**
> - Part 1 – Concepts (done)
> - **Part 2** – Free Edition setup, first job, task settings, run-if, if/else *(this file)*
> - Part 3 – Loops (For Each), dynamic values, task values, repair run
> - Part 4 – SQL values, real-time scenario, mapping table, alerts, scheduling, task types, job parameters, compute, notifications

---

## 1. Setting up Databricks Free Edition

You don't need any cloud account, cloud integration, external location or data lake setup. Just a Databricks account.

### Important tips
- **Use Free Edition, not Community Edition.** Community Edition does **not** have Databricks Jobs. If you use it, you'll wonder "why can't I see Jobs?".
- If your email is already associated with a **Community Edition** account, use a **different email** for Free Edition – otherwise it can sometimes take you back to Community Edition.

### Steps
1. Search "Databricks free edition" in any browser and open the link.
2. If you land on a page with a "Try Databricks" button, click it. **Don't click the express setup** button – that one is free only for a limited period, not completely free.
3. Look for **"Looking for Databricks Free Edition? Click here"** and click it.
4. Sign up with a normal **Gmail** (or any Microsoft/Outlook) account – it doesn't need to be a work or student email.
5. Next time you want to get in, go to "Try Databricks" again and choose the **"Already have an account? Log in"** option (the second link), using the same email.
6. You'll land on the Databricks **homepage** – that's your workspace.

### Notes
- The focus is on **Lakeflow Jobs** (a dedicated service); other services will be touched briefly along the way.
- If you haven't used Databricks before, it's *good to have* (not mandatory) to watch an introductory Databricks course first.
- Whatever exists on Azure Databricks works the same in Free Edition (more upgrades keep coming, like pipelines and jobs).

---

## 2. Finding Jobs & Pipelines in the UI

- On the left side there's a **Jobs & Pipelines** icon. If it doesn't appear (small screen/resolution), use **+ New → Job**; it's the same thing.
- Earlier this icon lived under the *Data Engineering* tab; it was moved to the **generic pane** because jobs aren't only for data engineers – data scientists use them too. Knowing jobs lets you contribute to data engineering projects *and* data engineering-with-AI projects.

### Match the same UI settings
- Click your **account → Settings → Developer**.
- Turn on **previews** (if the Previews option exists) and turn on **experimental features**.
- Especially make sure **"Tabs for notebooks and files"** is turned on – it will be used.
- Also turn on the **new Lakeflow Jobs UI** if it's available (the new UI was updated only recently; it only has small changes but they're nice).

---

## 3. Create demo notebooks (things to orchestrate)

To build a job you need something to orchestrate. Create:

1. **Workspace → Create folder** → `databricks jobs`
2. Inside it, another folder → `basics`
3. Inside `basics`, three simple notebooks (connect each to serverless compute):
   - **Notebook A** → `print("<some name>")`
   - **Notebook B** → `print("hey <name> bro")`
   - **Notebook C** → `print("hello <name> my bro")`

These are only print statements – no PySpark needed. Goal for the first job (same as the theory example): **run Notebook A, then run Notebook B and Notebook C in parallel.**

---

## 4. Creating the first job (step by step)

1. **Jobs & Pipelines → Create → Job**.
2. You can use the quick buttons, but it's recommended to click **"Add another task"** and pick **Notebook** manually.

### Task A – fields you'll see
| Field | What to set / what it means |
|---|---|
| **Task name** | Anything, e.g. `task A` |
| **Type** | Notebook (see list below) |
| **Source** | **Workspace** (since we're not using Git) |
| **Path** | Browse to `databricks jobs → basics → notebook A` |
| **Compute** | Serverless (default) |
| **Parameters** | None for now (added later) |
| **Notifications** | Add email/webhook to be notified when this **task** begins, completes or fails |
| **Retry policy** | Click the pencil: e.g. **1 retry, wait 15 seconds** |

### Task types available (you'll see these in the dropdown)
Notebook, **Python script**, **Python wheel**, **SQL**, **Pipeline** (yes, pipelines can run inside jobs), **dbt**, **Run Job** (a job inside a job!), **JAR**, **Power BI**, **Dashboard refresh**, **If/else condition**, **For each**, and more. Don't worry – tasks are covered in detail later.

> **Key advantage:** you can orchestrate **jobs inside jobs, pipelines inside jobs – everything inside a job.**

### Notifications at task level
- You can add alerts **per task**, not just per pipeline.
- Compare: in **Azure Data Factory** this isn't simple – you'd need a Logic App and a Web activity making an API call. In Databricks it's straightforward.

### Retry policy – why it matters
In the real world, pipelines sometimes fail due to **intermittent networking issues** etc. So add a retry policy. Example (1 retry, 15 seconds): if task A fails, it does **not** fail the entire job immediately – it waits 15 seconds, retries once, and then you see what happens.

Click **Create task**. Drag the task box wherever you like on the canvas.

### Task B
- Click **+ Task → Notebook**. By default it attaches to the previous task **"on success"**.
- Name: `task B`, Path: `notebook B`.
- **Depends on:** task A (default). You can change this.

### Task "Run if dependencies" – very important
This decides **how** a task is triggered based on the status of what it depends on. Options include:
- **All succeeded** (most common) – run only if every upstream task succeeded.
- **All failed** / **At least one failed** (relevant if multiple dependencies) etc.

So **not every task is configured "on success"** – you will also configure tasks to run **on failure** (e.g. a clean-up or alert task). That's how real pipelines are built.

### Parameters
- Added as key–value pairs in the UI, **or** as JSON.
- UI is better when you're in the web UI; JSON is handy when you aren't using it. (Later we'll see how to convert UI-entered config into JSON.)

### Task C – making it run after A (parallel with B)
- Add task → Notebook → name `task C`, path `notebook C`.
- By default it attaches *after B*. We don't want that.
- In **Depends on**, click the **x** to remove the dependency. Now it's **independent** (it would run in parallel with A at the very start).
- Since we want **C to run after A (not B)**, add **task A** as its dependency.
- Now the DAG: **A → B** and **A → C** (B and C in parallel).

> Note: if you wanted "task C only with A in parallel and B only if A succeeded", you'd leave C independent – but that's not the requirement here.

Click the square/fit button on the canvas if you can't see your tasks.

---

## 5. Running the job

1. **Rename the job** (click on the title), e.g. `job one`.
2. **Turn on "Performance optimized"** *(always do this)* – otherwise runs take much longer.
3. Click **Run now**, then **View run** to watch it.
   - Alternatively, go to the job and click the **Runs** tab to see all runs.

### What happens
- Task A runs first. When complete, **tasks B and C start together** (parallel).
- You can click a task to see its output (e.g. the printed text).
- Example durations observed: roughly 37s, 23s, 16s (the first task is slower because compute is starting).

### Views of a run
- **Graph view** – nice visual of the DAG.
- **Timeline view** – shows start time and duration per task; not handy for complex pipelines.
- **List view** – the preferred one for complex pipelines; also shows the **depends on** column.

### Editing a job later
Open the job → **Tasks** tab → the job editor opens. You can add tasks, delete tasks, or click any task to change its settings.

---

## 6. Conditionals – If/Else tasks

### Why conditions?
Currently, after task A **both** B and C run. What if you want **only one** of them, based on a condition?

**Scenario:**
- Run **task B if today is weekend**.
- Run **task C if today is weekday**.
- Only one of them should run each time.

This is like an `IF` in Excel, `CASE WHEN` in SQL, or `if/else` in a programming language. It's a very common real-world need (some tasks should only run on the weekend, not weekdays).

### Free Edition resource tip (important)
- In Free Edition you have limited resources. You might see errors like **"resources exhausted" / quota exceeded** for serverless or SQL-warehouse compute.
- That's **temporary** – wait ~**1 hour (max ~2 hours)** and the resources reset.
- Having many jobs can hold resources, so **keep only one job at a time** – either edit the existing job or **delete the old one** before creating a new one.

### Build it
1. Open the job → Tasks → delete the old tasks except task A (e.g. use **Delete task**).
2. After task A, click **+ Task** and scroll down to **If/else condition**.
3. Name it e.g. `if weekend` (in the demo it was labelled "if Saturday").
4. Set the **condition**. You can use any condition (even `1 == 1`), but here we want a function that tells us today's date info.
5. Click **"Insert dynamic value reference"** and look at the date/time options, e.g.:
   - `job.start_time.is_weekday` → returns **true/false** (true if today is a weekday).
   - `job.start_time.iso_weekday` → the numeric weekday.
   - `job.start_time.day` → day of the month (e.g. 24), not the weekday.
6. In the demo, the condition used was: **`job.start_time.iso_weekday == 7`** (an equals-to check against 7).
   - About the numbering: in some regions the week starts on Sunday (=1) so Saturday would be 7; but **in the run observed, Sunday returned 7**. That is how this function numbers the days (ISO-style: Mon=1 … Sun=7). So if you want weekend, check for 6 or 7 – verify what your day returns.
7. **Depends on:** task A.
8. Save the task.

### Add the true/false branches
- An if/else task has **two outcomes: true and false**.
- **Task B → true branch:** Add task → Notebook → name `task B`, path `notebook B`. By default it's attached to **True**. (Make sure you set the path; forgetting it causes an error.)
- **Task C → false branch:** Add task → Notebook → name `task C`, path `notebook C`. Change its dependency so it is **not** dependent on task B but dependent on the **if/else task's *false* outcome**.

Now the flow is: **Task A → If/else → (true) Task B / (false) Task C.**

### Run it
- **Run now → View run** (list or graph view).
- Compute starts, task A runs, then the if/else evaluates.
- Since the demo was run on a **Sunday**, `iso_weekday` returned **7**, the condition was true, and **task B** ran (the other branch was skipped).

You can click the condition task to see the evaluated expression and confirm the value (7).

**Takeaway:** this is how you add conditions to a Lakeflow job – "run this if true, run that if false" – and you can base it on any condition.

---

## 7. Quick revision checklist (Part 2)

- [ ] Use **Free Edition** (not Community Edition) and a fresh email if needed; log in using the "already have an account" link afterwards.
- [ ] Enable previews + experimental features + tabs for notebooks and files; use the new Lakeflow Jobs UI.
- [ ] Job → Tasks. Task settings: name, type, source (Workspace), path, compute, parameters, notifications, retry policy.
- [ ] Task types include notebook, Python script/wheel, SQL, pipeline, dbt, run job, JAR, Power BI, dashboard, if/else, for each.
- [ ] **Run if dependencies**: all succeeded (default), all failed, at least one failed, etc. – tasks can run on failure too.
- [ ] Parallel tasks = same upstream dependency. Remove/change "depends on" to rearrange.
- [ ] Always enable **Performance optimized** before running.
- [ ] Views: Graph, Timeline, **List** (best for complex jobs).
- [ ] Retry policy and per-task notifications are easy in Databricks (harder in ADF).
- [ ] **If/else task**: condition + true branch + false branch; use dynamic value references like `job.start_time.is_weekday` / `iso_weekday`.
- [ ] Free Edition: keep only **one job** at a time; "resources exhausted" errors clear in 1–2 hours.

**Next → Part 3:** For Each loops, concurrency, dynamic values, task values (set/get), widgets, and repair run.
