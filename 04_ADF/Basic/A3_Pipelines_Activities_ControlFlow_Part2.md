# Module A3 — Pipelines, Activities & Control Flow Basics
## Part 2 of 3

> **Continuing from Part 1.** Already covered: Pipeline canvas & authoring; Activity types overview; Activity dependency conditions; ForEach; If Condition; Switch.
> **This part covers:** Until activity; Wait activity; Execute Pipeline activity; Lookup activity; Get Metadata activity; Set Variable / Append Variable; Filter activity.

---

## 0. Module Setup — Continuing A3

### 0.1 New Azure resources required for Part 2
**None.** Still the same three resources from A1/A2: `rg-adf-learning`, `adf-learning-dev`, `stadflearningdev`. No Databricks, no SQL DB, no new linked services needed for any of the seven subtopics in this part.

**Cost note:** Lookup, Get Metadata, Set/Append Variable, Filter, Wait, and Until are all pure control activities — billed as pipeline activity runs at the same trivially small per-1,000-runs rate as Part 1's activities. **Execute Pipeline** is also a control activity itself and free at that layer, but remember it *invokes* a child pipeline, so the real cost is whatever activities live inside that child pipeline — if the child does a Copy or a Databricks Notebook, you're paying for that, not for the Execute Pipeline wrapper. Nothing in this part touches Data Flow debug clusters or Databricks compute, so this remains one of the cheapest modules in the roadmap.

### 0.2 Git workflow — continuing the branch
You're still on the same feature branch from Part 1 — no new branch needed:

```bash
git status
# should show: On branch feature/A3-pipelines-control-flow
```

If you closed your terminal/session since Part 1, just re-checkout:

```bash
cd adf-learning
git checkout feature/A3-pipelines-control-flow
git pull origin feature/A3-pipelines-control-flow   # in case you pushed WIP earlier
```

Keep committing incrementally as you build each subtopic's practice pipeline — don't wait until the end of the whole module for one giant commit. A reasonable cadence: one commit per subtopic, e.g.:

```bash
git add .
git commit -m "A3: add Lookup + ForEach chain over regions.csv"
```

### 0.3 Dataset for this part
**Reusing the same two files from Part 1** — `raw/A3/regions.csv` and `raw/A3/orders_control.json`. No new dataset needed: Lookup, Get Metadata, and Filter all read from these same files, and Wait/Until/Set-Append Variable/Execute Pipeline are data-agnostic control activities that just need *some* driving data, which these files already provide.

One new tiny artifact you will create yourself in section 3 (Execute Pipeline): a second, **child** pipeline, `PL_A3_ChildRegionLoader`, since Execute Pipeline can't be demonstrated without something to call.

---

## 1. Until Activity

### 1.1 WHAT
**Until** is a container control activity that repeatedly executes its inner activities in a loop **until a boolean expression evaluates to `true`**, or until an optional timeout is reached — directly analogous to a `do...while` loop (it always runs the inner activities at least once, then re-checks the condition). Unlike ForEach, Until does not iterate over a known, fixed collection — the number of iterations is unknown in advance and depends entirely on runtime conditions.

### 1.2 WHY
Some production waits genuinely cannot be expressed as "loop over this list N times" because you don't know N ahead of time — you know only the *condition* that means "stop." The canonical example: polling an external system ("has the vendor's nightly file landed in the drop folder yet?", "has a REST API job finished processing?", "has a Databricks job cluster transitioned from RUNNING to TERMINATED?"). Until, paired with Wait and a status-checking activity (often Web or Get Metadata), is the standard ADF pattern for polling-based orchestration — a extremely common real-world requirement whenever ADF has to wait on a system it doesn't control the timing of.

### 1.3 WHERE ELSE
This maps directly to Airflow's **Sensors** (`FileSensor`, `HttpSensor`, `ExternalTaskSensor` — all poll-until-condition-met), Step Functions' `Wait` + `Choice` loop pattern for polling long-running jobs, and general-purpose polling loops in any backend system integrating with an async API (e.g., polling an AWS Batch job or a payment gateway's "check status" endpoint until it returns `SUCCEEDED`/`FAILED`). Anywhere you integrate with a system that does async work and only exposes "check back later," you'll reach for this exact do-while-with-timeout pattern.

### 1.4 HOW — step by step in ADF Studio
1. Search "Until" in the Activities pane, drag onto canvas, rename `Until_FileArrives`.
2. Select it → bottom pane → **Settings** tab:
   - **Expression**: a boolean expression, evaluated *after* each iteration of the inner activities — e.g., `@equals(variables('FileFound'), true)`. Until keeps looping while this is `false` and stops the moment it evaluates `true`.
   - **Timeout**: a duration in `D.HH:MM:SS` format (default is `0.12:00:00`, i.e., 12 hours) — the whole Until activity fails if the condition is never met within this window. Always set this explicitly and deliberately for polling scenarios — an un-set 12-hour default silently burns a huge chunk of a debug run's allowed lifetime if your logic has a bug and never flips the flag.
3. Click the pencil icon ("Edit Activities") to enter the inner canvas.
4. Inside, build the actual check: for our practice exercise, drag a **Get Metadata** activity (covered in section 5) pointed at `raw/A3/regions.csv`'s parent folder with the **Exists** field, followed by a **Set Variable** activity that sets `FileFound` to the Get Metadata output's `exists` value.
5. Exit to the outer canvas. The Until activity will now: run Get Metadata → Set Variable → check the expression (`FileFound == true`) → if false, loop back to Get Metadata again → repeat until true or timeout.
6. To avoid hammering a source system every millisecond, it's standard practice to add a **Wait** activity (section 2) as the last step inside the Until's inner canvas, e.g., `Wait 30 seconds` before the next re-check.
7. Debug and watch the **Output** tab — Until's JSON output shows the number of iterations actually executed before the condition was met (or the timeout fired).

### 1.5 EDGE CASES & gotchas
- **Do-while semantics**: the inner activities run **at least once**, even if the condition would already be `true` before the first run — you cannot get "zero iteration" behavior from Until; if you need "only run if X is already true," that's an If Condition, not an Until.
- **No native max-iteration-count setting**: Until is governed purely by the boolean expression + timeout duration, not by an "iterate at most N times" setting — if you need a hard iteration cap (e.g., "poll at most 20 times"), you build a counter variable yourself (Set/Append Variable incrementing each loop) and fold `@less(variables('Counter'), 20)` into an OR with your real condition.
- **Timeout is for the whole Until, not per-iteration**: a single slow inner activity can consume most of the timeout budget in one iteration — factor in worst-case inner-activity duration when setting Timeout, not just "how many times do I expect to loop."
- **Cost/quota risk**: a badly configured Until with a very short Wait and a long Timeout can generate thousands of activity runs against a downstream API/file system in a single pipeline run — this is the most common way beginners accidentally rate-limit-abuse or trip alerts on a real source system. Always start Until exercises with generous Wait intervals (30s+) and short Timeouts (a few minutes) while testing.
- **Interview angle**: "ForEach vs Until — how do you decide?" — ForEach: you know the collection/count upfront (data-driven iteration). Until: you don't know the count, you know only the stopping *condition* (event/state-driven iteration, classic polling). Mentioning the do-while-not-while distinction (at-least-once execution) is a strong signal of real hands-on experience, not just documentation-reading.

---

## 2. Wait Activity

### 2.1 WHAT
**Wait** is the simplest control activity in ADF: it pauses pipeline execution for a specified number of seconds, then automatically proceeds. It has exactly one setting — a **Wait time in seconds** — and does nothing else: no condition, no branching, no external interaction.

### 2.2 WHY
Despite its simplicity, Wait solves a real production problem: **eventual consistency delays**. Many Azure services and external APIs don't guarantee a write is immediately visible/queryable — e.g., a file just written to ADLS might not be immediately picked up by a downstream trigger evaluation, a REST API might return "202 Accepted, processing" and genuinely need a few seconds before a status check returns anything meaningful, or a just-created resource (a dynamically-provisioned SQL DB, a just-scaled-up IR) might need a brief settle period before the next activity can successfully connect to it. Wait is also the standard throttle inside polling loops (paired with Until, as seen above) to avoid hammering a source system on every check.

### 2.3 WHERE ELSE
Every orchestration and scripting environment has an equivalent primitive: `time.sleep()` in Python, `Start-Sleep` in PowerShell, Airflow's implicit poke-interval on sensors, Step Functions' native `Wait` state (functionally identical concept). Rate-limit-aware API integration code in virtually any language uses a sleep/backoff pattern for the exact same eventual-consistency and throttling reasons.

### 2.4 HOW — step by step in ADF Studio
1. Search "Wait" in Activities, drag onto canvas, rename `Wait_30s_BeforeRecheck`.
2. Select it → bottom pane → **General**/**Settings** tab (Wait has almost nothing else to configure) → **Wait time in seconds** field → enter a literal integer (e.g., `30`) or, via **Add dynamic content**, an expression producing a number, e.g. `@pipeline().parameters.PollIntervalSeconds` if you want the delay to be configurable per-environment.
3. Wire it wherever a deliberate pause is needed — most commonly as the last activity inside an Until loop's inner canvas (see section 1), or between a "trigger an async job" Web activity and the first status-check attempt.
4. Debug — the pipeline run's Gantt/duration view in the Monitor tab will show the Wait activity's block taking up exactly its configured duration, useful for visually confirming your polling cadence in a run history review.

### 2.5 EDGE CASES & gotchas
- **Maximum wait time**: the platform limit is very large in practice (documented cap runs into the hundreds of thousands of seconds), but production guidance is: **never use Wait for genuinely long pauses** (hours+) — a long-running Wait activity ties up pipeline/activity-run resources and monitoring slots unnecessarily; for "wait until tomorrow" or "wait 6 hours" style requirements, use a **scheduled/tumbling window trigger** to kick off a fresh pipeline run instead of one giant pipeline sitting in a Wait activity for hours.
- **Wait doesn't check anything**: it's easy for beginners to reach for Wait when they actually want Until — Wait always resumes after its fixed duration regardless of whether the thing you were waiting for actually happened; if you need "wait *until X is true*, checking periodically," that's Until+Wait combined, not Wait alone.
- **No cost, but real time cost**: Wait doesn't consume meaningful billed compute, but it does consume **wall-clock pipeline duration**, which matters for SLA-sensitive pipelines — chaining several unnecessary Wait activities is a common way beginners silently slow down a pipeline that has an actual downstream deadline (e.g., "data must be ready by 6 AM for a BI refresh").
- **Interview angle**: "Why not just add error-handling retry policy on the activity instead of a manual Wait?" — good answer: every activity in ADF has a built-in **Retry** and **Retry interval** setting (on the **General** tab of any activity) for transient failures — that's the right tool for "this activity might transiently fail, retry it automatically." Wait is for deliberate, planned pauses in otherwise-successful execution flow (eventual consistency, throttling), a different problem than retry-on-failure.

---

## 3. Execute Pipeline Activity (Invoking Child Pipelines)

### 3.1 WHAT
**Execute Pipeline** invokes another pipeline (a "child" pipeline) from within the current ("parent") pipeline, optionally passing parameter values into the child and optionally waiting for the child to finish before the parent continues. It's the mechanism for composing large orchestration logic out of smaller, reusable, independently-testable pipeline units — directly analogous to a function/subroutine call in programming.

### 3.2 WHY
As pipelines grow, a single flat canvas becomes unreadable and hard to maintain (Part 1's canvas-performance gotcha). Execute Pipeline lets you decompose: a top-level "orchestrator" pipeline that calls `PL_LoadRegion`, `PL_LoadOrders`, `PL_SendCompletionAlert` as three Execute Pipeline calls, each of which is independently testable, independently reusable across other orchestrators, and independently owned/versioned in your Git repo. It's also the **only** way to achieve nested looping in ADF (recall Part 1's ForEach gotcha: no ForEach-inside-ForEach — you put the inner loop in a child pipeline and Execute-Pipeline it from inside the outer ForEach).

### 3.3 WHERE ELSE
Directly analogous to Airflow's `TriggerDagRunOperator` (one DAG triggering another), Step Functions' nested state machine invocation, dbt's `dbt run --select +model` dependency chains, and — at the most basic programming level — any function call that encapsulates reusable logic behind parameters. The "orchestrator pipeline calling worker pipelines" pattern is the standard enterprise ADF architecture for any factory with more than a handful of pipelines.

### 3.4 HOW — step by step in ADF Studio

**Step A — build the child pipeline first:**
1. Create a new pipeline, name it `PL_A3_ChildRegionLoader`.
2. Right pane → pipeline-level **Parameters** tab → **+ New** → name `RegionName`, type `String`, default value empty (or a sample like `East US`).
3. Inside this child pipeline, drag a simple **Set Variable** activity (you'll need a pipeline **Variable** too — right pane → **Variables** tab → **+ New** → name `Message`, type `String`) that sets `Message` to an expression like `@concat('Loaded region: ', pipeline().parameters.RegionName)` — this is a trivial stand-in for "real work the child does," enough to prove parameter passing works.
4. Save (and Publish if you want to invoke the **published** version rather than only debug it inline).

**Step B — call it from the parent:**
5. Back in `PL_A3_ControlFlowDemo` (or a new parent pipeline `PL_A3_ParentOrchestrator`), search "Execute Pipeline" in Activities, drag onto canvas, rename `Execute_ChildRegionLoader`.
6. Select it → bottom pane → **Settings** tab:
   - **Invoked pipeline**: dropdown listing all pipelines in the factory → select `PL_A3_ChildRegionLoader`.
   - **Wait on completion**: checkbox. **Checked (default)** = parent blocks until the child finishes and the child's success/failure propagates to the parent's activity status (synchronous call). **Unchecked** = fire-and-forget — the parent immediately moves on and does **not** know or care whether the child later succeeds or fails (asynchronous call).
   - **Parameters**: a key-value grid auto-populated from the child pipeline's declared parameters — set `RegionName` to, e.g., `@item().region_name` if you're calling this from inside a ForEach over the regions Lookup output, or a literal string for a standalone test.
7. Debug the parent. In the **Output** tab of the Execute Pipeline activity you'll see a `pipelineRunId` for the child run — click through (or check the Monitor tab) to see the child pipeline's own independent run history entry.

### 3.5 EDGE CASES & gotchas
- **"Wait on completion" unchecked = no error propagation**: this is a very common production bug — if you fire-and-forget a child pipeline and it fails, the parent shows **Succeeded** and nobody is alerted unless the child pipeline itself has its own failure-alerting wired in. Only uncheck this when you genuinely want fire-and-forget semantics (e.g., kicking off a long-running, non-blocking notification pipeline) — default to checked for anything where the parent's own success should reflect the child's outcome.
- **Nested Execute Pipeline depth limit**: there is a platform-enforced maximum nesting depth for chained Execute Pipeline calls (parent → child → grandchild → ...) — deep call chains (e.g., 5+ levels) are a real limit to be aware of, not just a style concern; keep orchestration hierarchies shallow (2–3 levels is typical enterprise practice).
- **Parameters are one-way (parent → child)**: a child pipeline cannot return arbitrary output values back to the parent the way a function returns a value — if the parent needs data computed inside the child, the common workaround is having the child write to a control table/file that the parent subsequently reads (e.g., via Lookup), or restructuring so the value-producing logic lives directly in the parent instead of the child.
- **Debug-mode child invocation**: when you Debug a parent, by default the Execute Pipeline activity runs the child's **published** version, not the child's unsaved draft edits — a very common "why isn't my child pipeline change showing up" confusion; there is a "Debug" vs the exact published-vs-draft nuance to double-check per Studio version, but the safe habit is: **always Publish the child before debugging a parent that calls it**, to avoid ambiguity.
- **Interview angle**: "How do you version-control a factory with 100+ interdependent pipelines?" — this is exactly where the parent/child Execute Pipeline pattern plus Git-mode branching earns its keep: each child pipeline is a small, independently reviewable unit in a PR, and orchestrator pipelines change far less often than the worker pipelines they call — a strong architectural answer for senior-leaning interview questions.

---

## 4. Lookup Activity

### 4.1 WHAT
**Lookup** reads data from a dataset (a file, a database table/query, an API response via certain connectors, etc.) and returns it as **activity output** — either the **first row only** (as a JSON object) or, with "First row only" unchecked, an **array of all matching rows** — for downstream activities (typically ForEach, If Condition, or Set Variable) to consume via `@activity('LookupName').output`. Crucially, Lookup does **not** write data anywhere — it only reads and exposes the result in-memory to the rest of the pipeline run.

### 4.2 WHY
Lookup is the entry point for essentially every metadata-driven pipeline pattern in ADF: read a control/config table listing "which tables to copy tonight," read a single settings row ("what's today's batch ID"), or read a small reference file to drive branching logic. It's the bridge between "data sitting in storage" and "values a control activity like ForEach/If/Switch can actually reason about," since those control activities need JSON-shaped expression inputs, not raw files.

### 4.3 WHERE ELSE
This is the same role as a "config fetch" step in any orchestrator: Airflow tasks that query a `metadata` table before dynamically generating downstream tasks, dbt's use of `seeds` or a `ref()`'d config model to drive Jinja loops that generate SQL per-entity, or a plain application-startup pattern of "read config from a file/DB before deciding what to do." Any system with a "control table drives dynamic behavior" design uses some version of this read-small-metadata-first step.

### 4.4 HOW — step by step in ADF Studio
1. First, create the dataset it will read: **Author** → **Datasets** → **+** → **Azure Data Lake Storage Gen2** → format **DelimitedText** → name `DS_A3_RegionsCSV` → link to your ADLS linked service → File path `raw/A3/regions.csv` → check **First row as header**.
2. Search "Lookup" in Activities, drag onto canvas, rename `Lookup_Regions`.
3. Select it → bottom pane → **Settings** tab:
   - **Source dataset**: select `DS_A3_RegionsCSV`.
   - **Use query** (for file-based sources like ours, this is usually left as **Wildcard file path**/default — the "Query" option is more relevant for SQL-type datasets, where you can choose **Table**, **Query**, or **Stored procedure**).
   - **First row only**: **checked** → returns a single JSON object (the first data row). **Unchecked** → returns `{ count: N, value: [ {...}, {...}, ... ] }`, an array of every row — this is the setting you want when feeding a ForEach.
4. For our practice pipeline: **uncheck** First row only (we want all 5 regions to drive a subsequent ForEach).
5. Debug and inspect the **Output** tab: you'll see the full JSON, e.g. `{"count": 5, "value": [{"region_id": "1", "region_name": "East US", ...}, ...]}`.
6. Wire this Lookup's output into a downstream ForEach's **Items** field: `@activity('Lookup_Regions').output.value`.

### 4.5 EDGE CASES & gotchas
- **Hard limits — memorize these**: maximum **5,000 rows** returned, and maximum **4 MB** total output size — if your source has more rows, only the *first* 5,000 are returned silently (no error), which is a dangerous silent-truncation trap in production if a control table grows past 5,000 rows over time. If your data can exceed either limit, the standard workaround is a two-level pipeline: an outer loop (often an Until with a counter, or a ForEach over pre-computed chunks) driving an inner pipeline that Looks up one bounded chunk at a time.
- **Longest Lookup duration before timeout is 24 hours** — generous, but a signal that Lookup is meant for fast metadata reads, not a substitute for a real data-processing engine.
- **"exact one result set" for SQL query/stored-procedure mode**: if you point Lookup at a stored procedure or query that returns multiple result sets, it fails — Lookup expects exactly one result set back.
- **All values come back as strings from file-based sources**: reading a CSV, every field in the Lookup's JSON output is a string, even a column that "looks numeric" (like `region_id`) — if you need numeric comparison downstream (e.g., in an If Condition), you must explicitly cast with `@int(item().region_id)` rather than assuming type coercion happens for you.
- **Interview angle**: "Lookup vs Get Metadata — what's the difference?" — Lookup reads the **content/rows** of a dataset (what's *inside* the file/table); Get Metadata reads **properties about** a file/folder/table itself (does it exist, when was it last modified, how big is it, what are its column names) without reading the actual row-level content. A very common early-interview question to separate people who've only read docs from people who've actually built with both.

---

## 5. Get Metadata Activity

### 5.1 WHAT
**Get Metadata** retrieves metadata **about** a file, folder, or table — not its contents — such as whether it exists, its size, last-modified timestamp, child item list (for a folder), or column structure (for a tabular dataset). You configure it against a dataset (same dataset types as Copy/Lookup) and select which specific metadata **fields** you want returned via a checklist in the **Field list**.

### 5.2 WHY
Production pipelines constantly need to answer questions *before* attempting real work: "does this file even exist before I try to Copy it (avoiding a hard failure)?", "is this file newer than the last time I processed it (avoiding reprocessing unchanged data)?", "how many files are sitting in this folder right now (to decide whether to run at all)?", "what columns does this file actually have (to validate against an expected schema before loading)?" Get Metadata answers all of these cheaply, without the cost/time of actually reading and moving the data, making it the standard pre-flight-check activity ahead of Copy or Data Flow steps.

### 5.3 WHERE ELSE
Equivalent to `os.path.exists()` / `os.stat()` in Python scripting, Airflow's `FileSensor` (which internally checks existence/metadata rather than reading content), and the general software pattern of "check before you act" (existence checks before file opens, `HEAD` HTTP requests before a full `GET`). In data engineering specifically, "check the landing zone before triggering downstream processing" is one of the most common ingestion-pipeline guard patterns across every ETL tool, not an ADF-specific idea.

### 5.4 HOW — step by step in ADF Studio
1. Search "Get Metadata" in Activities, drag onto canvas, rename `GetMetadata_OrdersFile`.
2. Select it → bottom pane → **Dataset** tab → select (or create) a dataset pointing at `raw/A3/orders_control.json` (e.g., `DS_A3_OrdersJSON`, JSON format).
3. Still in the **Dataset** tab, click **+ New field** under **Field list**, and pick from the dropdown — common current options: **Item name**, **Item type** (File/Folder), **Size**, **Created**, **Last modified**, **Child items** (folder only — returns names+types of everything inside), **Content MD5**, **Structure** (column names/types — for tabular/structured sources), **Column count**, **Exists**.
4. For our practice pipeline, add three fields: **Exists**, **Last modified**, **Size**.
5. Debug and inspect the **Output** tab — you'll see something like `{"exists": true, "lastModified": "2026-08-30T...", "size": 512, ...}`.
6. Chain a downstream **If Condition** using `@activity('GetMetadata_OrdersFile').output.exists` to decide whether to proceed with a Copy activity or branch to a "file missing" alert path — this is the canonical Get Metadata → If Condition pre-flight-check pattern.

### 5.5 EDGE CASES & gotchas
- **"Exists" is the one field that never throws**: if you request any field *other* than Exists (e.g., Size, Last Modified) against a path that doesn't exist, the activity **fails** outright rather than returning a graceful "not found." If your goal is "check if a file exists without risking a pipeline failure," request **only** the Exists field in that Get Metadata call — check existence first (in its own activity), and only run a *second* Get Metadata call for richer fields (Size, Last Modified) once you already know the file is there (e.g., wired via a Succeeded dependency off an If Condition that confirmed Exists = true).
- **Child items has its own row-count-like limits** on very large folders — for folders with an enormous number of files, retrieving Child Items can be slow/heavy; it's meant for reasonable folder listings, not a substitute for a proper file-catalog/metadata-store system at scale.
- **Structure field depends on connector support**: not every dataset type supports returning column Structure — this is most reliable against well-defined tabular sources (Delimited Text with headers, SQL tables) and less consistently available on some semi-structured/binary formats.
- **Get Metadata reads only from the *source side* — it cannot inspect a Sink's future state** — a common beginner misconception is trying to use it to "check if my Copy activity is about to overwrite something" against the sink path before Copy runs; that's a valid pattern, you just point the Get Metadata's dataset at the sink location, not the source, to check the destination instead.
- **Interview angle**: "How do you avoid a pipeline hard-failing when an expected source file is missing?" — the textbook answer is exactly the pattern above: Get Metadata (Exists field only) → If Condition on `exists` → True branch does the real Copy/processing, False branch does graceful handling (alert, log, or simply do nothing) — demonstrates you understand Get Metadata's Exists-only-safe-field nuance, which is a strong signal in an interview.

---

## 6. Set Variable / Append Variable

### 6.1 WHAT
**Set Variable** assigns a value to a pipeline-scoped variable (declared upfront in the pipeline's **Variables** tab, typed as String, Boolean, or Array). **Append Variable** adds a single new item onto the end of an existing **Array**-typed variable (it only works on Array variables — there's no "append" concept for String/Boolean). Both are simple, single-purpose control activities with no source/sink — they only touch in-memory pipeline state for the duration of that run.

### 6.2 WHY
Pipelines frequently need to carry state across activities that isn't naturally available as a direct activity-output reference — e.g., accumulating a list of "which regions succeeded" across ForEach iterations to email a single summary at the end, tracking a running counter for an Until loop, or capturing a computed flag (like the Get Metadata `exists` check) into a named variable so multiple later activities can reference it by a clean name (`variables('FileFound')`) instead of a long `@activity('GetMetadata_X').output.exists` expression repeated everywhere. Variables are the closest thing ADF has to local variables in general-purpose programming.

### 6.3 WHERE ELSE
Directly analogous to declaring and mutating a local variable in any imperative language, Airflow's XComs (cross-task communication, though XComs are more activity-output-like than pipeline-variable-like), and accumulator patterns in distributed processing (e.g., Spark accumulators) — the core idea of "a named, mutable slot that persists across steps in one execution" is universal.

### 6.4 HOW — step by step in ADF Studio
1. First declare the variables: select the pipeline canvas background (not any activity) → right pane → **Variables** tab → **+ New**:
   - `ProcessedRegions`, type **Array**, default empty `[]`.
   - `LastRegionChecked`, type **String**, default empty.
2. Search "Set Variable" in Activities, drag onto canvas, rename `SetVar_LastRegionChecked`.
3. Select it → bottom pane → **Variables** tab → **Variable type / Name**: choose `LastRegionChecked` → **Value**: **Add dynamic content** → `@item().region_name` (if inside a ForEach).
4. Search "Append Variable" in Activities, drag onto canvas (typically **inside** a ForEach's inner canvas, so it runs once per iteration), rename `AppendVar_ProcessedRegions`.
5. Select it → bottom pane → **Variables** tab → **Name**: `ProcessedRegions` → **Value**: `@item().region_name`.
6. After the ForEach completes, add a downstream activity (e.g., a Web activity posting a summary, or just a final Set Variable for inspection) referencing `@variables('ProcessedRegions')` — by that point it will contain every region name appended during the loop, e.g. `["East US", "West Europe", "Southeast Asia", "Australia East", "Brazil South"]`.
7. Debug and inspect each activity's Output tab to watch the array grow iteration by iteration (visible cumulatively only in the final state, but you can add a temporary Web/Set Variable debug step mid-loop while learning to "peek" at intermediate state).

### 6.5 EDGE CASES & gotchas
- **No branch-local or loop-local scope**: as flagged in Part 1's If Condition section, **all** pipeline variables are pipeline-run-scoped, not scoped to the branch/iteration they're set in — this is doubly important for Append Variable, since its entire purpose is *accumulating across iterations*, which only works precisely because the array persists across the whole ForEach, not per-iteration.
- **Parallel ForEach + Append Variable = race condition risk**: appending to the same array variable from multiple parallel ForEach iterations is a known ADF limitation — under high parallelism, appends can occasionally be lost or ordering becomes non-deterministic, because there's no built-in locking on variable mutation. Production guidance: either run that specific ForEach as **Sequential**, or avoid accumulating shared state in parallel loops and instead collect results a different way (e.g., have each iteration write to its own file/row, then a subsequent Lookup reads them all back after the loop finishes).
- **Cannot directly Set/Append a variable from inside a Data Flow's own expression logic** — variable mutation is a pipeline-level control-flow concept; a Data Flow does its own internal transformations and only exposes results back to the pipeline via its own activity output, not by reaching out and mutating a pipeline variable mid-flight.
- **No decrement/remove for arrays**: Append Variable only adds; there's no built-in "Remove Variable" or "pop" activity — if you need to filter down an array you already built, you use a separate **Filter** activity (next section) against that variable's current value to produce a *new* filtered array (typically stored back into another variable via Set Variable), rather than mutating the original in place.
- **Interview angle**: "How do you collect results from a parallel ForEach without race conditions?" — the strong answer references exactly the tradeoff above: force Sequential if shared-variable accumulation is required, or redesign to avoid shared mutable state entirely (write-then-read-back pattern) if parallelism is important for performance — shows you understand both the limitation and the architectural alternatives, not just "variables exist."

---

## 7. Filter Activity

### 7.1 WHAT
**Filter** takes an input array and a per-item boolean condition, and returns a **new array** containing only the items for which the condition evaluated `true` — directly analogous to Python's `filter()`, JavaScript's `Array.prototype.filter()`, or a SQL `WHERE` clause applied in-memory to an already-retrieved array (commonly the output of a preceding Lookup).

### 7.2 WHY
Very often you Lookup a full control table/file but only want to act on a *subset* of it for this particular pipeline run — e.g., our `regions.csv` has 5 regions, but one has `load_type: skip`; you don't want to waste a ForEach iteration (and downstream Copy/Databricks cost) processing a region explicitly marked to be skipped. Filter lets you narrow the array **before** it reaches a ForEach, which is both a correctness win (don't process what shouldn't be processed) and a cost/performance win (fewer, more targeted iterations).

### 7.3 WHERE ELSE
The exact same operation as a `WHERE` clause in SQL, `.filter()` in every mainstream programming language's collections API, and `df.filter()`/`df.where()` in Spark/pandas DataFrame APIs — filtering a collection down to matching elements is one of the most universal operations in all of computing, and Filter in ADF is simply that operation exposed as a no-code control activity for pipeline-level arrays.

### 7.4 HOW — step by step in ADF Studio
1. Search "Filter" in Activities, drag onto canvas, rename `Filter_ActiveRegions`.
2. Select it → bottom pane → **Settings** tab:
   - **Items**: the source array, e.g. `@activity('Lookup_Regions').output.value`.
   - **Condition**: a boolean expression evaluated once per item, referencing the current item via `@item()` — e.g. `@not(equals(item().load_type, 'skip'))`.
3. Debug and inspect the **Output** tab — you'll see `{"value": [ {region 1}, {region 2}, {region 3}, {region 4} ], "ItemsCount": 5, "FilteredItemsCount": 4}` — note it reports **both** the original count and the filtered count, useful for a quick sanity-check log (e.g., feed `FilteredItemsCount` into a Web activity alert if it ever drops to 0, signaling every region got filtered out, likely a data quality problem upstream).
4. Wire `@activity('Filter_ActiveRegions').output.value` into a downstream ForEach's **Items** field instead of the raw Lookup output — now the ForEach only iterates the 4 non-skipped regions.

### 7.5 EDGE CASES & gotchas
- **Filter produces a *new* array; it does not mutate the input** — the original Lookup output is untouched; always reference the Filter activity's own output downstream, not the original Lookup, or you'll accidentally process the unfiltered set again.
- **Condition must be a per-item boolean, not an aggregate**: Filter can't express "keep this array only if it has more than 3 items" (that's an aggregate condition on the whole array, evaluated once) — it only expresses "keep each item if [per-item condition]." For aggregate/whole-array decisions, combine Filter's output count (`FilteredItemsCount`) with a subsequent If Condition instead.
- **No multi-condition UI beyond one expression** — for AND/OR combinations of multiple fields, you build the compound logic inside the single Condition expression box using `@and()`, `@or()`, `@not()`, e.g. `@and(not(equals(item().load_type,'skip')), equals(item().country,'USA'))`, rather than expecting separate condition rows.
- **Filter vs SQL-side filtering**: for SQL-sourced Lookups, it's almost always more efficient to filter in the Lookup's own **Query** (`SELECT * FROM regions WHERE load_type != 'skip'`) than to Lookup everything and Filter afterward — Filter is best reserved for sources that can't easily push down a WHERE clause themselves (flat files, APIs, or when the filter logic depends on a value only known at pipeline-parameter time rather than baked into a static query).
- **Interview angle**: "Where would you put filtering logic — in the source query, or in a Filter activity?" — the strong answer is exactly the point above: push filtering as close to the source as possible when the source supports it (cheaper, less data movement); reserve the Filter activity for cases where the source is filter-incapable (plain files) or the filter condition is dynamic/parameter-driven at the pipeline level.

---

## 📋 Module A3 Progress Tracker (End of Part 2)

| # | Subtopic | Status |
|---|---|---|
| 1 | Pipeline canvas & authoring | ✅ Done (Part 1) |
| 2 | Activity types overview (movement/transformation/control) | ✅ Done (Part 1) |
| 3 | Activity dependency conditions (Succeeded/Failed/Skipped/Completed) | ✅ Done (Part 1) |
| 4 | ForEach activity (sequential vs parallel, batch count) | ✅ Done (Part 1) |
| 5 | If Condition activity | ✅ Done (Part 1) |
| 6 | Switch activity | ✅ Done (Part 1) |
| 7 | Until activity | ✅ Done (Part 2) |
| 8 | Wait activity | ✅ Done (Part 2) |
| 9 | Execute Pipeline activity (invoking child pipelines) | ✅ Done (Part 2) |
| 10 | Lookup activity | ✅ Done (Part 2) |
| 11 | Get Metadata activity | ✅ Done (Part 2) |
| 12 | Set Variable / Append Variable | ✅ Done (Part 2) |
| 13 | Filter activity | ✅ Done (Part 2) |
| 14 | Web activity | ⬜ Remaining — Part 3 |
| 15 | Stored Procedure activity | ⬜ Remaining — Part 3 |
| 16 | Validation activity | ⬜ Remaining — Part 3 |
| 17 | Publishing pipelines | ⬜ Remaining — Part 3 |
| 18 | Pipeline JSON structure | ⬜ Remaining — Part 3 |

Mastery check (recap, 10–15 practice questions, practice-target artifact, readiness checklist) will be delivered at the end of Part 3, per the rules.

### ▶️ Continuation instruction — paste this back to me next

```
Continue Module A3, Part 3 of 3 (final part).
Already covered in Part 1: Pipeline canvas & authoring; Activity types overview;
Activity dependency conditions; ForEach; If Condition; Switch.
Already covered in Part 2: Until; Wait; Execute Pipeline; Lookup; Get Metadata;
Set Variable / Append Variable; Filter.
Remaining subtopics to cover in Part 3: Web activity; Stored Procedure activity;
Validation activity; Publishing pipelines; Pipeline JSON structure.
This is the final part — after covering these, deliver the full Module A3
mastery check: recap of all 18 subtopics, 10-15 unseen scenario-based practice
questions, the Practice Target mini-pipeline/artifact instructions
(30-35 control-flow pipeline exercises), and the "ready for next module" checklist.
```
