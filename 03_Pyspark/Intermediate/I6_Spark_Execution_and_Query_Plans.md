# Topic I6: Spark Execution & Query Plans

**Goal:** Understand what actually happens between writing `df.filter(...).groupBy(...).show()` and Spark producing a result — the full journey from your code to a DAG of executed tasks.

**Environment covered:** Local `local[*]` PySpark + Databricks Free Edition, called out separately wherever behavior/tooling differs.

---

## 0. Setup — Shared Sample Data

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("I6_ExecutionPlans")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")   # small, so plans/stages are easy to read locally
    .getOrCreate()
)

orders = spark.createDataFrame(
    [
        (1, "IN", 250.0, "electronics"),
        (2, "US", 100.0, "grocery"),
        (3, "IN", 400.0, "electronics"),
        (4, "UK", 150.0, "grocery"),
        (5, "IN", 300.0, "furniture"),
        (6, "US", 50.0,  None),          # null category -> edge case
        (7, None, 200.0, "furniture"),   # null country -> edge case
    ],
    ["order_id", "country", "amount", "category"]
)

customers = spark.createDataFrame(
    [("IN", "India"), ("US", "USA"), ("UK", "United Kingdom")],
    ["country", "country_name"]
)
```

> **Databricks note:** In a notebook, `spark` already exists — don't re-create it. All plan-inspection tools below (`.explain()`, Spark UI) work the same way, but Databricks additionally gives you a graphical **Spark UI tab per cluster** and, in newer runtimes, an inline **query profile / DAG visualization** directly under each cell's output when you run a SQL or DataFrame command — no need to dig into a separate UI tab.

---

## 1. The Big Picture — From Code to Execution

Spark code goes through a **pipeline of transformations** before a single row of data actually moves:

```
Your DataFrame code (transformations)
        │  (lazy — nothing runs yet)
        ▼
  Unresolved Logical Plan   (Catalyst parses your code into a tree; column/table names not yet verified)
        │  resolve names, types, function references against the Catalog
        ▼
  Analyzed Logical Plan     (all references resolved; may still be inefficient/redundant)
        │  apply rule-based optimizations (predicate pushdown, constant folding, etc.)
        ▼
  Optimized Logical Plan    (logically equivalent, but leaner)
        │  choose physical strategies (which join algorithm, how to shuffle, etc.)
        ▼
  Physical Plan(s)          (one or more candidates; cost-based selection picks the best)
        │  ACTION called (e.g., .show(), .collect(), .write())
        ▼
  DAG of RDD operations → split into JOBS → STAGES → TASKS
        │
        ▼
  Actual distributed execution on executors/cores
```

**The single most important idea in this whole topic:** everything above the "ACTION called" line is **lazy** — it just builds up a plan (a tree of objects in the driver's memory). **Nothing touches your actual data until an action is called.**

---

## 2. Action-Triggered Execution (Laziness)

**Transformations** (`select`, `filter`, `withColumn`, `groupBy`, `join`, `orderBy`, ...) are **lazy** — they return a new DataFrame describing *what should happen*, without doing it.

**Actions** (`show()`, `collect()`, `count()`, `write.*`, `take()`, `toPandas()`, `first()`, `foreach()`) are what actually **trigger execution** of the accumulated plan.

```python
# Nothing executes here — just building a logical plan
filtered = orders.filter(F.col("country") == "IN")
grouped = filtered.groupBy("category").agg(F.sum("amount").alias("total"))

# THIS line is what triggers actual computation
grouped.show()
```

### Why laziness matters (and its edge cases)

| Behavior | Explanation |
|---|---|
| **Optimization across the whole chain** | Because nothing runs until an action, Catalyst can see your *entire* transformation chain at once and optimize globally (e.g., push a filter down before a join) rather than optimizing each line independently. |
| **Re-computation on repeated actions** | Calling two actions on the same lazy DataFrame **re-executes the whole plan from scratch** each time, unless you `.cache()`/`.persist()` in between. This is a very common beginner performance mistake. |
| **Errors can surface late** | A typo in a column name inside a `.select()` is caught early (at **analysis** time, before execution — see Section 5), but a runtime error like dividing by zero on actual data only surfaces when an **action** runs, not when you write the transformation line. |
| **`.printSchema()` does NOT trigger a job** | Schema is known after the analysis phase (metadata only) — no data is scanned. |
| **`.count()` on a Parquet source can sometimes skip reading actual row data**, using file/footer metadata instead — but this is an optimizer decision, not guaranteed for all sources (e.g., it does NOT apply to CSV without a stats file, or when filters are present that require reading data). |

```python
grouped.count()  # triggers execution #1
grouped.show()   # triggers execution #2 — full plan re-run, unless cached!

grouped.cache()
grouped.count()  # triggers execution, caches result
grouped.show()   # reuses cached result — no re-computation
```

---

## 3. Jobs, Stages, Tasks — The Execution Hierarchy

```
Application
  └── Job          (one per action call)
        └── Stage   (one per shuffle boundary within that job)
              └── Task  (one per partition within that stage)
```

### 3.1 Jobs
A **Job** is created **every time an action is called**. One `.show()` = (typically) one job. A script with 5 actions produces 5 separate jobs, each independently visible in the Spark UI's **Jobs** tab.

```python
orders.count()                 # Job 0
orders.filter(F.col("country") == "IN").show()   # Job 1
orders.write.mode("overwrite").parquet("/tmp/i6_orders")  # Job 2 (or more, if multiple write stages)
```

**Edge case:** Some single "action-looking" calls can internally trigger **multiple jobs**. For example, `df.write.partitionBy(...).parquet(...)` can spawn a job for the write plus additional jobs for things like dynamic partition discovery or adaptive re-planning (AQE). Don't assume 1 action == exactly 1 job — check the Spark UI to be sure.

### 3.2 Stages
Within a job, Spark breaks work into **stages**, and the boundary between stages is always a **shuffle** (data movement across the network/disk between executors) — anything that requires re-partitioning data by key, like `groupBy`, `join` (non-broadcast), `distinct`, `orderBy`, or `repartition()`.

```python
# This single action likely produces 2 stages:
# Stage 1: read + filter + partial aggregation (map-side)
# Stage 2: shuffle + final aggregation (reduce-side)
orders.filter(F.col("amount") > 100).groupBy("category").sum("amount").show()
```

Operations that do **not** need a shuffle (`select`, `filter`, `withColumn`, `union`, a **broadcast** join) stay within the **same stage** — Spark pipelines them together as one continuous chain of work per partition, which is exactly what **whole-stage code generation** (Section 12) optimizes.

**Edge case — narrow vs. wide transformations:** This is the underlying RDD-level concept that explains stage boundaries.
- **Narrow transformation**: each output partition depends on only one input partition (`map`, `filter`, `select`) — no shuffle, stays in the same stage.
- **Wide transformation**: each output partition can depend on *multiple* input partitions (`groupBy`, `join`, `repartition`, `distinct`) — requires a shuffle, creates a new stage.

### 3.3 Tasks
A **task** is the smallest unit of work — **one task per partition, per stage**. If a stage operates on a DataFrame with 8 partitions, that stage launches 8 tasks (each can run in parallel, limited by available cores/executor slots).

```python
print(orders.rdd.getNumPartitions())  # e.g., 8 -> 8 tasks in a narrow stage over this data
```

**Edge case — task count changes across stages within the same job:** Stage 1 might have 8 tasks (matching input partition count), while Stage 2 (post-shuffle) has 200 tasks by default (matching `spark.sql.shuffle.partitions`), unless AQE coalesces it down. Task count is **not constant** across a job — it resets at every stage/shuffle boundary based on that stage's partition count.

**Edge case — task retries:** A failed task (e.g., due to a transient executor issue) is automatically retried (`spark.task.maxFailures`, default 4) on a different executor before the whole job is marked as failed — this is part of Spark's fault tolerance, made possible because the DAG lineage lets Spark **recompute just that lost partition**, not the whole job.

> **Databricks note:** The Databricks **Spark UI** (and the inline "View" link under a cell's execution) lets you click through Job → Stage → Task with a visual DAG, execution timeline, and per-task metrics (shuffle read/write bytes, spill, GC time) — extremely useful for diagnosing skew (one task taking far longer than its siblings in the same stage).

---

## 4. The DAG (Directed Acyclic Graph) — In Depth

The **DAG** is the graph of RDD/stage dependencies Spark builds to know (a) what needs to be computed, (b) in what order, and (c) what can run in parallel vs. must wait.

- **Directed**: dependencies point one way — a stage depends on its input stages, never the reverse.
- **Acyclic**: no cycles — you can't have Stage A depend on Stage B which depends back on Stage A. This is what allows Spark to compute a valid execution order (a topological sort of stages).
- **Graph**: not necessarily linear — multiple stages can be independent of each other and run in parallel if the job's logic allows (e.g., two branches of a DataFrame that get joined later).

```python
# Two independent branches feeding into one join -> a genuine DAG shape, not a straight line
a = orders.filter(F.col("country") == "IN")
b = customers.filter(F.col("country") == "IN")
result = a.join(b, on="country")
result.explain()
```

**Why DAGs (vs. Spark's older RDD-lineage-only model) matter for fault tolerance:** Because Spark tracks the full lineage (which stage produced which partition, from which parent partitions), if an executor is lost mid-job, Spark can **recompute only the missing partitions** by replaying the relevant portion of the DAG — not the entire job from scratch.

**Edge case — DAG is rebuilt per job, not per application:** Every new action call goes through logical → optimized → physical planning again and constructs a fresh DAG for that job. Catalyst does **not** remember or reuse a previous job's optimization decisions across separate action calls (though cached/persisted **data** is reused if applicable — that's a data-caching optimization, not a plan-caching one).

> **Databricks note:** The **DAG Visualization** available per-job in the Spark UI (Jobs tab → click a job → "DAG Visualization") renders exactly this graph, with stage boxes and the operations inside each — the most direct way to *see* what's described in this section.

---

## 5. The Four Plan Stages (Logical → Analyzed → Optimized → Physical)

This is the heart of Catalyst's query planning pipeline. Let's trace one query through all four.

```python
q = orders.filter(F.col("amount") > 100).groupBy("category").agg(F.sum("amount").alias("total"))
q.explain(mode="extended")   # shows ALL four plans at once
```

### 5.1 (Unresolved →) Logical Plan
The very first internal representation: a tree mirroring your DataFrame API calls, built from the query's abstract syntax — but **column and table references aren't verified yet**. Column names could be wrong, types unknown; Spark hasn't checked the Catalog (schema/metastore) at all yet.

### 5.2 Analyzed Logical Plan
Catalyst's **Analyzer** resolves every unresolved reference against the **Catalog** — checking that `category` and `amount` actually exist on `orders`, resolving `F.sum("amount")` to a concrete aggregate function with a resolved return type, etc. If a column doesn't exist, **this is the exact stage where you'd get an `AnalysisException`** — critically, this happens **before** any data is touched, so a typo like `F.col("countrry")` fails fast without running a single task.

```python
try:
    orders.select("countrry").explain()   # typo
except Exception as e:
    print(type(e).__name__, str(e)[:200])
    # AnalysisException — raised at analysis time, not execution time
```

### 5.3 Optimized Logical Plan
Catalyst applies a large set of **rule-based optimizations** to the analyzed plan — still purely logical (describing *what* to compute, not *how*), but leaner and more efficient. Common rules:
- **Predicate pushdown**: move `filter()` conditions as close to the data source as possible (e.g., into the Parquet reader itself).
- **Column pruning**: drop unused columns early so they're never read/carried through the pipeline.
- **Constant folding**: pre-compute constant expressions (`1 + 1` → `2`) at plan time.
- **Boolean simplification**: simplify redundant conditions (`x AND true` → `x`).
- **Null propagation**: infer results of operations on known-null values without executing them.

### 5.4 Physical Plan(s)
The **Planner** converts the optimized logical plan into one or more **physical plans** — concrete execution strategies (e.g., *which* join algorithm: broadcast hash join vs. sort-merge join vs. shuffle hash join). A **cost-based optimizer** (using table/column statistics when available) picks the best candidate. This final physical plan is what actually gets converted into RDD operations, jobs, stages, and tasks.

```python
q.explain(mode="formatted")   # cleanest, most readable physical-plan-focused view
```

---

## 6. `explain()` and Explain Modes

```python
df_q = orders.join(customers, on="country", how="left").filter(F.col("amount") > 100)

df_q.explain()                    # default: physical plan only, compact
df_q.explain(True)                # legacy syntax: extended = True -> ALL four plans
df_q.explain(mode="simple")       # physical plan only (same as default)
df_q.explain(mode="extended")     # all 4 plans: parsed, analyzed, optimized, physical
df_q.explain(mode="codegen")      # shows the generated Java code for whole-stage codegen
df_q.explain(mode="cost")         # adds estimated statistics/cost info where available
df_q.explain(mode="formatted")    # physical plan, nicely indented + a numbered operator legend
```

### Reading a physical plan — what to look for
| Marker in plan | Meaning |
|---|---|
| `*(1)`, `*(2)` prefixes on operators | Indicates **whole-stage codegen** is active for that stage — the number groups operators fused into a single generated function. |
| `Exchange` | A **shuffle** boundary — this is exactly where a new stage begins. |
| `BroadcastHashJoin` vs `SortMergeJoin` vs `ShuffleHashJoin` | Which join strategy the planner chose — broadcast avoids a shuffle entirely for the (small) broadcast side. |
| `PushedFilters` | Filters pushed down into the data source scan (e.g., Parquet). |
| `PartitionFilters` | Filters used to prune entire partition **folders** on read (see Topic I3, Section 9). |
| `HashAggregate` (appears twice, typically) | The two-phase aggregation pattern: partial aggregation pre-shuffle, final aggregation post-shuffle. |

### Edge cases
| Edge case | Behavior |
|---|---|
| Calling `.explain()` **triggers planning but not execution** | You get the plan without running an actual job — safe to call on huge datasets without incurring compute cost. |
| `explain(mode="cost")` shows **`sizeInBytes`/row-count estimates** only when **stats are available** | On a plain DataFrame from an in-memory list, or an un-analyzed table, cost estimates may show as unavailable/default guesses; run `ANALYZE TABLE ... COMPUTE STATISTICS` on a real table (Databricks/Hive) to get accurate cost-based numbers. |
| Explain output differs for the **same logical query** run twice if AQE re-plans mid-execution | `explain()` before execution shows the **initial** physical plan; AQE (Section 5, and revisited below) can adaptively change parts of the plan (e.g., join strategy, shuffle partition count) once real runtime statistics are known — the *executed* plan can differ from what `.explain()` printed beforehand. Use `df.explain(mode="formatted")` **after** an action for the *final* AQE-adjusted plan in the Spark UI's SQL tab. |

> **Databricks note:** Beyond `.explain()`, the Databricks notebook's **SQL / Query tab** under a completed cell's execution shows a graphical, clickable version of the physical plan (including live AQE-adjusted metrics like actual rows processed per operator) — often easier to read than raw text `explain()` output for complex queries.

---

## 7. Catalyst Basics

**Catalyst** is Spark SQL's query optimizer — the engine responsible for the entire logical→analyzed→optimized→physical pipeline described in Section 5. It's built on Scala pattern-matching / functional tree-transformation techniques, applying a library of **rules** to a query's tree representation.

Key components:
- **Trees**: every plan (logical or physical) is represented as a tree of nodes (each node = one operator, e.g., `Filter`, `Project`, `Aggregate`, `Join`).
- **Rules**: functions that pattern-match on parts of the tree and rewrite them (e.g., the "push filter below join" rule).
- **Rule batches / the Optimizer**: rules are grouped and applied repeatedly (often to a fixed point — until no more changes occur, or a max iteration count is reached) across several passes.
- **Cost-Based Optimizer (CBO)**: an additional layer (opt-in via `spark.sql.cbo.enabled`) that uses actual **table/column statistics** (row counts, distinct counts, null counts, histograms) to choose between multiple valid physical plans — e.g., deciding join order for a multi-way join based on estimated result sizes, not just fixed heuristic rules.

**Why this matters practically:** Catalyst is *why* Spark SQL and the DataFrame API are usually faster than a hand-rolled RDD equivalent — RDDs have **no** optimizer; whatever operations you chain execute exactly as written, with no automatic pushdown/pruning/reordering.

```python
# Same logical result, but only the DataFrame version benefits from Catalyst optimization
orders.filter(F.col("amount") > 100).select("category", "amount")   # Catalyst-optimized

orders.rdd.filter(lambda row: row.amount > 100).map(lambda row: (row.category, row.amount))  # NOT optimized by Catalyst
```

**Edge case — UDFs are a Catalyst blind spot:** A Python UDF (`F.udf(...)`) is an **opaque black box** to Catalyst — it cannot push filters through it, cannot reorder around its true cost, and (for Python UDFs specifically) forces expensive JVM↔Python serialization per row. Prefer built-in `pyspark.sql.functions` or **Pandas UDFs** (vectorized, Arrow-based) over plain row-at-a-time Python UDFs whenever an equivalent exists.

---

## 8. Tungsten (Concept)

**Project Tungsten** is Spark's execution-engine-level initiative (distinct from Catalyst's query-planning-level work) focused on raw CPU and memory efficiency:

1. **Off-heap / binary memory management**: Spark represents rows in a compact binary format (`UnsafeRow`) instead of regular JVM objects, drastically reducing per-object memory overhead and garbage collection (GC) pressure — a major pain point in earlier Spark versions running on the JVM.
2. **Cache-aware computation**: algorithms and data layouts designed to exploit CPU cache lines and memory hierarchy, rather than treating memory access as uniform-cost.
3. **Whole-stage code generation**: covered next in Section 9 — Tungsten's most visible feature.

**Why beginners rarely interact with Tungsten directly:** It's an internal execution-engine layer — there's no `df.tungsten()` API call. You benefit from it automatically any time you use DataFrame/SQL/Dataset APIs (not raw RDDs of Python objects, which bypass Tungsten's binary row format).

**Edge case — Python UDFs partially bypass Tungsten's benefits:** Because a plain Python UDF requires converting Tungsten's compact binary rows back into full Python objects (serialize → deserialize across the JVM/Python boundary), you lose much of Tungsten's memory efficiency for that portion of the pipeline. Pandas UDFs mitigate this via **Apache Arrow**-based batch transfer, which is far more efficient than row-by-row Python UDF serialization, but still not quite as fast as a pure built-in-function pipeline that stays entirely within the JVM's Tungsten representation.

---

## 9. Whole-Stage Code Generation (Concept)

**Whole-stage code generation ("codegen")** is Tungsten's technique of **fusing multiple operators within a stage into a single generated Java function**, compiled at runtime — instead of the traditional "Volcano model" where each operator calls `next()` on its child operator one row at a time (with virtual function call overhead at every step).

```python
orders.filter(F.col("amount") > 100).select("category", "amount").explain(mode="codegen")
```

- Without codegen: `Filter.next() → calls child.next() → Project applies expression → returns row` — each operator boundary is a real function call, repeated per row, with JVM virtual dispatch overhead.
- With codegen: Spark generates **one Java function** that does filter + project inline, in a single tight loop over the partition's rows — dramatically reducing per-row overhead, closer to what hand-written optimized Java would look like.

**How to spot it in a plan:** operators prefixed with `*(N)` in `.explain()` output are part of codegen'd stage `N`. Operators **not** prefixed with `*` (e.g., `Exchange`, or certain unsupported operators) fall back to the traditional interpreted execution path for that portion.

**Edge case — not every operator supports codegen:** Some operators (certain complex UDFs, some outer join variants, certain Python-interop operations) cannot be fused into generated code and force a break in the codegen chain — visible as a plan segment without the `*(N)` prefix. This isn't an error, just a (usually minor) performance boundary.

**Edge case — extremely wide rows/expressions can hit JVM method-size limits:** Java methods have a **64KB bytecode limit**; a query with an enormous number of columns or deeply nested expressions can generate code that exceeds this, causing Spark to fall back to non-codegen interpreted execution for that stage (historically a real issue with very wide feature-engineering DataFrames; modern Spark versions handle this fallback gracefully rather than erroring).

> **Databricks note:** Databricks Runtime's **Photon** engine (a native, vectorized C++ execution engine available on many Databricks compute types) goes a step further than OSS Tungsten codegen — it replaces large portions of the execution engine with vectorized native code rather than generated-per-query JVM bytecode. When Photon is enabled, `.explain()` output shows plan nodes prefixed differently (often labeled as Photon-specific operators), and it typically outperforms standard Tungsten codegen further, especially for scan/filter/aggregate/join-heavy SQL workloads. Whether Photon is active depends on your cluster's runtime/edition — check the cluster configuration.

---

## 10. Stage Boundaries — Recap and Deeper Detail

Tying Sections 3–9 together: a **stage boundary** is created **exactly** at points where a **shuffle (`Exchange` in the physical plan)** is required — i.e., wherever a **wide transformation** occurs.

```python
q = (
    orders
    .filter(F.col("amount") > 100)        # narrow — same stage as scan
    .groupBy("category")                   # WIDE -> triggers a shuffle -> new stage begins here
    .agg(F.sum("amount").alias("total"))
    .orderBy("total")                      # WIDE -> another shuffle -> another new stage
)
q.explain(mode="formatted")
# Look for two "Exchange" operators -> this job has 3 stages total
```

### Operations that create stage boundaries (force a shuffle)
- `groupBy(...).agg(...)`
- `join(...)` — **unless** it's a broadcast join (small side fits in memory and gets sent whole to every executor, avoiding a shuffle entirely)
- `distinct()`
- `orderBy()` / `sort()` (global sort needs range partitioning across all data)
- `repartition()` (explicit shuffle by design)
- `.rdd`-level `reduceByKey`, `groupByKey`, etc. (RDD-level equivalents)

### Operations that do NOT create stage boundaries (stay narrow)
- `select`, `filter`, `withColumn`, `drop`, `withColumnRenamed`
- `union` (no data movement needed, partitions just get concatenated)
- `coalesce()` (explicitly designed to avoid a shuffle — see Topic I3)
- Broadcast joins

**Edge case — broadcast joins eliminate a stage boundary that would otherwise exist:** A normal large-large join creates a shuffle (new stage) on both sides. If one side is small enough (under `spark.sql.autoBroadcastJoinThreshold`, default 10MB) or explicitly hinted, Spark instead **broadcasts** the small side to every executor and performs the join **within the existing stage** — no `Exchange`, no new stage, much faster for this common pattern.

```python
from pyspark.sql.functions import broadcast
orders.join(broadcast(customers), on="country").explain()
# Look for "BroadcastHashJoin" and "BroadcastExchange" instead of "SortMergeJoin" + "Exchange"
```

**Edge case — AQE can change stage counts/boundaries at runtime:** Adaptive Query Execution (on by default in modern Spark and Databricks) can, mid-job, **convert a sort-merge join into a broadcast join** after seeing actual (not estimated) data sizes post-shuffle, or **coalesce** an overly fine-grained post-shuffle partition count down automatically. This means the *executed* stage graph in the Spark UI can differ from the *initial* plan shown by `.explain()` before the job ran.

---

## 11. Quick Reference / Cheat Sheet

```python
# --- Trigger vs no-trigger ---
df.filter(...)                 # transformation — lazy, no job
df.select(...)                 # transformation — lazy, no job
df.printSchema()               # metadata only — no job
df.show()                      # ACTION — triggers a job
df.collect()                   # ACTION — triggers a job, pulls all data to driver (careful with size!)
df.count()                     # ACTION — triggers a job (sometimes metadata-only for Parquet)
df.write.parquet(path)         # ACTION — triggers a job

# --- Inspecting plans ---
df.explain()                        # physical plan (default/simple)
df.explain(True)                    # all 4 plans (legacy bool syntax)
df.explain(mode="extended")         # all 4 plans
df.explain(mode="formatted")        # cleanest physical plan + operator legend
df.explain(mode="codegen")          # generated Java code
df.explain(mode="cost")             # adds size/row estimates if stats available

# --- Forcing / avoiding shuffles ---
from pyspark.sql.functions import broadcast
df1.join(broadcast(df2), "key")     # forces broadcast join -> avoids a shuffle stage
df.coalesce(n)                      # reduces partitions, NO shuffle
df.repartition(n)                   # WIDE -> forces a shuffle, new stage

# --- Config knobs relevant to this topic ---
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")   # default 10MB
spark.conf.get("spark.sql.adaptive.enabled")              # AQE on/off, default True (Spark 3.2+)
spark.conf.get("spark.sql.cbo.enabled")                   # cost-based optimizer, default False (OSS)
```

---

## 12. Common Pitfalls Summary (Interview-Style Recap)

1. **Confusing transformations and actions** — nothing executes until an action; calling `.explain()` doesn't run a job either.
2. **Re-running the same lazy chain via multiple actions without caching** — recomputes the entire DAG each time; use `.cache()`/`.persist()` deliberately.
3. **Assuming 1 action = 1 job, or 1 job = 1 stage** — both are false in general; a single action can spawn multiple jobs, and a job has as many stages as it has shuffle boundaries (`Exchange` operators), plus one.
4. **Not knowing where `AnalysisException` comes from** — it's raised at the **analyzed logical plan** step (fails fast, before any data is read), not the physical/execution step.
5. **Believing `.explain()` output is always what actually executes** — with AQE enabled, the runtime plan can adapt (e.g., switch join strategy, coalesce shuffle partitions) after the fact; check the Spark UI's *executed* plan for the ground truth.
6. **Treating Python (row-at-a-time) UDFs as "free"** — they're a Catalyst optimization blind spot and a Tungsten/codegen bypass; prefer built-ins or Pandas UDFs.
7. **Not recognizing wide vs. narrow transformations** — this single distinction is *the* reason stage boundaries exist; every `groupBy`/`join`(non-broadcast)/`distinct`/`orderBy`/`repartition` is a new stage.
8. **Assuming task count is fixed across a job** — it resets at every stage boundary based on that stage's own partition count (input partitions pre-shuffle vs. `shuffle.partitions`/AQE-coalesced count post-shuffle).

---

*End of Topic I6. Same exhaustive, edge-case-first format as I3 — let me know the next topic and I'll continue the sequence.*
