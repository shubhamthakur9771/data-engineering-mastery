# D5 · Part 3 — Pipeline Modes (Triggered vs Continuous) & Development vs Production Settings

## 1. Triggered vs Continuous Pipeline Mode

**WHAT**
- **Triggered**: The pipeline runs once, processes all currently-available
  new data across every table in the DAG, then **stops** (compute shuts
  down). You re-trigger it manually, via a Job schedule, or via a Workflow.
- **Continuous**: The pipeline keeps running indefinitely, continuously
  polling/streaming new data with low latency, and compute stays up.

**WHY**
- Triggered = cost-efficient for **batch or micro-batch** SLAs (e.g.
  "refresh every 15 minutes / hourly / nightly") — you pay only while
  actually processing.
- Continuous = necessary for **near-real-time / low-latency** SLAs (e.g.
  sub-minute freshness for operational dashboards or alerting) — but
  compute runs (and costs) 24/7.

**WHERE ELSE**: This maps directly to the batch-vs-streaming trade-off you
already know from ADF triggers — a **Scheduled/Tumbling Window trigger**
in ADF is the "triggered" analogy; an always-on **Event-based** listener
approximates "continuous," though ADF has no true continuous-compute
equivalent to Lakeflow's continuous mode.

**HOW — Free Edition**: Pipeline settings → **Pipeline mode**: choose
Triggered or Continuous when creating/editing the pipeline. Free Edition's
serverless compute technically supports both, but continuous mode will
consume your free-tier compute/DBU allowance much faster — **prefer
Triggered mode for learning/practice** to conserve quota, and only test
Continuous briefly to see the behavior.

**HOW — Local PySpark equivalent**:
- Triggered ≈ a `.trigger(availableNow=True)` Structured Streaming batch
  (processes everything available, then stops):
```python
query = (df.writeStream
          .trigger(availableNow=True)
          .format("delta")
          .option("checkpointLocation", cp)
          .start(path))
query.awaitTermination()
```
- Continuous ≈ default micro-batch streaming with a small
  `.trigger(processingTime="10 seconds")` (approximates low latency; true
  Spark "continuous processing mode" — `.trigger(continuous=...)` — exists
  but is experimental/limited-operator-support and is a *different* Spark
  feature than Lakeflow's "Continuous pipeline mode," don't conflate them
  on the exam).

**EDGE CASES**
1. **Triggered pipelines are NOT purely batch under the hood** — tables
   defined as streaming tables still use Structured Streaming
   micro-batches internally, but the pipeline uses `availableNow`-style
   semantics: process everything currently available, then stop. So
   "Triggered" is about **when the pipeline stops**, not whether individual
   tables use streaming logic.
2. **Materialized views ignore continuous/triggered nuance somewhat** —
   an MV is recomputed on each update regardless of mode; continuous mode
   mainly changes cadence for **streaming tables**.
3. **Cost trap (exam-relevant)**: A common wrong answer is "continuous mode
   is always better for freshness so just always use it" — the correct
   reasoning is cost vs latency trade-off; most production pipelines use
   **Triggered on a schedule** because most business SLAs (hourly/daily)
   don't need Continuous, and cost efficiency matters.
4. **Continuous pipelines require compute to always be running** — this
   interacts with autoscaling settings; you generally disable
   auto-termination/idle-shutdown for a continuous pipeline's cluster,
   since it's supposed to never go idle by design.

---

## 2. Development vs Production Pipeline Settings

**WHAT**
Every pipeline has a **mode toggle**: **Development** vs **Production**,
independent of Triggered/Continuous.

| Setting | Development | Production |
|---|---|---|
| Cluster reuse across updates | **Reused** (cluster stays warm between runs, faster iteration) | Cluster **terminated** after each update completes (cost control) |
| Retry on task failure | **No automatic retries** — errors surface immediately for debugging | **Automatic retries** with backoff on transient failures |
| Typical use | Actively writing/debugging pipeline code, running updates frequently while iterating | Scheduled/unattended runs in a Workflow/Job |

**WHY**
- While developing, you want **fast iteration** (warm cluster = no cold
  start between runs) and **immediate, unmasked failures** (auto-retry
  would hide a bug behind a retried, possibly-still-failing run, wasting
  debug time).
- In production, you want **resilience** (retry past a transient cloud
  blip / network hiccup) and **cost discipline** (don't pay for an idle
  cluster after the run finishes).

**WHERE ELSE**: Analogous to how you'd run an ADF pipeline manually via
"Debug" (fast iteration, immediate error surfacing, no retry policy
applied) vs. via a **Trigger** in production (retry policies on activities
apply, no interactive debug session held open).

**HOW — Free Edition**: Toggle is in Pipeline Settings → **Pipeline mode**
(this is a separate toggle from Triggered/Continuous — don't confuse the
two "mode" concepts; the exam distinguishes "pipeline trigger mode"
(Triggered/Continuous) from "pipeline development mode"
(Development/Production)). Free Edition supports both; for learning, use
**Development** while iterating on code so you're not waiting for a fresh
cluster every run, then flip to **Production** before scheduling it in a
Job, to mirror real practice.

**HOW — Local equivalent**: There's no direct local analog (this is a
managed-cluster-lifecycle feature) — treat this as theory-only, understood
conceptually: Development = keep your local SparkSession alive across
repeated cell runs in Jupyter (which is naturally how local notebooks work
anyway — no cold start between cells); Production = the discipline of
running your script as a **single, retry-wrapped batch job**
(`try/except` with a manual retry loop) rather than interactively.

**EDGE CASES**
1. **You should always flip to Production before scheduling** a pipeline
   in a Job for real operation — leaving Development mode on for a
   scheduled/unattended pipeline means failures won't retry and you pay for
   a warm cluster between scheduled runs unnecessarily.
2. **Development mode masking real prod bugs**: because Development mode
   surfaces errors immediately without retry, code that "works" in
   Development might behave differently under Production's retry logic if
   your transformation isn't **idempotent** — retried micro-batches must
   produce the same result on re-attempt (this is why Structured
   Streaming's checkpointing + exactly-once sink semantics matter — a
   classic Professional-exam edge case: "why must pipeline transformations
   avoid side effects" ties back to safe retries).
3. **This Dev/Prod toggle is unrelated to Unity Catalog dev/prod
   catalogs** — you can (and often should) *also* separate
   `dev_catalog.bronze...` vs `prod_catalog.bronze...` via pipeline target
   catalog/schema parameters for environment promotion, which is a
   *different* mechanism (see CI/CD note below) from this cluster-lifecycle
   toggle.

---

## 3. Environment Promotion (Dev → Prod catalogs) — related concept

**WHAT**: Beyond the Development/Production *mode* toggle, teams typically
parameterize the **target catalog/schema** per environment so the same
pipeline source code can run against `dev` or `prod` Unity Catalog catalogs
without code changes.

**HOW**: Use pipeline **configuration parameters** (key-value pairs set in
pipeline settings, read via `spark.conf.get("env")` inside the pipeline
code) to dynamically resolve the target catalog:
```python
env = spark.conf.get("pipeline.env", "dev")
target_catalog = f"{env}_catalog"
```
This is the Lakeflow equivalent of your ADF **global parameters +
linked-service parameterization** for promoting a pipeline from a dev
Data Factory to a prod Data Factory without editing activity-level
hardcoded values.

**EDGE CASES**
- Free Edition typically gives you a single workspace/catalog context — you
  can still simulate this by creating two schemas (`dev_bronze`,
  `prod_bronze`) instead of two full catalogs, since Free Edition may limit
  catalog creation; theoretically understand it as catalog-level in real
  paid workspaces.

---

### Progress tracker
- [x] Part 0 — Medallion Architecture
- [x] Part 1 — Concepts, Streaming Tables vs Materialized Views, syntax
- [x] Part 2 — Expectations & data quality
- [x] Part 3 — Pipeline modes, dev vs prod settings (this file)
- [ ] Part 4 — APPLY CHANGES INTO (CDC / SCD1 / SCD2)
- [ ] Part 5 — DAG, lineage, testing, monitoring, event log

**Continue with Part 4 next.**
