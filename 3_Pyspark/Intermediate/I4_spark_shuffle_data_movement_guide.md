# Spark Shuffle & Data Movement — Complete Beginner-to-Interview Guide

This guide assumes you're running **PySpark locally** (latest PySpark, Java 17/11, `pip install pyspark`). Every example is runnable in a local `SparkSession`, and you'll use `.explain()` and the **Spark UI** (`http://localhost:4040`) constantly — shuffle is something you *see*, not just read about.

---

## 0. Setup

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("ShuffleGuide") \
    .master("local[*]") \
    .config("spark.ui.enabled", "true") \
    .getOrCreate()

# open http://localhost:4040 while this app is running to inspect stages/shuffles

sales = spark.createDataFrame([
    ("Alice", "East", 100), ("Bob", "West", 200), ("Carl", "East", 150),
    ("Dave", "North", 300), ("Eve", "East", 120), ("Frank", "West", 90),
    ("Grace", "North", 400), ("Heidi", "East", 60),
], ["name", "region", "amount"])

regions = spark.createDataFrame([
    ("East", "Manager1"), ("West", "Manager2"), ("North", "Manager3"),
], ["region", "manager"])
```

---

## 1. What is a Shuffle?

A **shuffle** is Spark **physically moving data across the network between executors/partitions** so that records that need to be processed *together* end up on the *same* partition (and often the same executor).

Spark's execution model is partition-parallel: each task processes one partition independently, with no visibility into other partitions. But many operations — grouping, joining, deduplicating, sorting globally — require comparing rows that might currently live on *different* machines. The only way to bring them together is to **write data out, redistribute it across the cluster, and read it back in on the correct new partition**. That redistribution step is the shuffle.

**Mental model:** imagine 8 people each holding a stack of receipts scattered randomly. To total receipts *by region*, everyone must first sort their receipts into piles by region and physically hand each pile to the one person responsible for that region. That handing-over process — expensive, all-to-all, over a network — is exactly what a shuffle does.

Shuffle is expensive because it involves:
1. **Disk I/O** — intermediate shuffle data is written to local disk on the "map" (writing) side.
2. **Network I/O** — data is transferred across the cluster to the "reduce" (reading) side.
3. **Serialization/deserialization** — data must be serialized to write and deserialized to read.
4. **Extra stage boundary** — a shuffle always splits a job into separate **stages**; the next stage cannot start until the shuffle write of the previous stage completes for all partitions it depends on.

This is why interview answers to "why is my Spark job slow" almost always circle back to: **minimize shuffle, minimize the amount of data shuffled, and avoid skewed shuffles.**

---

## 2. Why Shuffle Occurs — The Root Cause

Shuffle happens **whenever an operation needs data with the same key (or global order) to be co-located on one partition**, but the current partitioning doesn't guarantee that.

Two categories of Spark transformations:
- **Narrow transformations** (`map`, `filter`, `select`, `withColumn`, `union`) — each output partition depends on only one input partition. No shuffle. Fast, pipeline-able.
- **Wide transformations** (`groupBy`, `join`, `distinct`, `repartition`, `orderBy`, `sortBy`, window functions with `partitionBy`) — each output partition may depend on **many/all** input partitions. Shuffle required.

```python
sales.filter(F.col("amount") > 100).select("name", "amount").explain()
# == Physical Plan == just Filter + Project, NO Exchange node -> no shuffle
```

```python
sales.groupBy("region").sum("amount").explain()
# == Physical Plan ==
# *(2) HashAggregate...
# +- Exchange hashpartitioning(region, 200)      <-- THIS is the shuffle
#    +- *(1) HashAggregate...  (partial/local pre-aggregation)
```

The `Exchange` node in `.explain()` output is the unambiguous signal: **"a shuffle happens here."**

---

## 3. `groupBy` Shuffle

```python
result = sales.groupBy("region").agg(F.sum("amount").alias("total"))
result.explain()
```

What actually happens under the hood (this is the classic interview explanation):
1. **Map-side partial aggregation**: each partition first does a **local** (partial) `sum` per region *before* shuffling — e.g., partition 1 might locally compute East=220 from its own rows. This drastically **reduces the amount of data shuffled** (only one partial-sum row per region per partition travels over the network, not every raw row).
2. **Shuffle (Exchange hashpartitioning)**: partial results are shuffled so that all partial sums for the same `region` land on the same reducer partition, hash-partitioned by `region`.
3. **Reduce-side final aggregation**: each reducer partition sums up the partial sums it received into the final total per region.

This map-side-partial-aggregate-then-shuffle strategy (similar to a "combiner" in MapReduce) is why `groupBy().sum()` is far cheaper than, say, `groupBy().collect_list()` — the latter **cannot** pre-aggregate on the map side (you can't partially collect a list without first shuffling every single row), so it shuffles the full raw data.

**Edge case:** `groupBy(...).agg(F.collect_list(...))` or `.agg(F.collect_set(...))` ship **all raw rows** across the network — no reduction happens pre-shuffle. This can blow up shuffle size and even cause OOM on the reduce side if one key has millions of rows.

---

## 4. Join Shuffle

Joins are the most common — and most expensive — source of shuffle. Two big strategies matter:

### 4.1 Shuffle (Sort-Merge) Join — the default for large tables
```python
sales.join(regions, on="region").explain()
```
```
== Physical Plan ==
*(5) Project [...]
+- *(5) SortMergeJoin [region], [region], Inner
   :- *(2) Sort [region ASC], false, 0
   :  +- Exchange hashpartitioning(region, 200)      <-- shuffle side 1
   :     +- *(1) Filter ...
   +- *(4) Sort [region ASC], false, 0
      +- Exchange hashpartitioning(region, 200)      <-- shuffle side 2
         +- *(3) Filter ...
```
**Both** tables get shuffled (hash-partitioned by the join key) so that matching keys land on the same partition, then each partition performs a local sort + merge. **Two shuffles** (one per side) for one join — this is why large-table-to-large-table joins are so costly.

### 4.2 Broadcast Hash Join — avoids shuffle entirely
If one side is small enough (default threshold: `spark.sql.autoBroadcastJoinThreshold` = 10 MB), Spark **broadcasts** the small table's full data to every executor instead of shuffling either table.
```python
from pyspark.sql.functions import broadcast
sales.join(broadcast(regions), on="region").explain()
```
```
== Physical Plan ==
*(1) Project [...]
+- *(1) BroadcastHashJoin [region], [region], Inner, BuildRight
   :- *(1) Filter ...              <-- large table: NOT shuffled, read as-is
   +- BroadcastExchange ...        <-- small table broadcast to all executors (not a shuffle)
```
**No `Exchange hashpartitioning` on the large side at all** — this is the single biggest, easiest shuffle-avoidance win in real pipelines. `regions` (a small dimension table) is a perfect broadcast-join candidate.

**Edge case:** Spark auto-selects broadcast join if the estimated table size is under the threshold — but if statistics are stale/missing (e.g., no `ANALYZE TABLE` run, or the table came from a complex transformation Spark can't size accurately), it may pick sort-merge join even for a genuinely small table. Force it manually with `broadcast()` when you know better.

**Edge case:** broadcasting a table that's actually too large causes **driver/executor OOM** — broadcast join is only safe when the small side comfortably fits in memory on every executor (rule of thumb: hundreds of MB, not GBs).

### 4.3 Join Key Skew
```python
skewed = spark.createDataFrame(
    [("East", i) for i in range(1_000_000)] + [("West", 1), ("North", 1)],
    ["region", "id"]
)
skewed.join(regions, on="region").explain()
```
One partition (East) receives 1,000,000 rows while others get 1 — see §10 for the full skew discussion.

---

## 5. `distinct()` Shuffle

```python
sales.select("region").distinct().explain()
```
`distinct()` is internally implemented as a `groupBy` on all columns with no aggregate function (conceptually `groupBy(all_columns).agg()`), so it **also** shuffles — with the same map-side partial dedup optimization as §3 (each partition can drop its own local duplicates before shuffling, reducing data volume, then a final shuffle merges and dedups across partitions).

**Edge case:** `dropDuplicates(["col"])` is exactly the same mechanism/cost as `distinct()` on that subset of columns — no special exemption from shuffle.

---

## 6. `repartition()` Shuffle (and `coalesce()` — the exception)

```python
sales.repartition(10).explain()
```
```
== Physical Plan ==
Exchange RoundRobinPartitioning(10)       <-- ALWAYS a full shuffle
```
`repartition(n)` **always shuffles** — it round-robins (or hash-partitions if you pass columns) data across brand-new partitions, guaranteeing a full data movement, even if you're just changing the partition *count* with no key logic.

```python
sales.repartition(5, "region").explain()
```
```
Exchange hashpartitioning(region, 5)     <-- shuffle, now keyed by region
```
Repartitioning **by column(s)** is extremely common right before a `groupBy`/`join`/window operation on that same column, so downstream operations don't need to shuffle again (co-partitioning).

**`coalesce(n)` — the shuffle-free alternative for reducing partitions:**
```python
sales.coalesce(2).explain()
# == Physical Plan ==
# Coalesce 2      <-- NO Exchange node, no shuffle!
```
`coalesce()` **merges existing partitions together** without a full shuffle (each new partition is built from a subset of existing ones, on the same executors where possible) — but it can **only reduce** the partition count, never increase it, and can lead to **uneven partition sizes** if the input partitions were already unbalanced (since it doesn't rebalance data, just groups partitions).

**Edge case:** calling `coalesce(n)` where `n` is *larger* than the current partition count silently does nothing (partition count won't increase) — use `repartition()` if you need more partitions.

**Edge case:** `coalesce()` right after a heavily-skewed wide operation just merges the skew into fewer partitions — it does not fix skew, it can make it worse by cramming already-imbalanced partitions together.

---

## 7. Shuffle Partitions — `spark.sql.shuffle.partitions`

This single config controls **how many partitions any shuffle produces** for DataFrame/SQL operations (`groupBy`, `join`, `distinct`, etc.) — **default is 200**, regardless of your data size or cluster size.

```python
spark.conf.get("spark.sql.shuffle.partitions")   # '200' by default
```

**Why 200 is usually wrong for local/small work:** on a laptop with, say, 8 cores and a 50 MB dataset, forcing every shuffle into 200 tiny partitions creates massive scheduling overhead — hundreds of tasks each processing a tiny sliver of data, dominated by task-startup cost rather than actual work.

```python
spark.conf.set("spark.sql.shuffle.partitions", 8)   # match to local[*] cores for small data
```

**Why 200 is usually wrong for genuinely big data too (in the other direction):** if you have 500 GB going through a shuffle and only 200 output partitions, each partition averages 2.5 GB — likely to spill to disk (§9) or even OOM a task.

**Rule of thumb (interview-safe answer):** size shuffle partitions so each partition ends up in the **~128 MB–200 MB** range post-shuffle: `shuffle_partitions ≈ total_shuffled_data_size / target_partition_size`. On Databricks, **Adaptive Query Execution (AQE)** now automates this (see §11) so manual tuning matters less than it used to, but it's still asked constantly in interviews as core theory.

**Edge case:** `spark.sql.shuffle.partitions` only affects **SQL/DataFrame** shuffles. It does *not* control the partition count of the raw RDD-level `repartition()`/`coalesce()` calls, nor does it affect the number of **input** partitions from a file read (that's controlled separately, e.g., by `spark.sql.files.maxPartitionBytes`).

---

## 8. Exchange & Data Movement — Reading the Physical Plan

Every shuffle boundary appears in `.explain()` as an `Exchange` operator, and every `Exchange` splits the physical plan into separate **stages** (visible in the Spark UI's "Stages" tab).

```python
sales.groupBy("region").sum("amount").join(regions, "region").explain()
```
Look for:
- `Exchange hashpartitioning(col, N)` — shuffle keyed by column(s), used before joins/groupBys.
- `Exchange RoundRobinPartitioning(N)` — shuffle used by plain `repartition(N)` with no columns.
- `Exchange SinglePartition` — everything funneled into **one** partition (e.g., `.orderBy()` with `limit()`, or `coalesce(1)` forced via a shuffle path, or aggregations with no grouping key like `df.agg(F.sum(...))` on the whole dataframe) — a common accidental bottleneck.
- `BroadcastExchange` — data sent to every executor, not a traditional shuffle (§4.2).

**In the Spark UI (`localhost:4040`):**
- **Stages tab** → each stage boundary = a shuffle. "Shuffle Read" and "Shuffle Write" columns show exact bytes moved — the most direct way to *see* shuffle cost.
- **SQL tab** → visual DAG with `Exchange` nodes highlighted; hovering shows rows/bytes.

---

## 9. Shuffle Read / Write and Spill

**Shuffle write** = each map task, before the shuffle boundary, writes its output to **local disk**, partitioned into buckets (one bucket per downstream reduce partition), typically as sorted/serialized files. This happens even in a "single machine" `local[*]` run — files just live in a local temp directory.

**Shuffle read** = each reduce task, at the start of the next stage, fetches the relevant bucket from every map task's shuffle write output (across the network in a real cluster; local reads in `local[*]`), then merges/aggregates them.

Both are visible per-stage in the Spark UI ("Shuffle Write Size", "Shuffle Read Size").

### Spill
**Spill** = when a task's in-memory buffer (used for sorting/aggregating shuffle data) exceeds its allotted execution memory, Spark **spills** the excess to local disk in sorted runs, then merges those runs later. This keeps the job from OOM-ing, at the cost of extra disk I/O.

```python
# Force a spill-prone scenario: tiny executor memory + one giant partition
spark.conf.set("spark.sql.shuffle.partitions", 1)   # forces ALL grouped data into 1 partition
big_result = sales.groupBy("region").agg(F.collect_list("name"))
big_result.explain()
```
Check the Spark UI's **Stage detail page** → task metrics: "Shuffle Spill (Memory)" and "Shuffle Spill (Disk)" columns. Non-zero values confirm spilling occurred.

**Edge case:** a small amount of spill is normal and not necessarily a problem — it's Spark's memory-safety valve working as designed. **Heavy, repeated spill** across most tasks is the real red flag, and usually means: too few shuffle partitions for the data volume (§7), executor memory too small, or skew concentrating too much data on one task (§10).

**Fix directions:** increase `spark.sql.shuffle.partitions`, increase executor memory (`spark.executor.memory`), or address skew directly.

---

## 10. Skew Concept

**Data skew** = when the values of a partition/join/group key are **not evenly distributed**, so one or a few partitions end up holding vastly more data (and thus vastly more work) than others.

```python
skewed = spark.createDataFrame(
    [("East", i) for i in range(2_000_000)] +           # 2M rows for "East"
    [("West", i) for i in range(100)] +                  # 100 rows for "West"
    [("North", i) for i in range(50)],                    # 50 rows for "North"
    ["region", "id"]
)
skewed.groupBy("region").count().show()
```
When this shuffles by `region`, the East partition's reduce task processes 2,000,000 rows while others finish almost instantly — the **whole job waits on that one straggler task**, even though total cluster resources are mostly idle. This is the classic **"one task running for 40 minutes while everything else finished in 10 seconds"** symptom, visible directly in the Spark UI as a huge outlier in the task duration distribution for one stage.

**Common skew scenarios:**
- A `NULL`-heavy join/group key (all `NULL`s hash to the same partition).
- A dominant category (e.g., 90% of transactions from one country in a `region` group).
- A popular foreign key in a join (e.g., one "default" or "unknown" customer_id used as a fallback across millions of rows).

**Diagnosing skew (interview-ready steps):**
1. Spark UI → Stages → look for one task with dramatically longer duration / larger shuffle read than its peers.
2. `df.groupBy("key").count().orderBy(F.desc("count")).show()` — directly inspect key cardinality distribution before running the expensive job.

**Mitigating skew:**
- **Salting**: append a random suffix to the skewed key, split the hot key into N sub-keys, aggregate at that finer level, then combine.
```python
salted = skewed.withColumn("salt", (F.rand() * 8).cast("int")) \
               .withColumn("region_salted", F.concat_ws("_", "region", "salt"))
partial = salted.groupBy("region_salted", "region").count()
final = partial.groupBy("region").agg(F.sum("count").alias("count"))
```
- **Broadcast join** instead of sort-merge join, if the skewed side can pair with a small table (§4.2) — sidesteps the shuffle-skew problem entirely for that join.
- **AQE skew join optimization** (Spark 3+/Databricks, on by default) — automatically detects and splits skewed partitions at runtime (§11).
- **Isolate and handle the hot key separately**: filter out the dominant key, process it with a different strategy (e.g., broadcast it or split it manually), then union results back.

---

## 11. Minimizing Unnecessary Shuffle — Practical Checklist

1. **Filter and select early** (predicate/column pushdown) — reduce row/column volume *before* any wide operation, so less data is shuffled in the first place.
```python
# Bad: shuffle everything, then filter
sales.groupBy("region").sum("amount").filter(F.col("sum(amount)") > 500)
# Better (often auto-optimized by Catalyst, but don't rely on it blindly):
sales.filter(F.col("amount") > 0).groupBy("region").sum("amount")
```
2. **Use `broadcast()` explicitly** for small dimension-table joins (§4.2) — the single highest-leverage shuffle elimination.
3. **Avoid repartitioning right before a shuffle-requiring operation on a *different* key** — you'd shuffle twice for no benefit. Repartition by the key you're about to `groupBy`/`join` on, not an unrelated one.
4. **Prefer `reduceByKey`-style pre-aggregation patterns** (which `groupBy().agg()` on DataFrames already does automatically, §3) over operations that ship raw rows, like `collect_list` on huge groups, unless truly necessary.
5. **Use `coalesce()` instead of `repartition()`** when only reducing partition count and don't need a full rebalance (§6).
6. **Cache/persist a DataFrame that's reused across multiple wide operations**, so you shuffle its upstream computation once, not on every action:
```python
cached = sales.groupBy("region").sum("amount").cache()
cached.count()          # materializes the cache (triggers the shuffle once)
cached.filter(...).show()
cached.orderBy(...).show()   # reuses cached shuffle output, no re-shuffle of upstream steps
```
7. **Bucket tables** (`df.write.bucketBy(n, "key").saveAsTable(...)`) when the same join key is used repeatedly across jobs — pre-shuffles data once at write time so future joins on that key can skip the shuffle (`sort-merge bucket join`), at the cost of needing exactly matching bucket counts/keys on both sides.
8. **Turn on / trust Adaptive Query Execution (AQE)** (default-on in modern Spark and always-on in Databricks) — it dynamically coalesces small shuffle partitions, converts sort-merge joins to broadcast joins when actual runtime stats show a table is small, and splits skewed partitions automatically. Still understand the manual techniques above — AQE helps but doesn't replace good query design.
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")               # default true in Spark 3.2+
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")      # auto skew handling
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")  # auto-merge tiny partitions
```

---

## 12. Quick Reference — All Operations & Their Shuffle Behavior

| Operation | Shuffles? | Notes |
|---|---|---|
| `filter`, `select`, `withColumn`, `map` | No | Narrow transformation |
| `union` | No | Narrow (partition-wise append) |
| `groupBy(...).agg(...)` | Yes | Map-side partial aggregation reduces data before shuffle (unless `collect_list`/`collect_set`) |
| `distinct()`, `dropDuplicates()` | Yes | Same mechanism as groupBy |
| Sort-Merge Join (default, large-large) | Yes (both sides) | Two `Exchange hashpartitioning` nodes |
| Broadcast Join | No shuffle (uses `BroadcastExchange`) | Only when one side is small enough |
| `repartition(n)` / `repartition(n, cols)` | Yes | Always full shuffle, even same partition count |
| `coalesce(n)` | No | Merges existing partitions; can't increase count; may worsen imbalance |
| `orderBy` / `sort` (global) | Yes | Requires range-partitioning shuffle for global order |
| Window functions (`partitionBy`) | Yes | Shuffles by partition key, same as groupBy |
| `.rdd.reduceByKey` (RDD API) | Yes | Similar map-side combine optimization as DataFrame groupBy |

---

## 13. Databricks-Specific Notes

### 13.1 Adaptive Query Execution (AQE) — on by default
On Databricks Runtime, AQE is **enabled by default** (unlike vanilla OSS Spark where you may need to check the version/config). It re-optimizes the physical plan *during* execution using actual runtime statistics rather than only static estimates:
- **Dynamically switches join strategy** — if a table that looked large at planning time turns out small after an upstream filter/shuffle, AQE can convert a Sort-Merge Join into a Broadcast Join mid-query.
- **Dynamically coalesces post-shuffle partitions** — merges many small shuffle partitions into fewer right-sized ones, removing the need to hand-tune `spark.sql.shuffle.partitions` as precisely.
- **Dynamically splits skewed partitions** — detects a disproportionately large shuffle partition and splits it into smaller sub-tasks automatically.
- **Condition:** requires a shuffle boundary to exist (AQE re-plans *between* stages) and `spark.sql.adaptive.enabled=true` (default on Databricks). Effects are visible as an "AQE" annotation in the query's Spark UI DAG, and the physical plan may show `AdaptiveSparkPlan isFinalPlan=true` after execution completes.
- **Edge case:** AQE optimizations apply **after** a stage's actual output stats are known — the very first stage's plan is still chosen using static estimates, so a bad initial guess (e.g., very stale table statistics) can still cause a poor first-stage decision before AQE corrects course downstream.

### 13.2 Delta Lake `OPTIMIZE` + `ZORDER` — reduces shuffle indirectly
`OPTIMIZE table ZORDER BY (col)` co-locates similar values of `col` physically within files. This doesn't eliminate shuffle in a join/groupBy directly, but it reduces the **data scanned** (via file-level data skipping) before the shuffle stage even starts, shrinking the volume that needs to be shuffled.
- **Condition:** table must be Delta format; `ZORDER` columns should be high-cardinality columns commonly used in filters/joins.
- **Edge case:** Z-ordering does not reduce shuffle *partitions* count or fix skew in the shuffle itself — it only helps if filters can skip files before the wide operation runs.

### 13.3 Liquid Clustering (newer Databricks Delta feature)
Successor to `ZORDER`/partitioning for Delta tables — clusters data by specified columns automatically and incrementally (no manual `OPTIMIZE ZORDER` scheduling needed). Same benefit category as 13.2: less data scanned pre-shuffle, not a shuffle-elimination mechanism by itself.
- **Condition:** enabled at table-creation time (`CLUSTER BY`) or via `ALTER TABLE ... CLUSTER BY`; requires a reasonably current Databricks Runtime.

### 13.4 Databricks cluster sizing & shuffle
On Databricks, the number of **shuffle partitions relative to total cores** in the cluster matters practically: too few shuffle partitions on a large autoscaling cluster leaves many executors idle during the shuffle stage. Databricks' **Auto-tuned shuffle partitions** (part of AQE's `coalescePartitions`) largely handles this automatically, but if you disable AQE or hardcode `spark.sql.shuffle.partitions` very low, you can accidentally under-utilize a large cluster during shuffle-heavy stages — check the Spark UI "Executors" tab for idle executors during a shuffle stage as the tell-tale sign.

### 13.5 Photon and shuffle
The Photon engine (native vectorized execution, discussed in the Window Functions guide too) accelerates the **compute** portions around a shuffle (serialization, sort, aggregation) but the fundamental network/disk cost of moving data between partitions is still governed by the same shuffle mechanics described above — Photon doesn't eliminate shuffle, it makes the CPU-bound parts of shuffle processing faster.

---

## 14. Practice Exercise

Using `sales` and `regions` from §0:
1. Write `sales.join(regions, "region")` and inspect `.explain()` — identify whether Spark chose Broadcast or Sort-Merge join, and why (check table size vs. `spark.sql.autoBroadcastJoinThreshold`).
2. Force the opposite strategy (if it picked broadcast, force sort-merge by setting the threshold to `-1`; if sort-merge, force broadcast with `broadcast()`), and compare the physical plans.
3. Create a skewed version of `sales` where "East" has 100x more rows than other regions, run a `groupBy("region").count()`, and find the skewed task in the Spark UI's Stage detail page by comparing task durations.
4. Try `spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")` and re-run a skewed join — compare the stage/task breakdown before and after.

This hands-on sequence — reading `.explain()`, watching the Spark UI, and deliberately causing then fixing skew — is exactly what most Data Engineer interviews probe for beyond definitions.
