# PySpark: Caching & Persistence — Complete Beginner-to-Advanced Guide

For someone running **PySpark locally** (`local[*]` master, latest 3.x, Java 17/11). Every example is runnable as-is.

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel
import time

spark = SparkSession.builder.appName("CachingGuide").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
```

---

## 1. The core idea: Spark is lazy, and that's exactly why caching exists

Spark DataFrames/RDDs are **lazily evaluated**. Nothing actually runs until an **action** is called (`.show()`, `.count()`, `.collect()`, `.write(...)`, etc.). Every transformation (`.filter`, `.select`, `.join`, `.withColumn`...) just builds up a logical plan (a DAG).

**The critical consequence:** if you call two actions on the same DataFrame, Spark **recomputes the entire chain of transformations from the original data source twice** — by default, nothing is remembered between actions.

```python
df = spark.range(0, 5_000_000).withColumn("sq", F.col("id") ** 2)
df = df.filter(F.col("id") % 7 == 0)

t0 = time.time()
print(df.count())          # triggers full recompute #1
print(time.time() - t0)

t0 = time.time()
print(df.filter(F.col("id") > 1000).count())   # triggers full recompute #2, from scratch
print(time.time() - t0)
```

Both actions redo the `range` generation, the `withColumn`, and the `filter` from zero. Caching exists to stop this waste **when you know you'll reuse the same DataFrame multiple times**.

---

## 2. `cache()` — the simple case

`.cache()` is shorthand for `.persist(StorageLevel.MEMORY_AND_DISK)` for DataFrames (note: for the older RDD API, the default is `MEMORY_ONLY` — this default differs between RDD and DataFrame APIs, a common point of confusion).

```python
df_cached = df.cache()

t0 = time.time()
print(df_cached.count())        # ACTION 1: computes AND stores results in memory/disk
print("first action:", time.time() - t0)

t0 = time.time()
print(df_cached.filter(F.col("id") > 1000).count())  # ACTION 2: reads from cache, no recompute of df
print("second action:", time.time() - t0)
```

The second action is dramatically faster because Spark reused the already-computed, cached rows of `df` instead of regenerating them from `range()` again.

### 2.1 `cache()` returns the SAME DataFrame (it's not a new copy)

```python
df2 = df.cache()
print(df2 is df)   # True in practice — cache() mutates in place and returns self
```
Because of this, a very common beginner bug is:
```python
df.cache()          # marked for caching...
df.count()          # ...but result thrown away because you didn't keep a reference doing anything different
df.filter(...).show()   # still benefits, because 'df' itself was cached, not a new variable
```
This actually still works because `cache()` mutates the DataFrame's execution plan node in place — but the **safer, clearer habit** is always assigning it back explicitly (`df = df.cache()`) so it's obvious to future readers that this DataFrame is intentionally cached.

---

## 3. Cache materialization — caching is ALSO lazy until an action runs

**This is the #1 beginner misconception.** Calling `.cache()` or `.persist()` does **not** immediately compute and store anything. It just marks the DataFrame as "cache me the next time you compute me." The actual storing (materialization) happens on the **next action**.

```python
df3 = spark.range(0, 1000).withColumn("x", F.col("id") * 2)
df3 = df3.cache()

# At this point: NOTHING is cached yet. No computation has happened.
df3.count()   # NOW it computes AND stores in cache (this first action is often SLOWER, due to caching overhead)
df3.count()   # THIS call is the fast one, reading straight from cache
```

**Best practice:** immediately follow a `.cache()`/`.persist()` call with a cheap action like `.count()` to force materialization at a predictable point in your code, rather than letting the first "real" downstream action pay that cost unexpectedly. This is especially important in production pipelines where you want caching cost isolated and measurable, not hidden inside a business-logic step.

```python
df3 = df3.cache()
df3.count()   # explicit materialization step — a common production pattern
```

---

## 4. `persist()` and `StorageLevel` — controlling WHERE and HOW data is cached

`persist(storageLevel)` is the general form; `cache()` is just `persist(StorageLevel.MEMORY_AND_DISK)`. `StorageLevel` controls: memory vs disk, serialized vs deserialized, and replication.

```python
from pyspark import StorageLevel

df.persist(StorageLevel.MEMORY_ONLY)
df.persist(StorageLevel.MEMORY_AND_DISK)
df.persist(StorageLevel.DISK_ONLY)
df.persist(StorageLevel.MEMORY_ONLY_2)      # replicated 2x across nodes (fault tolerance)
df.persist(StorageLevel.MEMORY_AND_DISK_2)
df.persist(StorageLevel.OFF_HEAP)           # requires off-heap memory configured
```

### 4.1 The storage levels explained

| StorageLevel | Where it lives | Behavior when it doesn't fit | Use when |
|---|---|---|---|
| `MEMORY_ONLY` | RAM, deserialized objects | Partitions that don't fit are **recomputed on demand each time**, NOT spilled to disk | Small-to-medium data that comfortably fits in cluster RAM; you want max speed and can tolerate recompute risk |
| `MEMORY_AND_DISK` (⭐ default of `.cache()`) | RAM first, spills excess to local disk | Falls back to disk instead of recomputing | The safe general-purpose default — good balance for most workloads |
| `DISK_ONLY` | Local disk only, never RAM | N/A — always on disk | Data too large for RAM, but you still want to avoid recomputation (recompute is more expensive than disk I/O, e.g. very expensive joins/UDFs) |
| `MEMORY_ONLY_SER` / `MEMORY_AND_DISK_SER` | RAM as serialized bytes (Dataset API mostly; for DataFrames, serialization is often already columnar/Tungsten-optimized) | Serialized form = more CPU to deserialize, but ~2-4x less memory footprint | Memory-constrained clusters where you'd rather pay CPU than run out of RAM |
| `OFF_HEAP` | Off-JVM-heap memory | Avoids GC pressure | Very large in-memory workloads sensitive to Java garbage collection pauses (requires `spark.memory.offHeap.enabled=true` and a size set) |
| `_2` suffix (e.g. `MEMORY_ONLY_2`) | Same as base, but data is replicated on 2 nodes | | High fault-tolerance need — if one executor dies, the other replica avoids recompute entirely |

> **Beginner-friendly rule of thumb:** just use `.cache()` (= `MEMORY_AND_DISK`) unless you have a specific, measured reason to choose something else. Most people over-engineer `StorageLevel` prematurely.

### 4.2 Important: calling `.persist()` twice with different levels

```python
df.persist(StorageLevel.MEMORY_ONLY)
df.persist(StorageLevel.DISK_ONLY)   # in older Spark this silently did nothing / raised a warning
```
Once a DataFrame is persisted with one `StorageLevel`, calling `.persist()` again with a **different** level on the *same* DataFrame instance either has no effect or logs a warning (behavior varies slightly by version) — Spark does not swap the storage level of already-cached data. To change strategy, `unpersist()` first, then `persist()` again with the new level.

---

## 5. `unpersist()` — releasing cached data

Caching consumes memory/disk that other jobs/stages might need. Spark automatically evicts cached data under memory pressure using an **LRU (Least Recently Used)** policy — but relying on that alone in long-running jobs (notebooks, streaming, iterative ML) is risky. Explicitly `unpersist()` when you're done.

```python
df_cached = df.cache()
df_cached.count()

# ... use df_cached multiple times ...

df_cached.unpersist()          # asynchronous by default — returns immediately
df_cached.unpersist(blocking=True)  # waits until the cache is actually cleared before continuing
```

### 5.1 Edge cases

- `unpersist()` on a DataFrame that was **never actually cached/materialized** (i.e., you called `.cache()` but no action ran yet) is a harmless no-op.
- Unpersisting does **not** delete the DataFrame or its lineage — you can still use `df_cached` afterward, it will just recompute from scratch again (back to normal lazy behavior).
- In notebooks (Databricks, Jupyter), it's very easy to accumulate many cached DataFrames across cells over a long session and slowly exhaust executor memory. Periodically run `spark.catalog.clearCache()` to unpersist **everything** cached in the current SparkSession, or check what's cached with `spark.catalog.isCached("table_name")` / the **Spark UI → Storage tab**, which shows every cached RDD/DataFrame, its storage level, size in memory, size on disk, and fraction cached.

---

## 6. Cache lifecycle — the full picture

```
.cache() / .persist(level)
        │  (just marks the plan node — NOTHING happens yet, this call is instant)
        ▼
first ACTION runs (.count(), .collect(), .write(), etc.)
        │  Spark computes the DataFrame AND stores each partition's result
        │  according to the StorageLevel (memory / disk / both)
        ▼
subsequent ACTIONS on this DataFrame (or any DataFrame derived from it)
        │  read directly from the stored partitions — no recomputation
        │  from the original source
        ▼
(memory pressure OR explicit .unpersist())
        │  partitions evicted (LRU) or manually released
        ▼
DataFrame reverts to normal lazy behavior — next action recomputes from source again
```

**Key nuance:** caching is tied to the **specific DataFrame object / query plan**, not the underlying table name or file path. If you create a *new* DataFrame from the same source (even with an identical filter), it is a **different plan node** and will NOT automatically use the old cached one unless Spark's plan-matching happens to line up exactly (it usually doesn't across separately-constructed DataFrames). Reuse the *same Python variable*, don't reconstruct the query.

```python
df_a = spark.read.parquet("data/").filter(F.col("x") > 0).cache()
df_a.count()

df_b = spark.read.parquet("data/").filter(F.col("x") > 0)   # looks identical, but NOT cached
df_b.count()   # this recomputes from disk — does NOT benefit from df_a's cache
```

---

## 7. When caching HELPS (with worked examples)

### 7.1 The same DataFrame is used in multiple downstream actions

```python
base = spark.read.parquet("large_dataset/").filter(F.col("status") == "active").cache()
base.count()   # materialize once

active_by_region = base.groupBy("region").count()
active_by_region.show()

active_high_value = base.filter(F.col("value") > 10000)
active_high_value.write.parquet("output/high_value/")
```
Without caching, `large_dataset/` would be re-read and re-filtered from disk for **both** the groupBy and the write — expensive if it's a large file or involves an upstream join/shuffle.

### 7.2 Iterative algorithms (ML training loops, graph algorithms)

Any algorithm that loops over the same DataFrame many times (e.g., gradient descent iterations, PageRank-style graph traversal, k-means) benefits enormously from caching, because without it, each iteration would trigger a full recompute of everything before it in the lineage — costs compound linearly with iteration count.

```python
points = spark.read.csv("points.csv", header=True, inferSchema=True).cache()
points.count()  # materialize

for i in range(10):
    # some iterative computation reusing 'points' each time
    stats = points.groupBy("cluster").agg(F.avg("x"), F.avg("y"))
    stats.show()
```

### 7.3 After an expensive shuffle/join you'll reuse

```python
joined = big_df.join(other_df, "key").cache()   # join = shuffle = expensive
joined.count()

result_a = joined.filter(F.col("type") == "A").count()
result_b = joined.filter(F.col("type") == "B").count()
```
Caching right after a costly join/shuffle avoids re-doing that shuffle for every downstream branch.

### 7.4 Notebook/interactive exploration

When exploring data cell-by-cell in a notebook, caching an intermediate DataFrame you'll query repeatedly (`display()`, `.show()`, quick aggregations) makes the interactive loop much snappier, since you're not waiting on a full recompute every single cell run.

---

## 8. When caching HURTS (with worked examples)

### 8.1 Caching something used only ONCE

```python
df = spark.read.parquet("data/").cache()   # unnecessary!
df.write.parquet("output/")                 # only one action ever runs on df
```
Here caching adds pure overhead (memory pressure + the cost of the materialization pass) with **zero reuse benefit**. Caching only pays off when the SAME data is read **more than once**. This is the single most common "over-caching" mistake.

### 8.2 Caching data that's too large for available memory (with `MEMORY_ONLY`)

```python
huge_df = spark.read.parquet("500gb_dataset/").persist(StorageLevel.MEMORY_ONLY)
huge_df.count()
```
If cluster memory can't hold it all, `MEMORY_ONLY` **silently drops** the partitions that don't fit (they're just not cached) and **recomputes them from scratch on every subsequent access** — so you pay the caching bookkeeping overhead AND still get repeated recomputation for the overflow partitions. Either use `MEMORY_AND_DISK` (spills instead of dropping) or don't cache data larger than a healthy fraction of available executor memory in the first place.

### 8.3 Caching early in a long chain, then adding more filters/transformations afterward without re-caching the point that actually matters

```python
df = spark.read.parquet("data/").cache()   # cached BEFORE the expensive part
df.count()
result = df.filter(F.col("x") > 0).join(other, "key").groupBy("y").agg(F.sum("z"))
result.write.parquet("out/")   # only one action — the join/groupBy still happens fresh every time if reused
```
Caching too early (before the expensive operations) provides little benefit if the expensive part (the join, the aggregation) is downstream and only computed once anyway. **Cache close to the point of reuse**, not necessarily at the very start of the pipeline.

### 8.4 Memory pressure causing eviction thrashing

If you cache multiple large DataFrames simultaneously and total demand exceeds available cache memory, Spark's LRU eviction can start **evicting and recomputing partitions repeatedly** as different DataFrames compete for space — sometimes ending up **slower** than not caching at all, because you pay both computation cost AND caching bookkeeping cost. Symptom to watch for in the Spark UI: high "Storage" tab churn, or unexpectedly slow jobs despite caching being "on." Fix: cache fewer things, or reduce the size of what's cached (select only needed columns before caching, filter earlier, use `DISK_ONLY`/`SER` variants, or increase executor memory).

### 8.5 Caching skewed / rarely-reused branches "just in case"

A common anti-pattern: sprinkling `.cache()` defensively on every intermediate DataFrame "in case it's reused later," without verifying it actually is. This bloats memory usage for no benefit and can slow down the *first* action on each of those DataFrames (materialization overhead) with no offsetting savings.

---

## 9. Selecting only what you need BEFORE caching

Caching stores exactly the DataFrame as it exists at that point in the plan — including every column. If you only need 3 of 50 columns downstream, cache after `.select()`-ing them down, not before:

```python
# Wasteful: caches all 50 columns even though only 3 are ever used again
df_wasteful = spark.read.parquet("wide_table/").cache()

# Efficient: narrows the data footprint before storing it
df_efficient = spark.read.parquet("wide_table/").select("id", "name", "value").cache()
```
This directly reduces memory pressure and disk-spill size, often the single highest-leverage caching optimization in wide tables.

---

## 10. Checking what's cached — inspection tools

```python
# Is this specific temp view / table cached?
spark.catalog.isCached("my_table")   # only works for named tables/views, not arbitrary DataFrames

# Clear EVERYTHING cached in this SparkSession
spark.catalog.clearCache()

# Programmatically check a DataFrame's storage level
print(df_cached.storageLevel)
# StorageLevel(True, True, False, True, 1)  -> (useDisk, useMemory, useOffHeap, deserialized, replication)

print(df_cached.is_cached)   # True/False (attribute, not a method, on the DataFrame)
```

For deep visibility (size in memory, size on disk, % cached, number of partitions cached), use the **Spark UI**: `http://localhost:4040` while your local job is running → **Storage** tab. This is the most reliable way to actually verify caching is doing what you expect, rather than guessing from timing alone.

---

## 11. `cache`/`persist` vs `checkpoint` (a related but different tool)

Worth knowing the boundary: caching keeps data **and its lineage (DAG)** — if a cached partition is lost (executor failure), Spark recomputes it from the lineage. `.checkpoint()` (via `spark.sparkContext.setCheckpointDir(...)` then `df.checkpoint()`) **truncates the lineage entirely** by writing data to reliable storage (like HDFS/S3/DBFS) — useful for extremely long/iterative DAGs where the lineage graph itself becomes a performance/memory problem (common in graph algorithms with hundreds of iterations). Checkpointing is heavier (always writes to disk/reliable storage, is itself an action) and is a different tool for a different problem than day-to-day `cache()`/`persist()`.

---

## 12. Consolidated "gotchas" table (quick revision)

| Situation | Common mistake | Correct behavior / fix |
|---|---|---|
| Calling `.cache()` | Assuming data is cached immediately | Nothing happens until the next action — follow with a `.count()` to force materialization |
| Reusing "the same" data | Reconstructing the DataFrame from source again elsewhere | New DataFrame object = new plan = cache NOT reused; reuse the same variable |
| Only one action ever runs | Caching anyway "just in case" | No benefit, pure overhead — only cache data reused 2+ times |
| Data larger than memory + `MEMORY_ONLY` | Assuming Spark spills to disk automatically | `MEMORY_ONLY` drops overflow partitions and recomputes them every time; use `MEMORY_AND_DISK` |
| `df.persist(LEVEL_A)` then later `df.persist(LEVEL_B)` | Expecting the level to change | No effect on already-persisted data; `unpersist()` first |
| Long notebook session | Never calling `unpersist()`/`clearCache()` | Memory slowly fills up with stale cached DataFrames; clean up explicitly |
| Wide tables | Caching all columns when only a few are reused | `.select()` down to needed columns before `.cache()` |
| Caching everywhere defensively | "Might as well cache it" mindset | Verify actual reuse (2+ actions on the same object) before caching; otherwise it can make things slower via memory pressure/eviction churn |
| Confusing RDD vs DataFrame defaults | Assuming `.cache()` is always `MEMORY_ONLY` | DataFrame `.cache()` = `MEMORY_AND_DISK`; RDD `.cache()` = `MEMORY_ONLY` |
| Iterative algorithms without caching or checkpointing | Lineage grows every iteration, eventually causing stack/plan-size issues | Cache each iteration's result and periodically `checkpoint()` to truncate lineage on very long loops |

---

## 13. A simple decision checklist before adding `.cache()`

Ask these in order — if you can't answer "yes" to #1, don't cache:

1. **Will this exact DataFrame be used in 2 or more actions/branches?** If no → don't cache.
2. **Is the upstream computation (read, join, shuffle, UDF) expensive enough that recomputing it is actually slow?** If it's trivially cheap to recompute, caching may not be worth the memory cost even with reuse.
3. **Does it fit comfortably in available memory (or is `MEMORY_AND_DISK`/`DISK_ONLY` an acceptable fallback)?** If it's much larger than available memory, consider narrowing columns/rows first, or using `DISK_ONLY`.
4. **Have I trimmed it to only the columns/rows I actually need before caching?**
5. **Will I `unpersist()` it once I'm done, especially in a long-running session?**

---

## 14. Suggested practice exercise

On your local Spark:
1. Read a moderately large CSV/Parquet file, do a `groupBy` + `join` to make an expensive intermediate DataFrame.
2. Run two different downstream aggregations on it **without** caching, and time both with `time.time()`.
3. Now `.cache()` the intermediate DataFrame, force materialization with `.count()`, and re-run the same two aggregations — compare timings.
4. Open `http://localhost:4040` → **Storage** tab while the cached job is running to see the partition count, size in memory, and storage level reflected live.
5. Call `.unpersist(blocking=True)` and confirm in the Storage tab that it disappears.

This exercise makes the "helps vs hurts" trade-off concrete rather than theoretical.
