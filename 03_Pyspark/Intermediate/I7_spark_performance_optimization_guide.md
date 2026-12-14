# Spark Performance Optimization — Complete Beginner-to-Interview Guide

This guide assumes you're running **PySpark locally** (latest PySpark, Java 17/11, `pip install pyspark`). This topic builds directly on the **Window Functions** and **Shuffle & Data Movement** guides — read those first if you haven't, since optimization is mostly "apply what you know about shuffle, wisely." Use `.explain()` and the Spark UI (`http://localhost:4040`) throughout — optimization claims should always be **verified in the physical plan**, not assumed.

---

## 0. Setup

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("PerfOptGuide") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

orders = spark.createDataFrame([
    (1, "Alice", "East",  250, "2023-01-05"),
    (2, "Bob",   "West",  400, "2023-01-06"),
    (3, "Carl",  "East",  100, "2023-02-01"),
    (4, "Dave",  "North", 700, "2023-02-15"),
    (5, "Eve",   "East",  300, "2023-03-01"),
], ["order_id", "customer", "region", "amount", "order_date"]) \
    .withColumn("order_date", F.to_date("order_date"))

regions = spark.createDataFrame([
    ("East", "Manager1"), ("West", "Manager2"), ("North", "Manager3"),
], ["region", "manager"])
```

---

## 1. Broadcast Joins

**Concept:** if one side of a join is small enough to fit comfortably in memory on every executor, Spark can send (broadcast) a full copy of it to every executor instead of shuffling both sides across the network. This eliminates the two expensive `Exchange hashpartitioning` shuffles of a sort-merge join (see the Shuffle guide, §4) and turns the join into a local, shuffle-free hash-lookup per partition.

```python
from pyspark.sql.functions import broadcast

orders.join(broadcast(regions), on="region").explain()
```
```
== Physical Plan ==
*(1) Project [...]
+- *(1) BroadcastHashJoin [region], [region], Inner, BuildRight
   :- *(1) Filter isnotnull(region)      <-- large table read directly, no shuffle
   +- BroadcastExchange ...              <-- small table sent to every executor
```

**Auto-broadcast:** Spark auto-selects broadcast join if the smaller table's estimated size is under `spark.sql.autoBroadcastJoinThreshold` (default **10 MB**).
```python
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")   # '10485760' (10MB) by default
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)  # raise to 50MB
```

**Production-level guidance:**
- Explicitly wrap known-small dimension tables with `broadcast()` rather than relying on auto-detection — statistics can be stale or unavailable (e.g., after complex transformations, joins, or reading from sources without size stats), causing Spark to miss an obvious broadcast opportunity.
- **Disable auto-broadcast entirely for a query** to test/debug join strategy: `spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)`.

**Edge cases:**
- **Broadcasting a table that's too large** → driver/executor **OOM**. Rule of thumb: hundreds of MB is generally the practical ceiling, not GBs — even though the config technically allows any size threshold.
- **Broadcasting inside an outer join** on the "outer preserved" side can silently change correctness in older Spark versions in rare corner cases — always verify results, not just performance, after forcing a broadcast on a non-inner join.
- **Skewed key + broadcast join**: broadcasting doesn't fix skew on the *large* side — if the large table itself is skewed on the join key (e.g., 90% of rows are one customer_id), you still get a straggler task even with a broadcast join, because the large side is still scanned/processed row-by-row per partition.

---

## 2. Predicate Pushdown

**Concept:** filter conditions (`WHERE`/`.filter()`) are pushed down as close to the **data source** as possible, so the source itself skips reading rows that don't match, rather than Spark reading everything into memory and filtering afterward.

```python
orders.write.parquet("/tmp/orders_parquet")
df = spark.read.parquet("/tmp/orders_parquet")
df.filter(F.col("region") == "East").explain()
```
```
== Physical Plan ==
*(1) Filter (isnotnull(region) AND (region = East))
+- *(1) ColumnarToRow
   +- FileScan parquet [...] PushedFilters: [IsNotNull(region), EqualTo(region,East)]
```
`PushedFilters` in the scan node confirms the filter was pushed into the Parquet reader itself — Parquet's columnar format lets the reader skip entire **row groups** whose min/max statistics prove no row can match, without decompressing them at all.

**Works well with:** Parquet, ORC, Delta Lake, and most JDBC sources (pushed down as a `WHERE` clause in the generated SQL sent to the database).
**Works poorly/not at all with:** plain CSV/JSON/text files — no columnar stats to skip on, so Spark still reads and parses every row before filtering (though it will still avoid materializing filtered-out rows further downstream).

**Edge case — filter placed too late in the chain:**
```python
# Semantically identical results, but write your code with early filters as a habit:
orders.join(regions, "region").filter(F.col("region") == "East")   # Catalyst *usually* reorders this automatically
orders.filter(F.col("region") == "East").join(regions, "region")   # but don't rely on the optimizer blindly — verify with .explain()
```
Catalyst's optimizer (**predicate pushdown through joins**, part of its rule-based optimization) will often reorder filters automatically before a join when safe to do so — but complex UDFs, non-deterministic functions, or certain join types can block this reordering. **Always check `.explain()` rather than assuming the optimizer rewrote your query the way you expect.**

**Edge case — UDFs block pushdown:** a Python UDF is a black box to Catalyst; filters expressed via UDFs cannot be pushed into the file scan (`PushedFilters: []`), even if logically they could be. Prefer built-in `F.col()`-based expressions over UDFs for filter conditions whenever possible.

---

## 3. Column Pruning

**Concept:** Spark reads only the **columns actually referenced** downstream, not the whole row — crucial for columnar formats like Parquet/ORC where each column is stored separately on disk.

```python
df.select("customer", "amount").filter(F.col("amount") > 200).explain()
```
```
== Physical Plan ==
*(1) Project [customer, amount]
+- *(1) Filter (isnotnull(amount) AND (amount > 200))
   +- *(1) ColumnarToRow
      +- FileScan parquet [customer,amount,region] Batched: true, ...
```
Look at `FileScan parquet [customer,amount,region]` — even though the table has 5 columns, only 3 are read (the 2 selected + `region` if it were needed elsewhere; here really just `customer`, `amount`). Compare a `SELECT *` scan, which lists all columns in the `FileScan` line — the difference is directly visible in `.explain()`.

**Production impact:** on a wide table (50+ columns, common in real warehouses), selecting only the 3–5 columns you need instead of `SELECT *` can cut I/O by 10x or more with zero logic change — this is one of the cheapest wins available.

**Edge case:** column pruning doesn't apply automatically to **row-oriented** formats (plain text, CSV, JSON) — the reader still has to parse every field of every row to even know where column boundaries are, even if you only `select()` one column afterward. This is one of several reasons Parquet/Delta outperform CSV/JSON for analytical workloads.

**Edge case — pruning is blocked by `*` udf/struct usage:** if you pass an entire `Row`/struct into a UDF (`df.rdd.map(lambda row: ...)` or a UDF that takes `*` all columns), Catalyst can no longer prove which columns are actually needed, and pruning is disabled for that scan.

---

## 4. Partition Pruning

**Concept:** applies to tables that are **physically partitioned on disk** (e.g., written with `.partitionBy("year", "region")`) — Spark skips reading entire partition directories that can't match the filter, based on the partition value embedded in the folder path, without even opening those files.

```python
orders.write.partitionBy("region").mode("overwrite").parquet("/tmp/orders_partitioned")
# Creates: /tmp/orders_partitioned/region=East/... , region=West/... , region=North/...

df2 = spark.read.parquet("/tmp/orders_partitioned")
df2.filter(F.col("region") == "East").explain()
```
```
== Physical Plan ==
*(1) FileScan parquet [...] PartitionFilters: [isnotnull(region), (region = East)],
                        PushedFilters: [...]
```
`PartitionFilters` (distinct from `PushedFilters`) confirms Spark never even listed/read the `region=West` or `region=North` directories — a much stronger optimization than row-group-level predicate pushdown, since entire files are skipped before any I/O against them.

**Choosing partition columns (production guidance):**
- Pick columns with **low-to-moderate cardinality** that are **frequently filtered on** (e.g., `date`, `region`, `country`) — high-cardinality partition columns (e.g., `customer_id` with millions of values) create the **small-file problem** (§13) since each partition value becomes its own directory.
- Common real-world pattern: partition by date (`year`, `month`, or `year=.../month=.../day=...`) for time-series/event data, since most queries filter by a recent date range.

**Edge cases:**
- **Filtering on a non-partition column** gets no partition pruning benefit at all — Spark must scan every partition directory.
- **Partition column filter expressed indirectly** (e.g., via a derived/computed condition, a join instead of a literal filter, or a non-deterministic function) may not be recognized as prunable — verify `PartitionFilters` appears in `.explain()`, don't assume.
- **Over-partitioning** (too many partition columns, or high-cardinality ones) creates thousands/millions of tiny partition directories — directory listing itself becomes a bottleneck (especially on cloud object stores like S3, where listing is a network call, not a local filesystem operation).

---

## 5. Adaptive Query Execution (AQE)

Covered in depth in the Shuffle guide (§11, §13.1) — summarized here for completeness since it's core to production performance work.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")                      # default true, Spark 3.2+
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")   # dynamic partition coalescing, see §6
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")             # auto skew handling, see §7
```
AQE re-optimizes the plan **mid-execution** using actual runtime statistics (not just static, potentially stale, table stats):
1. **Dynamically switches join strategy** — e.g., converts a planned sort-merge join into a broadcast join if the actual post-filter/post-shuffle size of a table turns out to be small.
2. **Dynamically coalesces shuffle partitions** — merges many small post-shuffle partitions into fewer right-sized ones (§6).
3. **Dynamically splits skewed partitions** — detects and handles skew automatically at runtime (§7).

**Edge case:** AQE only kicks in **at shuffle boundaries** — the very first stage of a query is still planned using static estimates, so a bad initial guess before any shuffle has occurred won't be corrected by AQE. AQE is a **safety net**, not a substitute for good query design (broadcast hints, filtering early, right-sizing files).

---

## 6. Dynamic Partition Coalescing (AQE sub-feature)

**Concept:** after a shuffle, instead of using the statically configured `spark.sql.shuffle.partitions` (default 200) blindly, AQE looks at the **actual size** of each post-shuffle partition and merges adjacent small ones together into fewer, appropriately-sized partitions — avoiding the classic "200 tiny partitions, mostly wasted task overhead" problem discussed in the Shuffle guide §7.

```python
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", 64 * 1024 * 1024)  # target ~64MB/partition
orders.groupBy("region").sum("amount").explain()
# Physical plan will show "AQEShuffleRead coalesced" once executed, visible in the Spark UI's SQL tab
```

**Production impact:** this is why, on modern Spark/Databricks, manually tuning `spark.sql.shuffle.partitions` to a precise value matters far less than it used to — set it reasonably high (or leave default) and let AQE coalesce down to the right size based on actual data volume, rather than guessing up front.

**Edge case:** coalescing only **merges** partitions (reduces count), it never **splits** an already-too-large partition (that's a separate mechanism — skew handling, §7). If your shuffle partitions are too *few* and too *large* to begin with (not too many/small), dynamic coalescing won't help; you need more shuffle partitions or skew handling instead.

---

## 7. Skew Handling Basics

Full mechanics covered in the Shuffle guide §10 — here's the production-optimization-focused summary:

**Symptom:** one task in a stage takes dramatically longer than its peers (visible in Spark UI's task duration distribution) because its input partition holds disproportionately more data — usually from a dominant/hot key in a `groupBy` or join.

**Fix 1 — AQE automatic skew join handling (the default modern approach):**
```python
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", 5)          # partition > 5x median size = skewed
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
```
AQE detects a partition whose size exceeds both the factor *and* the absolute threshold, and **splits it into smaller sub-partitions automatically**, joining each sub-partition against a duplicated copy of the matching other-side partition — all transparent to your code.

**Fix 2 — manual salting** (still relevant when AQE isn't available, or for `groupBy`-only skew that isn't a join):
```python
salted = orders.withColumn("salt", (F.rand() * 8).cast("int")) \
               .withColumn("region_salted", F.concat_ws("_", "region", "salt"))
partial = salted.groupBy("region_salted", "region").sum("amount")
final = partial.groupBy("region").agg(F.sum("sum(amount)").alias("total"))
```

**Fix 3 — broadcast join** to sidestep a skewed shuffle join entirely, if the *other* side is small (§1).

**Production tip:** always **diagnose before fixing** — run `df.groupBy(join_or_group_key).count().orderBy(F.desc("count")).show()` on real data to confirm skew exists and identify the actual hot key(s), rather than pre-emptively salting every job "just in case" (salting adds real overhead and complexity when skew isn't actually present).

---

## 8. Join Strategy Selection

Spark chooses among several physical join strategies; understanding **when each is chosen and how to influence it** is core production knowledge.

| Strategy | When chosen | Shuffle? | Hint |
|---|---|---|---|
| **Broadcast Hash Join** | One side under `autoBroadcastJoinThreshold` (or hinted) | No (broadcast instead) | `broadcast(df)` |
| **Sort-Merge Join** | Default for large-large equi-joins | Yes, both sides | `.hint("merge")` |
| **Shuffle Hash Join** | Rarely chosen by default (SMJ usually preferred); one side small-ish but over broadcast threshold | Yes, both sides | `.hint("shuffle_hash")` |
| **Broadcast Nested Loop Join** | No equi-join condition (e.g., range/inequality join) and one side small | No (broadcast) | `.hint("broadcast")` on non-equi joins |
| **Cartesian/Shuffle-Replicate-NL Join** | No join condition at all, or explicit cross join, both sides large | Yes (expensive) | Avoid; usually a bug (missing join key) |

```python
orders.join(regions.hint("merge"), "region").explain()   # force sort-merge join explicitly
orders.join(regions.hint("broadcast"), "region").explain()  # force broadcast, same as broadcast()
```

**Production guidance:**
- Trust the optimizer's default choice **unless you have evidence it's wrong** (check `.explain()`, compare against expected table sizes).
- For a genuinely small dimension table joined repeatedly, **always** explicitly `broadcast()` it — don't leave it to auto-detection if pipeline stability matters (upstream stats can shift and silently flip Spark to sort-merge join, causing an unexplained slowdown).
- Watch for **accidental cross/cartesian joins** (missing or wrong join condition) — these produce `O(n*m)` output rows and are almost always a bug, not an intended design; Spark will warn (`Detected cartesian product for INNER join...`) unless `spark.sql.crossJoin.enabled` is set.

---

## 9. Avoiding `collect()`

`.collect()` pulls **the entire DataFrame** into the driver's memory as a local Python list — a common and dangerous anti-pattern in production code.

```python
# BAD: on any non-trivial dataset, this risks driver OOM and defeats distributed processing entirely
all_rows = orders.collect()

# BETTER alternatives depending on intent:
orders.show(20)                          # just want to inspect data -> show(), not collect()
orders.limit(20).toPandas()              # want a small local sample as pandas -> limit first, then collect/toPandas
orders.write.parquet("/tmp/output")      # want to persist results -> write directly from distributed executors
total = orders.agg(F.sum("amount")).collect()[0][0]   # collecting a single aggregated scalar is fine — tiny result
```

**Production rule of thumb:** `collect()` (and `toPandas()` without a preceding `limit`) is acceptable **only** when you've already reduced the data to something genuinely small (a single row, a small aggregate, a capped sample) — never on a full, potentially-large, unfiltered DataFrame. Code review red flag: `.collect()` with no `.limit()`/`.agg()` immediately before it.

**Edge case:** `.count()` is *not* the same risk — it triggers a distributed count without pulling row data to the driver, so it's safe on large data (though still an action that triggers a full job, so don't call it gratuitously in a loop either — see §11).

---

## 10. Avoiding Unnecessary Columns

Related to column pruning (§3) but at the **code-authoring level**: even before file I/O is considered, carrying wide, unused columns through a long transformation chain adds unnecessary serialization/shuffle cost at every wide operation downstream.

```python
# BAD: select() happens only at the very end, after joins/groupBys already moved all 40 columns
wide_df.join(other_df, "key").groupBy("region").agg(F.sum("amount")).select("region", "sum(amount)")

# BETTER: drop unneeded columns as early as possible, before any shuffle-triggering operation
wide_df.select("key", "region", "amount").join(other_df.select("key", "dim1"), "key") \
       .groupBy("region").agg(F.sum("amount"))
```
**Production impact:** every extra unused column carried through a `groupBy`/`join`/`repartition` increases the **shuffle payload size** proportionally — trimming columns before a shuffle is a direct, measurable reduction in shuffle read/write bytes (visible in the Spark UI).

**Edge case:** Catalyst's column pruning (§3) often optimizes this away automatically for simple chains (it can push a "prune to needed columns" step backward through `select`/`filter`/some joins) — but this optimization has limits (UDFs, certain join types, caching an intermediate wide result for reuse elsewhere). **Explicit early `select()` is cheap insurance**, not just a stylistic preference.

---

## 11. Avoiding Repeated Transformations (Recomputation)

Spark DataFrames are **lazy** — transformations build a logical plan; nothing executes until an **action** (`.show()`, `.collect()`, `.count()`, `.write()`, etc.) is called. If the *same* DataFrame is used in multiple actions without caching, Spark **recomputes the entire lineage from scratch each time**.

```python
expensive = orders.join(regions, "region").groupBy("region").agg(F.sum("amount").alias("total"))

expensive.show()          # triggers full computation, including the join+groupBy, run #1
expensive.filter(F.col("total") > 300).show()   # triggers full computation AGAIN, run #2 — join+groupBy redone
expensive.orderBy("total").show()                # AGAIN, run #3
```
Each `.show()` above re-executes the join and groupBy from the original source data — three full passes over the same expensive computation.

**Fix — cache/persist when a DataFrame is reused across multiple actions:**
```python
expensive = orders.join(regions, "region").groupBy("region").agg(F.sum("amount").alias("total")).cache()
expensive.count()          # first action materializes AND populates the cache
expensive.filter(F.col("total") > 300).show()   # reuses cached result, no recomputation of join/groupBy
expensive.orderBy("total").show()                # also reuses cache
```
**Edge case — cache is lazy too:** calling `.cache()` alone does **nothing** until the first action runs; that first action both computes *and* populates the cache. A common mistake is calling `.cache()` then immediately checking Spark UI "Storage" tab expecting data to already be there — it won't be until an action fires.

**Edge case — don't over-cache:** caching a DataFrame that's used only **once** wastes memory and adds overhead for no benefit (the cache write itself costs time/memory). Cache only when there's genuine reuse across ≥2 actions/transformations.

**Always unpersist when done:**
```python
expensive.unpersist()
```
to free executor memory/disk for other work — caches don't automatically clear until memory pressure forces eviction (LRU) or the SparkSession ends.

---

## 12. `repartition()` vs `coalesce()`

Full shuffle mechanics in the Shuffle guide §6 — production decision rule:

| | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| Shuffle? | Always, full shuffle | No shuffle (merges existing partitions) |
| Can increase partition count? | Yes | No — silently no-ops if `n` > current count |
| Rebalances data evenly? | Yes | No — can leave uneven partition sizes |
| Typical use | Increasing parallelism before a wide op; repartitioning by a key to co-locate for a later join/groupBy | Reducing partition count before a write, to avoid the small-file problem (§13), when you don't need perfect balance |

```python
# Before writing output: reduce partition count to avoid tiny output files, no shuffle needed
orders.groupBy("region").sum("amount").coalesce(1).write.mode("overwrite").parquet("/tmp/out")

# Before a groupBy/join on a specific key: pre-shuffle explicitly to help downstream co-partitioning
orders.repartition(50, "region").groupBy("region").sum("amount")
```

**Edge case:** `coalesce(1)` before a write is a very common way to produce a single output file — convenient for small results, but **dangerous on large data**: it forces all data through a single task/partition, which can be slow or OOM. Use `repartition(n)` (small `n`, not 1) instead if you need fewer-but-not-one output files at scale, or rely on write-time file-size targeting (§13.1) instead of hand-picking partition counts.

---

## 13. File Sizing & The Small-File Problem

**Concept:** each output file becomes a unit of work for downstream readers. **Too many small files** (a few KB–MB each) cause massive overhead: every file requires a separate open/read/metadata call, which is especially costly on cloud object storage (S3/ADLS/GCS) where each file operation is a network round-trip, not a fast local filesystem call. **Too few, overly large files** hurt parallelism (few large files = few tasks = poor cluster utilization) and can prevent effective partition/predicate pruning.

**Root causes of the small-file problem:**
- Writing with too many partitions relative to data size (`df.repartition(500).write...` for a small dataset → hundreds of tiny files).
- Partitioning on a **high-cardinality column** (§4) — each unique partition value becomes its own directory, and if the data per partition value is small, you get one tiny file per partition value.
- Frequent small incremental writes (e.g., streaming micro-batches, hourly batch jobs) accumulating many small files over time without periodic compaction.

**Fix — right-size partitions before writing:**
```python
# Rule of thumb: aim for output files in the ~128MB-1GB range depending on downstream engine
target_file_size = 128 * 1024 * 1024
estimated_total_bytes = 2 * 1024 * 1024 * 1024   # e.g., you know/estimate ~2GB output
num_files = max(1, estimated_total_bytes // target_file_size)
orders.repartition(num_files).write.mode("overwrite").parquet("/tmp/orders_sized")
```

**Fix — compaction (periodic maintenance job):** read many small files, `coalesce()`/`repartition()` to a smaller count, rewrite — a routine production maintenance task for incrementally-updated tables.

**Edge case:** the small-file problem compounds with high-cardinality partitioning — e.g., `partitionBy("customer_id")` on a table with 1M customers creates up to 1M directories; even a modestly-sized table becomes thousands of tiny files. **Avoid partitioning by high-cardinality columns**; prefer bucketing (`bucketBy`) or Delta's `OPTIMIZE`/Liquid Clustering (§14.2) for high-cardinality access patterns instead.

---

## 14. Explain-Plan-Driven Optimization — Tying It All Together

Production-level optimization is fundamentally an iterative loop: **write the transformation → read `.explain()` and the Spark UI → identify the actual bottleneck → apply the targeted fix → re-verify.** Guessing at optimizations without evidence from the plan is a common junior mistake.

```python
df = orders.join(regions, "region").groupBy("region").agg(F.sum("amount").alias("total"))
df.explain(True)   # True = show parsed, analyzed, optimized (logical), AND physical plans
```

**What to look for, in priority order:**
1. **`Exchange` nodes** — confirm shuffles are expected/necessary; count them; check if any could be eliminated with a broadcast hint.
2. **`BroadcastExchange` vs `SortMergeJoin`** on your joins — confirm the cheaper strategy is chosen for genuinely small tables; force it if not.
3. **`PushedFilters` / `PartitionFilters`** on `FileScan` nodes — confirm your filters are actually reaching the source, not just applied in-memory after a full read.
4. **`FileScan [...]` column list** — confirm only needed columns are listed (column pruning working as expected).
5. **Spark UI Stages tab** — actual task counts, durations, shuffle read/write bytes, and spill metrics per stage — this is where you catch skew (one outlier task) and spill (non-zero disk spill columns) that `.explain()` alone won't show (the plan is static; the UI shows what actually happened at runtime).
6. **Spark UI SQL tab** — the visual DAG with per-node row counts, useful for spotting a join that unexpectedly explodes row count (data skew or an unintended cross join) or an aggregation not benefiting from partial pre-aggregation.

```python
# Practical debugging habit: run with explain(), then run the actual job and check the UI for a stage
# whose "Shuffle Read Size" or "Duration" is wildly disproportionate to the others
```

**Edge case:** `.explain()` shows the **planned** execution; it does not reflect AQE's runtime re-optimizations. After the job runs, check `df.explain()` again (Spark surfaces the final adaptive plan post-execution as `AdaptiveSparkPlan isFinalPlan=true`) or use the Spark UI's SQL tab, which reflects what **actually** ran, not just what was initially planned.

---

## 15. Quick Reference — Optimization Checklist

| Technique | Fixes | Verify with |
|---|---|---|
| `broadcast()` small tables | Join shuffle cost | `.explain()` → `BroadcastExchange` |
| Filter early (predicate pushdown) | Unnecessary I/O | `.explain()` → `PushedFilters` |
| `select()` only needed columns | Unnecessary I/O + shuffle payload | `.explain()` → `FileScan` column list |
| Partition table on filtered columns | Full-table scans | `.explain()` → `PartitionFilters` |
| Enable AQE | Suboptimal static plans, skew, tiny partitions | Spark UI → "AQE" DAG annotations |
| `cache()`/`persist()` reused DataFrames | Recomputation | Spark UI → Storage tab |
| `coalesce()` before writes | Small-file problem | Count/size of output files |
| Right-size shuffle partitions / target file size | Spill, task overhead | Spark UI → Stage task count/duration/spill |
| Avoid `collect()` on large data | Driver OOM | Code review; watch driver memory in UI |
| Salting / AQE skew join | Straggler tasks | Spark UI → task duration outliers |

---

## 16. Databricks-Specific Notes

### 16.1 AQE — on by default, more aggressive tuning available
As covered in the Shuffle guide, Databricks Runtime ships AQE **enabled by default**. Databricks also exposes additional tuning knobs beyond OSS defaults (e.g., more aggressive `advisoryPartitionSizeInBytes` defaults tuned for cloud object storage characteristics). Always check the specific DBR version's release notes for current defaults rather than assuming OSS Spark defaults apply identically.

### 16.2 Photon
Photon (native vectorized engine) accelerates joins, aggregations, and scans — it doesn't change *which* join strategy or plan is chosen, but makes the chosen physical operators run faster. Verify Photon is actually being used for a given query via the query profile / Spark UI (a "Photon" indicator on the executed nodes) — not all operators/data types are Photon-eligible in every DBR version, and a query can silently fall back to non-Photon execution for unsupported operators.

### 16.3 Delta Lake `OPTIMIZE` and `ZORDER`
```sql
OPTIMIZE orders_table ZORDER BY (region, order_date)
```
- **Compaction**: `OPTIMIZE` alone compacts small files into larger ones — directly addresses the small-file problem (§13) for Delta tables, without needing manual `coalesce()`/rewrite jobs.
- **`ZORDER BY`**: co-locates rows with similar values of the given columns within the same files, improving data-skipping (file-level min/max pruning) for filters on those columns — conceptually similar to partition pruning (§4) but works for higher-cardinality columns that would be impractical as actual partition columns.
- **Condition:** Delta format required; `ZORDER` columns should be commonly-filtered, higher-cardinality columns not suited to be partition columns themselves.
- **Edge case:** Z-ordering benefit degrades as more columns are Z-ordered together (co-location quality drops per-column as you add more) — typically 2–4 well-chosen columns work best, not a long list.

### 16.4 Liquid Clustering
Newer Databricks Delta feature: `CREATE TABLE ... CLUSTER BY (col1, col2)` — automatic, incremental re-clustering without needing to manually schedule `OPTIMIZE ZORDER` jobs. Recommended over classic partitioning + Z-order for new tables, especially with evolving query patterns (partition columns are fixed at write time; liquid clustering keys can be changed later without a full table rewrite).
- **Condition:** available on sufficiently recent Databricks Runtime; check current documentation for version requirements since this feature is still evolving.

### 16.5 Auto Optimize (Delta write-time small-file prevention)
```sql
ALTER TABLE orders_table SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
)
```
- **`optimizeWrite`**: adds an extra shuffle at write time to produce right-sized files immediately, trading a bit of extra write-time shuffle cost for avoiding the small-file problem altogether (instead of fixing it later with a separate `OPTIMIZE` job).
- **`autoCompact`**: runs a lightweight compaction automatically after writes if files are too small.
- **Edge case:** `optimizeWrite`'s extra shuffle adds write latency — for very latency-sensitive streaming writes, weigh this against running periodic `OPTIMIZE` jobs instead.

### 16.6 Databricks SQL Warehouse / cluster-level considerations
On interactive/SQL warehouses, Databricks applies additional query-level caching (disk cache / "Delta cache" of remote Parquet/Delta files on local SSD) that isn't part of OSS Spark by default — repeated queries against the same underlying files can hit this local cache layer, which is separate from (and complementary to) DataFrame `.cache()`/`.persist()` (§11). Don't confuse the two: `.cache()` caches your **DataFrame's computed result**; the Delta/disk cache caches **raw file bytes** read from cloud storage.

---

## 17. Practice Exercise

Using `orders` and `regions` from §0:
1. Run `orders.join(regions, "region").explain()` — confirm which join strategy was auto-chosen and why (compare `regions`' size to `autoBroadcastJoinThreshold`).
2. Add an unnecessary wide `collect_list` aggregation reused across two separate `.show()` calls without caching — observe (via `.explain()`'s repeated identical plans, or timing) that the work runs twice; then add `.cache()` and confirm reuse.
3. Write `orders` partitioned by a high-cardinality synthetic column (e.g., a fake UUID column) and observe the small-file problem directly by counting output files; then rewrite partitioned by `region` instead and compare file counts.
4. Run the same join with `spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)` to force sort-merge, and compare the physical plan and (if data is large enough) runtime against the broadcast version.

This loop — plan, measure, targeted fix, re-verify — is exactly the workflow production Spark engineers use daily, and it's what interviewers are really testing when they ask "how would you optimize this job?"
