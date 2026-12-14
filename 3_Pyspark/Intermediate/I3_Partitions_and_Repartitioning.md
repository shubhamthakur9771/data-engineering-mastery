# Topic I3: Partitions & Repartitioning

**Goal:** Understand how Spark distributes data across a cluster (or your local cores), and learn to control that distribution deliberately — for correctness, performance, and file output management.

**Environment covered:** Local `local[*]` PySpark + Databricks Free Edition, called out separately wherever behavior differs.

---

## 0. Setup — Shared Sample Data

Run this once. All examples below reuse `df`, `sales_df`, and `spark`.

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = (
    SparkSession.builder
    .appName("I3_Partitions")
    .master("local[*]")          # local: use all cores. On Databricks, omit — cluster is preconfigured.
    .config("spark.sql.shuffle.partitions", "8")  # keep small for local demos; default is 200
    .getOrCreate()
)

# Small illustrative dataset
data = [
    (1, "Alice", "IN", 1000.0),
    (2, "Bob",   "US", 1500.0),
    (3, "Carol", "IN", 2000.0),
    (4, "Dave",  "UK", 1200.0),
    (5, "Eve",   "IN", 1800.0),
    (6, "Frank", "US", 900.0),
    (7, "Grace", "IN", 2500.0),
    (8, "Heidi", "UK", 1100.0),
    (9, "Ivan",  None, 700.0),    # null country -> edge case
    (10, None,   "US", 300.0),    # null name -> edge case
]
schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("country", StringType(), True),
    StructField("amount", DoubleType(), True),
])
df = spark.createDataFrame(data, schema)

# A larger dataset for partition-sizing discussions
sales_df = spark.range(0, 1_000_000).withColumn("amount", (F.col("id") % 500).cast("double"))
```

> **Databricks note:** In a Databricks notebook, `spark` already exists as a pre-created `SparkSession`. Never call `SparkSession.builder.getOrCreate()` yourself in a notebook cell unless you specifically need custom configs — just use the existing `spark` object. `spark.range()` and `display(df)` work identically; use `display(df)` instead of `df.show()` for a richer, sortable UI grid.

---

## 1. What Is a Partition?

A **partition** is a chunk of a DataFrame's data that lives together and is processed by a single task on a single core/executor slot. Spark never processes a DataFrame as one giant blob — it splits it into partitions so work can run in parallel.

Key mental model:
- **1 partition = 1 task** (per stage) = **1 core doing work at a time on that chunk**.
- More partitions → more parallelism, but also more overhead (task scheduling, small-file problems).
- Fewer partitions → less overhead, but less parallelism and possible memory pressure per task.

```python
print(df.rdd.getNumPartitions())
```

### Where initial partition count comes from
| Source | Determined by |
|---|---|
| `spark.range(n)` | `spark.default.parallelism` (local: number of cores) |
| Reading a CSV/JSON/Parquet file | File size ÷ `spark.sql.files.maxPartitionBytes` (default 128MB), also influenced by number of input files |
| `createDataFrame(list, ...)` | `spark.default.parallelism`, or explicit `numSlices` argument |
| After a `groupBy`/`join`/`distinct` (a shuffle) | `spark.sql.shuffle.partitions` (default **200**) |

**Edge case:** On a local machine with 8 cores, `spark.default.parallelism` is typically 8. A `createDataFrame` of just 10 rows may still get split into 8 tiny partitions — some partitions can even end up **empty**. This is normal and harmless for small data, but worth knowing so `getNumPartitions()` doesn't surprise you.

```python
small = spark.createDataFrame([(1,), (2,)], ["x"])
print(small.rdd.getNumPartitions())  # often = number of local cores, NOT 2
```

---

## 2. `getNumPartitions()`

The direct way to inspect how many partitions a DataFrame currently has.

```python
df.rdd.getNumPartitions()
```

**Important:** This is an **RDD**-level call — DataFrames don't expose `getNumPartitions()` directly; you go through `.rdd`. Calling `.rdd` on a DataFrame is a real (if usually cheap) operation — it materializes the logical plan into an RDD representation. Doing this repeatedly in a hot loop has a small but nonzero cost.

### Inspecting per-partition row counts (very useful for debugging skew)

```python
from pyspark.sql.functions import spark_partition_id

df.withColumn("partition_id", spark_partition_id()) \
  .groupBy("partition_id") \
  .count() \
  .orderBy("partition_id") \
  .show()
```

**Edge case:** `spark_partition_id()` reflects the partitioning **at the point that column is computed**, not necessarily the final output partitioning if more shuffles happen afterward. Always check it right before a `.write()` or `.show()` if you want the true picture at that stage.

> **Databricks note:** `display(df.withColumn("partition_id", spark_partition_id()))` renders as an interactive, sortable table — handy for visually spotting skewed partitions (one partition with 900K rows, others with 10).

---

## 3. `repartition()`

Triggers a **full shuffle** to redistribute data into a new number of partitions (or by column). Can **increase or decrease** partition count.

### 3.1 Repartition by number

```python
df_8 = df.repartition(8)
print(df_8.rdd.getNumPartitions())  # 8
```

Rows are distributed via a **round-robin** partitioner when you only specify a number (no columns) — roughly even row counts per partition, but **no logical grouping** by any column.

### 3.2 Repartition by column(s) — hash partitioning

```python
df_by_country = df.repartition("country")
# or explicit column count + column
df_by_country_5 = df.repartition(5, "country")
```

This uses **hash partitioning**: Spark computes `hash(country) % numPartitions` to decide which partition each row lands in. All rows with the same `country` value land in the **same partition** (though a partition can hold multiple distinct key values).

**Why this matters:** repartitioning by a join key or groupBy key **before** an expensive downstream operation can reduce shuffle work later, or fix data skew for subsequent operations.

```python
# Multi-column repartition
df.repartition("country", "id")

# Repartition by expression, not just a raw column
df.repartition(F.col("country"))
```

### 3.3 `repartition()` edge cases

| Edge case | Behavior |
|---|---|
| Repartitioning by a column with **nulls** | All null values hash to the same partition, just like any other value — nulls are a valid grouping key, not dropped or errored. |
| Repartitioning by a **low-cardinality** column (e.g., only 3 distinct countries) into 8 partitions | Only 3 partitions receive data; the other 5 are **empty**. You cannot get more "useful" partitions than distinct key values when hash-partitioning by that column alone. |
| Repartitioning to the **same** number of partitions | Still triggers a full shuffle (unless already correctly hash-partitioned that way) — it's not a no-op. Costly if unnecessary. |
| Repartitioning a **very small** DataFrame to a **very large** number | Creates many empty or near-empty partitions — wastes task-scheduling overhead. Rule of thumb: don't create more partitions than you have meaningful data or cores to justify. |
| `repartition(1)` | Forces **all data into a single partition** — kills parallelism for anything after it. Common (and often incorrect) pattern before `.write()` to force a single output file; fine for small data, dangerous for large data (single task, single core, OOM risk). |
| Calling `repartition()` with **0** | Raises an error — 0 or negative partition counts are invalid (`ValueError`/`IllegalArgumentException` depending on API layer). |

```python
# Demonstrating skew from low-cardinality repartition
df.repartition(8, "country").withColumn("pid", spark_partition_id()) \
  .groupBy("pid").count().orderBy("pid").show()
# Expect only ~3-4 non-zero partitions (IN, US, UK, null) out of 8
```

---

## 4. `coalesce()`

Reduces partition count **without a full shuffle** (in the common case) by merging existing partitions together.

```python
df_2 = df.repartition(8).coalesce(2)
print(df_2.rdd.getNumPartitions())  # 2
```

### `coalesce()` vs `repartition()` — the core distinction

| Aspect | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| Shuffle | Full shuffle (expensive) | No shuffle — merges adjacent partitions (cheap) |
| Can increase partitions? | Yes | **No** — silently does nothing useful if `n` > current count |
| Data distribution after | Even (round-robin or hash) | **Uneven** — merges existing chunks as-is, can create skew |
| Typical use | Before a join/groupBy, or to fix skew, or to increase parallelism | Reducing output file count cheaply, especially right before `.write()` |

**Critical edge case:** `coalesce()` **cannot increase** partition count.

```python
df_small = df.repartition(2)
df_attempt = df_small.coalesce(10)
print(df_attempt.rdd.getNumPartitions())  # still 2, NOT 10 — coalesce silently ignores the increase
```

There's no error — it just caps at the current partition count. If you need more partitions, you **must** use `repartition()`.

**Skew edge case:** Because `coalesce()` merges physically adjacent partitions without reshuffling data, if your upstream partitions are already unevenly sized, `coalesce()` will produce an even more skewed result (it just glues uneven chunks together).

```python
# Example: coalescing after a skewed filter
skewed = sales_df.filter(F.col("id") < 900_000)  # most data in early partitions
skewed.coalesce(2).rdd.getNumPartitions()  # 2, but likely very unevenly sized
```

> **Rule of thumb:** Use `coalesce()` to go **down**, cheaply, especially right before writing output. Use `repartition()` when you need an even distribution or need to go **up**, and you're willing to pay the shuffle cost.

---

## 5. Hash Partitioning (concept, in detail)

Already touched on above via `repartition(col)`, but worth isolating as a concept since it underpins joins, groupBy, and repartition-by-column.

**How it works:** Spark applies a hash function to the partitioning column(s), then takes `hash_value % numPartitions` to assign a target partition. This guarantees **all rows with an identical key end up in the same partition** — essential for correctness in wide operations like `groupBy` and `join` (Spark's default join strategy for large-large joins is a **shuffle hash / sort-merge join**, which relies on this property).

```python
# Both sides of a join get hash-partitioned on the join key during a shuffle join
left = df.select("id", "country")
right = spark.createDataFrame([("IN", "India"), ("US", "USA")], ["country", "country_name"])
joined = left.join(right, on="country", how="left")
```

**Edge case — hash collisions:** Two *different* key values can hash to the same partition (a normal hash collision), which is fine — it just means that partition holds multiple groups. But it means **partition count ≠ distinct key count**; you can have far fewer partitions with data than distinct keys, but never more partitions with data than distinct keys when partitioning purely by that key.

**Edge case — `spark.sql.shuffle.partitions` interaction:** Any DataFrame-API shuffle (`groupBy`, `join`, `distinct`, `orderBy` without explicit partitioning) uses hash (or range, for sorts) partitioning into **`spark.sql.shuffle.partitions`** partitions by default — 200 unless you change it. On a local machine with 8 cores, leaving this at 200 for small data creates 200 mostly-empty partitions and needless overhead.

```python
print(spark.conf.get("spark.sql.shuffle.partitions"))  # 200 by default
spark.conf.set("spark.sql.shuffle.partitions", "8")     # tune down for local/small data
```

> **Databricks note:** Databricks Runtime enables **Adaptive Query Execution (AQE)** by default (`spark.sql.adaptive.enabled = true`), which dynamically **coalesces shuffle partitions at runtime** based on actual data size — so the 200-default problem is largely self-healing on Databricks clusters, even if you don't tune `shuffle.partitions` manually. On plain local OSS Spark, AQE is also on by default since Spark 3.2+, but with less aggressive cluster telemetry to react to — still worth setting `shuffle.partitions` explicitly for small local datasets.

---

## 6. Range Partitioning

Distributes rows based on **sorted value ranges** of a column rather than hash buckets — used internally by `orderBy`/`sort` (global sort) and available explicitly via `repartitionByRange()`.

```python
df_ranged = df.repartitionByRange(4, "amount")
df_ranged.withColumn("pid", spark_partition_id()) \
    .select("amount", "pid").orderBy("pid", "amount").show()
```

**How it differs from hash partitioning:**
- Hash partitioning: same key → same partition, but partitions have **no ordering relationship** to each other.
- Range partitioning: Spark samples the data to estimate quantile boundaries, then assigns row ranges (e.g., partition 0 = amounts 0–500, partition 1 = 501–1000, ...) so that **partition N's values are all less than partition N+1's values** — this is what makes a global `orderBy()` possible across partitions without one giant single-partition sort.

**When to use it explicitly:** Preparing data for downstream range-based operations, or when you want partitions ordered by a numeric/date column (e.g., partitioning a time-series dataset by date range for efficient sequential scans).

**Edge cases:**
| Edge case | Behavior |
|---|---|
| Highly skewed column values (e.g., 90% of rows have `amount = 0`) | Range partitioning uses **sampling** to estimate boundaries — with heavy skew, one partition can still end up much larger than others, because many rows share the same value and must stay together in sort order. |
| `repartitionByRange()` with **nulls** | Nulls are sorted according to Spark's default null ordering (nulls first, ascending by default) and grouped into a boundary partition — they don't error or get dropped. |
| Non-numeric columns | Works on any **orderable** type (strings, dates, numbers) — range partitioning is defined by sort order, not by magnitude specifically. |
| Repeated calls give different boundaries | Because boundary estimation uses **sampling**, results can vary slightly between runs unless the data and sampling seed are identical — don't rely on exact reproducibility of partition boundaries. |

---

## 7. `partitionBy()` for Writes (Disk Partitioning)

**Important distinction:** This is a *completely different concept* from in-memory `repartition()`/`coalesce()`. `partitionBy()` on a `DataFrameWriter` creates a **directory structure on disk** split by column value(s) — it doesn't control in-memory task parallelism at all.

```python
df.write \
  .mode("overwrite") \
  .partitionBy("country") \
  .parquet("/tmp/output/sales_by_country")
```

Resulting folder structure:
```
/tmp/output/sales_by_country/
    country=IN/
        part-00000....parquet
    country=US/
        part-00001....parquet
    country=UK/
        part-00002....parquet
    country=__HIVE_DEFAULT_PARTITION__/     <- nulls go here
        part-00003....parquet
```

This is the mechanism behind **partition pruning** on read (see Section 9) and is exactly how Hive-style partitioned tables work.

### Multi-column disk partitioning

```python
df.write.mode("overwrite").partitionBy("country", "name").parquet("/tmp/output/multi_partition")
```
Creates nested folders: `country=IN/name=Alice/...`

### `partitionBy()` edge cases

| Edge case | Behavior |
|---|---|
| **Null values** in the partition column | Written to a special folder, `__HIVE_DEFAULT_PARTITION__`, so nulls aren't lost — but this can surprise downstream readers not expecting that literal folder name. |
| **High-cardinality** partition column (e.g., partitioning by `id` with 1M distinct values) | Creates **1M folders**, each often with tiny files — the infamous "small file problem." Severely hurts performance on both write (many tasks/files) and read (metadata listing overhead). **Avoid partitioning by high-cardinality columns.** |
| Combining `partitionBy()` with in-memory `repartition()` | You typically want to `repartition(col)` (or `repartition(n, col)`) **in memory first**, matching your disk partition column, so that each disk partition gets written by a controlled number of tasks/files rather than one file per original in-memory partition per disk partition. |
| Special characters in partition values (e.g., `/`, spaces) | Spark URL-encodes them in the folder name automatically — but it's best practice to sanitize/avoid such values in partition columns entirely. |
| Writing to an **already-partitioned** path with `mode("append")` | Adds new files into the relevant `country=X` folders without touching others — but with `mode("overwrite")` **and** `partitionOverwriteMode = "dynamic"`, only partitions present in the new DataFrame get overwritten (others untouched); with the default `"static"` mode, the **entire target directory** is wiped first. |

```python
# Dynamic partition overwrite — only touches partitions present in df
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
df.write.mode("overwrite").partitionBy("country").parquet("/tmp/output/sales_by_country")
```

> **Databricks note:** On Databricks, prefer writing to a **Delta table** (`df.write.format("delta").partitionBy("country").saveAsTable(...)` or `.save(path)`) over plain Parquet. Delta gives you transaction logs, time travel, and — critically — Databricks recommends `partitionBy()` **only** for low-cardinality columns even more strongly than OSS Spark, because Delta's newer **Liquid Clustering** (`CLUSTER BY`) feature is now the recommended replacement for traditional Hive-style partitioning on Databricks: it avoids the small-file and fixed-partition-scheme rigidity problems entirely. Also useful: `OPTIMIZE table_name ZORDER BY (col)` to compact small files and colocate related data after heavy writes.

---

## 8. Choosing Partition Columns

Good partition-column choice (for **disk** `partitionBy()`) balances two competing needs: enabling partition pruning vs. avoiding too many small files.

### Guidelines
1. **Low-to-moderate cardinality**: tens to low thousands of distinct values, not millions. `country`, `year`, `year+month`, `department` — good. `user_id`, `transaction_id`, raw `timestamp` — bad.
2. **Matches common filter predicates**: partition by columns your queries frequently filter on (`WHERE country = 'IN'`, `WHERE year = 2026`), since that's what enables pruning.
3. **Reasonably even distribution**: avoid columns where one value dominates 90% of rows (e.g., `status = 'active'` for 95% of records) — you'd get one giant partition and several tiny ones.
4. **Date-based columns for time-series data** are a very common and effective choice (`year`, `year/month`, or `year/month/day` for very large datasets) — supports both pruning and natural data lifecycle management (easy to delete/archive old partitions).

### Common mistake — over-partitioning
```python
# BAD: partitioning by a near-unique column
df.write.partitionBy("id").parquet("/tmp/bad_output")  # 10 folders, 1 file each, for just 10 rows

# BETTER for this small dataset: don't disk-partition at all, or partition by "country"
df.write.partitionBy("country").parquet("/tmp/better_output")
```

**Edge case — composite partitioning:** `partitionBy("year", "month")` creates `year=2026/month=8/...` nesting. This works well **only if queries typically filter on both, or at least on `year` first** — pruning still helps if you only filter on `month` in some engines, but true folder-based pruning is most effective when your filter aligns with the outer-to-inner partition order.

---

## 9. Partition Sizing

Two distinct sizing concerns: **in-memory partition size** (during processing) and **on-disk file size** (after writing).

### In-memory target: ~128MB–200MB per partition (rule of thumb)
Spark's default `spark.sql.files.maxPartitionBytes` is **128MB** — this is the target size Spark aims for when splitting input files into partitions on read.

```python
print(spark.conf.get("spark.sql.files.maxPartitionBytes"))  # 134217728 (128MB in bytes)
```

- **Too small** (many tiny partitions, e.g., < 10MB each): task-scheduling overhead dominates actual compute time — you spend more time launching/managing tasks than processing data.
- **Too large** (few huge partitions, e.g., > 1GB each): risk of executor **OOM**, poor parallelism (only as many tasks running as you have partitions — if partitions < cores, cores sit idle), and stragglers (one huge partition holds up the whole stage).

### On-disk target: ~128MB–1GB per output file (format-dependent; Parquet commonly ~128–256MB)
Controlled indirectly — by how many partitions your DataFrame has **right before** you call `.write()`, since (with `partitionBy()` off) **1 in-memory partition → 1 output file** typically.

```python
# Estimate a sane partition count before writing
target_file_size_mb = 128
estimated_total_size_mb = 2000  # you'd get this from data profiling / file size on disk
num_files = max(1, estimated_total_size_mb // target_file_size_mb)
df_to_write = sales_df.repartition(num_files)
```

**Edge case — the "small file problem":** Writing thousands of tiny files (e.g., from `repartition(1000)` on a dataset that's only 50MB total) creates massive metadata overhead for any engine reading it back later (listing, opening, and closing thousands of tiny files is slower than reading a few large ones). This is one of the most common real-world Spark performance mistakes.

**Edge case — the opposite problem:** `coalesce(1)` or `repartition(1)` before writing a genuinely large dataset forces a single task to write everything — extremely slow, and risks OOM on that one task since all data funnels through one core.

> **Databricks note:** Delta tables on Databricks support **Auto Optimize** (`delta.autoOptimize.optimizeWrite = true` and `delta.autoOptimize.autoCompact = true` as table properties, or workspace-level defaults) which automatically coalesces small files during/after write — reducing the need to hand-tune `repartition()`/`coalesce()` counts before every write. You can also run `OPTIMIZE table_name` manually anytime to compact existing small files into larger ones.

---

## 10. Partition Pruning (Concept)

**Partition pruning** is a read-time optimization: if data is physically partitioned on disk (via `partitionBy()`), and your query filters on that partition column, Spark's optimizer can **skip reading entire folders/files** that can't possibly match — without even opening them.

```python
# Written earlier with .partitionBy("country")
pruned = spark.read.parquet("/tmp/output/sales_by_country").filter(F.col("country") == "IN")
pruned.explain(True)
# Look for "PartitionFilters: [isnotnull(country#.., (country#.. = IN)]" in the physical plan
# vs "PushedFilters" for non-partition-column filters (row-group-level, not folder-level, pruning)
```

**How to verify pruning happened:** Use `.explain()` and look for `PartitionFilters` in the physical plan (as opposed to `PushedFilters`, which is a different, finer-grained optimization for Parquet row-group statistics that works even without disk partitioning).

### Edge cases
| Edge case | Behavior |
|---|---|
| Filtering on a **non-partition column** | No folder-level pruning — Spark must still list and open every file, though Parquet's internal row-group min/max statistics (`PushedFilters`) can still skip some *row groups* within files. |
| Filtering with a **function/expression** on the partition column (e.g., `upper(country) == "IN"`) | Often **defeats** pruning — Spark can't always push transformed predicates down to the partition-discovery layer. Filter on the raw column value directly when possible: `country == "IN"`, not `upper(country) == "IN"`. |
| **OR conditions mixing** partition and non-partition columns (e.g., `country == 'IN' OR amount > 1000`) | Pruning is typically **disabled for that clause** since Spark can't safely skip folders when an OR could still match via the non-partition side. |
| Partition column stored as the **wrong type** after inference (e.g., partition folder `year=2026` inferred as string instead of int) | Comparing `year == 2026` (int literal) against a string-typed partition column can silently fail to prune or even fail to match, depending on Spark version — check schema with `df.printSchema()` after reading a partitioned table. |

> **Databricks note:** On **Delta tables**, pruning is even stronger than plain Parquet, because Delta maintains file-level min/max statistics in its **transaction log** for the first 32 columns by default — this enables **data skipping** even on *non-partition* columns, without needing folder-based `partitionBy()` at all. This is a major reason Databricks recommends fewer explicit disk partitions + Delta's automatic statistics/Z-Ordering/Liquid Clustering over aggressive manual `partitionBy()`.

---

## 11. Controlling Output File Count

Summarizing the levers you have, end-to-end, for controlling how many files land on disk:

| Lever | Effect | Cost |
|---|---|---|
| `df.repartition(n)` before write | Exactly `n` files **per disk-partition value** if also using `partitionBy()`, or `n` files total otherwise | Full shuffle (expensive) |
| `df.coalesce(n)` before write | Up to `n` files, cheaply, but only decreasing, possibly uneven | No shuffle (cheap) but only reduces |
| `df.repartition(n, "col")` + `.write.partitionBy("col")` | Balanced `n` files **within each** partition folder | Shuffle, but well-targeted |
| `spark.sql.shuffle.partitions` | Affects files only if the last operation before write was a shuffle (e.g., a `groupBy` right before `.write()`) | Global setting, easy to forget you changed it |
| Delta `OPTIMIZE` (Databricks) | Compacts existing files **after the fact**, no need to get it right at write time | Post-hoc, runs as a separate job |

```python
# Common real-world pattern: repartition by the disk-partition column with an explicit count,
# so each folder gets a controlled, reasonable number of files.
(
    sales_df
    .withColumn("year", F.lit(2026))
    .repartition(4, "year")          # 4 files inside year=2026/
    .write.mode("overwrite")
    .partitionBy("year")
    .parquet("/tmp/output/sales_by_year")
)
```

**Edge case:** If you `repartition(n, "col")` but `col` has **fewer than `n` distinct values**, you'll still get at most as many *non-empty* buckets as distinct values feeding each partition folder — some of the `n` target files can end up empty for a given folder, and empty files can still be materialized as zero-byte files or Spark can skip writing them entirely, version-dependent. Always sanity-check file counts with a filesystem listing after a big write.

---

## 12. Quick Reference / Cheat Sheet

```python
# --- Inspect ---
df.rdd.getNumPartitions()                                   # current partition count
df.withColumn("pid", F.spark_partition_id()) \
  .groupBy("pid").count().show()                             # per-partition row counts

# --- In-memory repartitioning ---
df.repartition(8)                       # 8 partitions, round-robin, full shuffle
df.repartition("country")               # hash-partitioned by country, default shuffle.partitions count
df.repartition(4, "country")            # hash-partitioned by country into exactly 4 partitions
df.repartitionByRange(4, "amount")      # range/sort-based partitioning
df.coalesce(2)                          # merge down to 2, NO shuffle, cannot increase

# --- Config knobs ---
spark.conf.get("spark.sql.shuffle.partitions")               # default 200
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.get("spark.sql.files.maxPartitionBytes")          # default 128MB, read-side split size
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

# --- Disk partitioning (write) ---
df.write.mode("overwrite").partitionBy("country").parquet(path)
df.write.mode("append").partitionBy("country").parquet(path)

# --- Verify pruning ---
spark.read.parquet(path).filter(F.col("country") == "IN").explain(True)  # look for PartitionFilters

# --- Databricks-only ---
# spark.sql("OPTIMIZE my_table ZORDER BY (country)")
# spark.sql("CREATE TABLE t (...) USING DELTA CLUSTER BY (country)")   # Liquid Clustering
# table property: delta.autoOptimize.optimizeWrite = true
```

---

## 13. Common Pitfalls Summary (Interview-Style Recap)

1. **`coalesce(n)` where n > current partitions does nothing** — silently caps, no error. Use `repartition()` to go up.
2. **`repartition(1)` before writing large data** — single task, single file, OOM/slow-write risk.
3. **`partitionBy()` on high-cardinality columns** — small-file explosion, terrible read/write performance.
4. **Forgetting `spark.sql.shuffle.partitions` default is 200** — on small local jobs, this creates 200 mostly-empty partitions after any `groupBy`/`join`/`distinct`.
5. **Filtering with a transformed expression on a partition column** defeats partition pruning — filter on the raw column.
6. **Assuming `getNumPartitions()` reflects final write output** even when more shuffles happen after it's checked.
7. **Confusing `repartition()`/`coalesce()` (in-memory, runtime parallelism) with `partitionBy()`** (on-disk folder layout, read-time pruning) — they solve different problems and are often used together, not interchangeably.
8. **Nulls are not dropped** by either hash or range partitioning, or by `partitionBy()` writes (they get their own bucket/folder) — a common wrong assumption.

---

*End of Topic I3. Next suggested topic: I4 (whatever your roadmap defines next — let me know and I'll follow the same format).*
