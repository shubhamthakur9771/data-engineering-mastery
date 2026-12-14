# PySpark: Advanced Data I/O — Complete Beginner-to-Advanced Guide

For someone running **PySpark locally** (`local[*]` master, latest 3.x, Java 17/11). Every example is runnable as-is unless it needs an external database (JDBC section notes this clearly).

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

spark = SparkSession.builder.appName("IOGuide").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
```

---

## 1. Parquet internals at a practical level

Parquet is Spark's default and most important file format in production. Understanding its internal layout explains *why* it's fast, and unlocks the optimizations below.

### 1.1 Row-major vs columnar layout

A CSV/JSON file is **row-major**: all fields of row 1, then all fields of row 2, etc. Parquet is **columnar**: it stores all values of column A together, then all values of column B together, etc.

```
Row-major (CSV):  id=1,name=Asha,age=30 | id=2,name=Ravi,age=25 | ...
Columnar (Parquet): [1,2,3,...] [Asha,Ravi,...] [30,25,...]
```

Why this matters practically:
- If your query only needs 2 of 50 columns, Spark can **skip reading the other 48 columns' bytes off disk entirely** — this is **column pruning** (§3).
- Similar values sit next to each other, which **compresses far better** (repeated strings, sorted-ish numeric ranges) than row-major mixed-type data.

### 1.2 The physical structure: row groups → column chunks → pages

```
file.parquet
 ├── Row Group 1 (e.g., 128MB of rows)
 │    ├── Column Chunk: id     → [Page 1] [Page 2] ...
 │    ├── Column Chunk: name   → [Page 1] [Page 2] ...
 │    └── Column Chunk: age    → [Page 1] [Page 2] ...
 ├── Row Group 2
 │    └── ... same structure ...
 └── Footer: schema + per-row-group statistics (min/max/count per column)
```

- A **row group** is a horizontal slice of the file (a batch of rows), containing one **column chunk** per column.
- Each column chunk is broken into **pages** (the smallest unit of compression/encoding).
- The **footer** stores the schema and, critically, **min/max statistics per column per row group** — this is what makes predicate pushdown possible without reading the actual data (§4).

**Practical implication:** Parquet is read "bottom up" — Spark reads the footer first (cheap, small) to decide *which* row groups/columns it actually needs to touch, before touching the bulk of the file.

### 1.3 Writing and inspecting Parquet

```python
df = spark.range(0, 1_000_000).withColumn("category", (F.col("id") % 5).cast("string"))
df.write.mode("overwrite").parquet("/tmp/demo_parquet")

# Inspect: Spark stores multiple part files (one per output partition/task)
import os
for f in os.listdir("/tmp/demo_parquet"):
    print(f)
```
You'll see files like `part-00000-xxxx.snappy.parquet`, `part-00001-xxxx.snappy.parquet`, plus a `_SUCCESS` marker file. The number of part files = the number of DataFrame partitions at write time (this connects directly to the small-files problem, §6).

---

## 2. Compression

Parquet compresses each column chunk independently (leveraging columnar similarity). Spark's default codec is **Snappy** — fast to compress/decompress, moderate compression ratio, a good general default.

```python
df.write.option("compression", "snappy").parquet("/tmp/demo_snappy")   # default
df.write.option("compression", "gzip").parquet("/tmp/demo_gzip")       # smaller files, slower CPU
df.write.option("compression", "zstd").parquet("/tmp/demo_zstd")       # good balance, increasingly the modern default choice
df.write.option("compression", "none").parquet("/tmp/demo_none")       # uncompressed, rare in practice
```

| Codec | Compression ratio | CPU cost | Splittable? | When to use |
|---|---|---|---|---|
| `snappy` | Moderate | Low | Yes | Default; best when read speed / CPU matters more than storage cost |
| `gzip` | High | Higher (esp. writing) | Yes | Archival / cold data where storage cost dominates and it's read rarely |
| `zstd` | High, tunable level | Low–moderate | Yes | Increasingly preferred — near-gzip ratio at near-snappy speed |
| `lz4` | Lower | Very low | Yes | Extreme write-throughput needs |
| `none` | None | None | Yes | Debugging only; rarely used in production |

**Edge case:** compression is applied **per column chunk independently**, so a column of low-cardinality strings (e.g., `category` with 5 distinct values) compresses vastly better than a column of random UUIDs — this is part of why picking sensible partition/sort keys (§5, §6) also indirectly improves compression, not just query speed.

**All these codecs are "splittable" for Parquet** (unlike, say, raw gzip-compressed CSV, which is NOT splittable and forces a single task to read an entire file) — this is one of Parquet's underrated practical advantages: Spark can parallelize reading of a single large Parquet file's row groups across many tasks regardless of codec.

---

## 3. Column pruning

**Column pruning** = Spark reads only the column chunks actually referenced by your query, skipping the bytes of unused columns entirely at the storage layer.

```python
wide_df = spark.range(0, 1_000_000) \
    .withColumn("a", F.col("id")) \
    .withColumn("b", F.col("id") * 2) \
    .withColumn("c", F.lit("unused_but_present"))
wide_df.write.mode("overwrite").parquet("/tmp/wide")

# Only 'a' is read off disk — 'b' and 'c' column chunks are never touched
narrow = spark.read.parquet("/tmp/wide").select("a")
narrow.explain()   # look for "ReadSchema" in the physical plan — confirms only 'a' is read
```

Look at `.explain()` output — the `FileScan parquet` line shows a `ReadSchema` listing only the columns actually needed. This is automatic with Parquet/ORC (columnar formats) but does **not** apply to row-major formats like CSV/JSON, where the whole row must be parsed regardless of which columns you select.

**Edge case:** column pruning only helps if it happens **before** an expensive operation needs all columns anyway (e.g., `select("a").filter(F.col("b") > 0)` still needs to read `b` too, because the filter references it — Spark's optimizer correctly includes any column touched anywhere in the plan, not just the final `select`).

---

## 4. Predicate pushdown

**Predicate pushdown** = filter conditions (`WHERE`/`.filter()`) are pushed down to the storage/file-reading layer, so entire row groups (or even whole files, in a partitioned dataset) can be **skipped without ever being decompressed or scanned**, using the min/max statistics stored in the Parquet footer (§1.2).

```python
df = spark.read.parquet("/tmp/wide")
filtered = df.filter(F.col("a") > 900_000)
filtered.explain()
# Look for "PushedFilters: [GreaterThan(a,900000)]" in the physical plan
```

If `a`'s min/max range for a given row group is, say, `[0, 500000]`, and the filter is `a > 900000`, Spark skips that **entire row group** without reading a single byte of actual column data from it — pure metadata-based skipping.

### 4.1 What breaks predicate pushdown

- **Wrapping the column in a function/UDF** before filtering: `df.filter(F.upper(F.col("name")) == "ASHA")` — the engine generally cannot push `upper(name) == 'ASHA'` down as a simple min/max range check the way it can `name == 'Asha'`. Filter on raw columns when possible; compute derived columns *after* filtering.
- **Python UDFs** almost never get pushed down — they're opaque black boxes to the optimizer. Prefer built-in `functions` (`F.col`, `F.when`, etc.) which the Catalyst optimizer understands.
- **OR conditions across different files/sources** can limit how effectively pushdown applies compared to AND conditions.
- Verify actual pushdown by reading `.explain()` output — **don't assume** a filter is pushed down; the `PushedFilters` line in the physical plan is the ground truth. An empty `PushedFilters: []` means nothing was pushed.

---

## 5. Partitioned datasets (directory-based partitioning)

Not to be confused with **DataFrame partitions** (in-memory task-level splits) — this is **on-disk directory partitioning** by column value, e.g., Hive-style layout:

```
sales/
 ├── year=2024/
 │    ├── month=01/
 │    │    └── part-00000.snappy.parquet
 │    └── month=02/
 └── year=2025/
      └── month=01/
```

```python
df = spark.range(0, 100).withColumn("year", F.lit(2024)).withColumn("month", (F.col("id") % 12) + 1)
df.write.mode("overwrite").partitionBy("year", "month").parquet("/tmp/sales_partitioned")

# Reading with a filter on the partition column enables "partition pruning"
result = spark.read.parquet("/tmp/sales_partitioned").filter(F.col("month") == 3)
result.explain()
# "PartitionFilters: [isnotnull(month), (month = 3)]" — Spark lists only matching directories, never opens the others
```

**Partition pruning** happens at the **file-listing level**, before any file is even opened — even cheaper than row-group-level predicate pushdown, because non-matching directories aren't touched at all.

### 5.1 Choosing partition columns — the classic trade-offs

| Choice | Consequence |
|---|---|
| Low-cardinality column (e.g., `year`, `country`, `status`) | Good — few, reasonably large partition directories |
| High-cardinality column (e.g., `user_id`, `timestamp` to the second) | **Bad** — explodes into millions of tiny directories/files → small-files problem (§6), terrible metadata overhead, slow listing |
| Column rarely used in filters | Wasted — partitioning only helps if downstream queries actually filter on that column |
| Multiple partition columns (`year`, `month`, `day`) | Fine in moderation, but each additional level multiplies directory count — watch cardinality of the *combination*, not just each column individually |

**Edge case:** `partitionBy` columns are **removed from the actual Parquet file's schema/data** and encoded purely in the directory path — when you read it back, Spark reconstructs them from the path. This means their value **can't be null in the usual sense**; Spark encodes nulls as a special `__HIVE_DEFAULT_PARTITION__` directory name, which can cause confusing behavior in downstream tools that aren't Spark-aware if they read the raw files directly.

---

## 6. File sizing & the small files problem

### 6.1 Why small files are bad

Every file (regardless of size) costs Spark (and the underlying filesystem/object store like S3) **fixed per-file overhead**: opening a connection, reading footer metadata, scheduling a task. If you have millions of tiny files instead of a reasonable number of larger ones:
- Driver spends excessive time just **listing** files before any actual work starts.
- Each tiny file often becomes its own task — task-scheduling overhead dominates actual compute time.
- Cloud object stores (S3, ADLS, GCS) charge/throttle per-request, so many small reads can be slower AND more expensive than fewer large reads.

**Rule of thumb commonly used in practice:** target Parquet file sizes in the **~128MB–1GB range** (varies by workload/team), and avoid files under a few MB unless the dataset itself is tiny.

### 6.2 How you end up with too many small files

```python
# BAD: writing with too many partitions relative to data size
small_df = spark.range(0, 1000)  # tiny amount of data
small_df.repartition(200).write.parquet("/tmp/tiny_files")  # creates 200 files for 1000 rows!
```
Each Spark write task writes (at least) one file per output directory. If your DataFrame has 200 in-memory partitions but only 1000 rows total, you get 200 mostly-empty files.

### 6.3 Fixing it: `coalesce` vs `repartition` before writing

```python
# coalesce: reduces partition count WITHOUT a full shuffle (merges adjacent partitions) — cheaper
small_df.coalesce(4).write.parquet("/tmp/coalesced_output")

# repartition: full shuffle, can increase OR decrease partition count, more even distribution
small_df.repartition(4).write.parquet("/tmp/repartitioned_output")
```

| | `coalesce(n)` | `repartition(n)` |
|---|---|---|
| Shuffle? | No (merges existing partitions) | Yes (full shuffle) |
| Can increase partition count? | No — only reduces | Yes, either direction |
| Result balance | Can be uneven (just merges neighbors) | Even distribution across n partitions |
| Cost | Cheap | Expensive (network shuffle) |
| Best for | Reducing files right before a write, when you don't need perfect balance | When you need genuinely balanced partitions, e.g., before a wide join, or when increasing partition count |

### 6.4 `repartition(col)` and `maxRecordsPerFile` — more precise control

```python
# repartition by a column — good when you also want data co-located by that key on write
df.repartition("year", "month").write.partitionBy("year", "month").parquet("/tmp/out")

# cap the max number of rows per output file directly — avoids guessing partition count
df.write.option("maxRecordsPerFile", 500_000).parquet("/tmp/out")
```

### 6.5 Compaction of existing small files

If you already have a small-files problem in an existing dataset, the standard fix is a **compaction job**: read the whole (or per-partition) dataset, `coalesce`/`repartition` to a sane number, and rewrite it.
```python
df = spark.read.parquet("/tmp/tiny_files")
df.coalesce(4).write.mode("overwrite").parquet("/tmp/tiny_files_compacted")
```
(On Databricks specifically, this is what `OPTIMIZE` on a Delta table automates — see §11.)

---

## 7. Schema evolution concepts

Real datasets change shape over time: new columns get added, sometimes columns are removed, occasionally types change. "Schema evolution" is how Spark/Parquet handle reading data that spans multiple schema versions.

### 7.1 Adding columns over time

```python
df1 = spark.createDataFrame([(1, "Asha")], ["id", "name"])
df1.write.mode("overwrite").parquet("/tmp/evolve/batch1")

df2 = spark.createDataFrame([(2, "Ravi", "Hyderabad")], ["id", "name", "city"])
df2.write.mode("overwrite").parquet("/tmp/evolve/batch2")

# Reading both directories together with mergeSchema
merged = spark.read.option("mergeSchema", "true").parquet("/tmp/evolve/batch1", "/tmp/evolve/batch2")
merged.printSchema()
merged.show()
```
```
+---+----+---------+
| id|name|     city|
+---+----+---------+
|  1|Asha|     null|   <- city didn't exist in batch1, filled with null
|  2|Ravi|Hyderabad|
+---+----+---------+
```

**Without** `mergeSchema=true` (the default is `false`), Spark reads using only **one** file's schema (typically the first file it happens to pick) and will either silently drop the extra column from other files or throw an error, depending on which schema "wins" — inconsistent and dangerous. Always be explicit about `mergeSchema` for evolving datasets.

**Edge case / performance cost:** `mergeSchema=true` requires Spark to **read the footer of every single file** to reconcile schemas before any actual query runs — on a dataset with thousands of files, this can be a significant, easy-to-miss upfront cost. In practice, for frequently-evolving production tables, **Delta Lake** (§11) tracks schema centrally in a transaction log instead, avoiding this per-query footer-scanning cost entirely.

### 7.2 What schema evolution does NOT safely handle

- **Type changes** (e.g., a column was `IntegerType`, later files have `StringType` for the same column name) — this generally causes a read error or requires an explicit cast; Parquet does not silently reconcile incompatible types.
- **Renaming a column** — Parquet has no concept of "this used to be called X, now it's Y"; from Spark's point of view a rename is "old column disappeared, new column appeared," and old data will show `null` for the renamed column unless you handle it explicitly (e.g., via a view, an ETL rename step, or column mapping features in Delta Lake).
- **Reordering columns** is generally safe since Parquet matches by column *name*, not position — but don't rely on position-based assumptions in downstream code.

---

## 8. JDBC reads — pulling data from relational databases

JDBC lets Spark read from/write to traditional databases (PostgreSQL, MySQL, SQL Server, Oracle, etc.) via a JDBC driver JAR on the classpath.

> **Local setup note:** you need the specific database's JDBC driver `.jar` available (e.g., `postgresql-42.7.x.jar`), added via `--jars` or `spark.jars.packages` at SparkSession creation. Examples below assume a Postgres instance reachable at `localhost:5432` with a table `public.orders` — adjust connection details to whatever you actually have running locally (e.g., via Docker).

```python
spark = SparkSession.builder \
    .appName("JDBCGuide") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
    .getOrCreate()

jdbc_url = "jdbc:postgresql://localhost:5432/mydb"
props = {"user": "myuser", "password": "mypassword", "driver": "org.postgresql.Driver"}

# Simple single-connection read (no parallelism across partitions)
df = spark.read.jdbc(url=jdbc_url, table="public.orders", properties=props)
```

### 8.1 The parallel-read problem: why a plain JDBC read doesn't scale

By default, a JDBC read uses **exactly one connection and one task** — the entire table is pulled through a single database connection sequentially. For anything beyond a small table, this is slow and doesn't use Spark's parallelism at all. To parallelize, you tell Spark how to **split the table into ranges** that multiple tasks can read concurrently via separate connections.

```python
df_parallel = spark.read.jdbc(
    url=jdbc_url,
    table="public.orders",
    column="order_id",        # must be a numeric/date/timestamp column, ideally indexed
    lowerBound=1,
    upperBound=1_000_000,
    numPartitions=10,
    properties=props
)
```

### 8.2 What each parameter actually does

| Parameter | Meaning | Practical guidance |
|---|---|---|
| `partitionColumn` (`column`) | The column used to split the table into ranges | Must be **numeric, date, or timestamp**. Ideally an indexed column (e.g., primary key) so each range-scan is efficient on the DB side. |
| `lowerBound` | The minimum value used to compute range boundaries | **This is NOT a row filter** — rows below this value are still included, just lumped into the first partition's range along with everything below it. |
| `upperBound` | The maximum value used to compute range boundaries | Same caveat — NOT a filter; rows above this are lumped into the last partition. |
| `numPartitions` | Number of parallel connections/tasks | Also caps how many query fragments run concurrently — this is your main lever for both read parallelism AND for not overwhelming the source database. |

**Critical edge case:** `lowerBound`/`upperBound` are used **only to calculate partition boundary math** — they do **not** filter which rows come back. If your actual `order_id` values range from 1 to 5,000,000 but you specify `lowerBound=1, upperBound=1_000_000, numPartitions=10`, Spark computes 10 equal-width ranges within `[1, 1_000_000]` (~100,000 each), but the **last partition's WHERE clause is effectively `order_id >= 900_000`** with no upper limit — meaning it will pull in ALL rows from 900,000 to 5,000,000, becoming a massive, unbalanced partition while the other 9 partitions handle tiny slices. Always set `lowerBound`/`upperBound` to reflect the table's **actual min/max**, e.g., by first running `SELECT MIN(order_id), MAX(order_id) FROM orders` and feeding those values in.

```python
# Better: derive actual bounds first
bounds = spark.read.jdbc(jdbc_url, "(SELECT MIN(order_id) as mn, MAX(order_id) as mx FROM orders) t", properties=props).first()
df_parallel = spark.read.jdbc(
    url=jdbc_url, table="public.orders", column="order_id",
    lowerBound=bounds["mn"], upperBound=bounds["mx"], numPartitions=10, properties=props
)
```

### 8.3 Reading a query instead of a whole table

```python
query = "(SELECT order_id, customer_id, total FROM orders WHERE status = 'shipped') AS sub"
df_query = spark.read.jdbc(url=jdbc_url, table=query, properties=props)
```
Wrapping in parentheses with an alias (`AS sub`) is required syntax — Spark treats it as a subquery pushed to the database, so filtering/column selection happens on the DB side rather than pulling the whole table into Spark first.

### 8.4 `fetchsize` — controlling read-side batching

```python
props_with_fetch = dict(props)
props_with_fetch["fetchsize"] = "10000"   # rows fetched per round-trip from DB to driver/executor
df = spark.read.jdbc(url=jdbc_url, table="public.orders", properties=props_with_fetch)
```
`fetchsize` controls how many rows the JDBC driver buffers per network round-trip **within a single partition's read**. Default is often very low (e.g., 10 for some drivers like Oracle's default), which causes excessive round-trips for large partitions. Setting it explicitly higher (e.g., 1,000–10,000+) is one of the single biggest, most commonly-missed JDBC read performance fixes — but too high a value can cause driver/executor memory pressure since more rows are buffered client-side per fetch.

---

## 9. JDBC writes

```python
df.write.jdbc(url=jdbc_url, table="public.orders_copy", mode="overwrite", properties=props)
```

### 9.1 `batchsize` — controlling write-side batching

```python
props_with_batch = dict(props)
props_with_batch["batchsize"] = "5000"    # rows per INSERT batch
df.write.jdbc(url=jdbc_url, table="public.orders_copy", mode="append", properties=props_with_batch)
```
`batchsize` (default 1000) controls how many rows are grouped into a single batched `INSERT` statement per round-trip. Too small = many round-trips, slow. Too large = larger transactions, more memory pressure on both Spark and the target DB, and larger blast radius if a batch fails partway.

### 9.2 Write modes and their JDBC-specific behavior

| `mode` | Behavior |
|---|---|
| `"append"` | INSERTs new rows into the existing table |
| `"overwrite"` | By default, **drops and recreates the table** (schema is inferred fresh from the DataFrame) — this can lose manually-added indexes, constraints, grants, etc., unless you set `.option("truncate", "true")` to instead just `TRUNCATE` and keep the existing table structure |
| `"error"` / `"errorifexists"` (default) | Fails if the table already exists |
| `"ignore"` | Silently does nothing if the table already exists |

```python
df.write.option("truncate", "true").jdbc(url=jdbc_url, table="public.orders_copy", mode="overwrite", properties=props)
```

### 9.3 Parallelism on write, and why it can be dangerous

Just like reads, writes happen in parallel across DataFrame partitions — each Spark task opens its own DB connection and writes its slice concurrently. This is good for throughput but can:
- **Overwhelm the target database** with too many simultaneous connections (this is a very common production incident — "why did the OLTP database fall over during the nightly Spark export").
- Cause **partial-write inconsistency**: JDBC writes are NOT transactional across the whole DataFrame — each task commits its own batches independently, so a failure partway through leaves some partitions written and others not, with no automatic all-or-nothing rollback across tasks.

**Mitigation:** explicitly control the number of partitions (and therefore connections) before writing:
```python
df.coalesce(4).write.jdbc(url=jdbc_url, table="public.orders_copy", mode="append", properties=props)
```
Coordinate this number with what the target database can actually tolerate — check its `max_connections` setting and existing load.

### 9.4 Connection considerations, generally

- **Connection pooling isn't automatic** across Spark tasks/executors — each task/partition typically opens its own fresh JDBC connection; there's no shared pool by default across the cluster. High `numPartitions` = high concurrent connection count.
- **Firewall/network access**: executors (not just the driver) need network access to the database — in cluster deployments (as opposed to local mode where driver and "executors" share the machine), this is a common setup gotcha: the driver can reach the DB, but worker nodes can't.
- **Credentials in `properties`** are plain-text in your code/notebook — for production, prefer secret management (Databricks secrets, environment variables, a secrets manager) instead of hardcoding `user`/`password`.
- **Predicate pushdown works for JDBC too**, similarly to Parquet: filters and even aggregations can sometimes be pushed into the SQL sent to the database (visible via `.explain()`), reducing data transferred — but this depends on the specific JDBC dialect/driver's capabilities, and complex expressions or UDFs will not push down.
- **Isolation level / read consistency**: Spark's parallel range-based reads issue **separate queries per partition, not one consistent snapshot transaction** — if the source table is being actively written to while Spark reads it, different partitions can reflect the table at slightly different points in time, leading to subtle inconsistency. For a consistent read, consider reading from a replica frozen at a point in time, or a database that supports true snapshot isolation across separate connections.

---

## 10. Avro awareness

Avro is a **row-based**, schema-embedded binary format, common in streaming/Kafka pipelines and as an interchange format, less common as an analytical *storage* format compared to Parquet.

```python
# Requires the spark-avro package (built-in as a Spark module since Spark 2.4+, may need
# --packages org.apache.spark:spark-avro_2.12:<spark-version> depending on your install)
df.write.format("avro").mode("overwrite").save("/tmp/demo_avro")
avro_df = spark.read.format("avro").load("/tmp/demo_avro")
avro_df.show()
```

### 10.1 Avro vs Parquet — when each is the right choice

| | Avro | Parquet |
|---|---|---|
| Layout | Row-based | Columnar |
| Best for | Write-heavy, streaming, record-by-record processing (e.g., Kafka messages), full-row reads | Read-heavy analytics, selecting subsets of columns, aggregations over large datasets |
| Schema | Embedded in every file, schema evolution is a first-class, well-defined feature (with explicit compatibility rules: backward/forward/full) | Schema evolution handled more manually (`mergeSchema`, or centrally via Delta Lake) |
| Compression/pruning benefits | None (row-based — reading any field means reading the whole row) | Column pruning + predicate pushdown, as covered above |
| Typical use case | Kafka topic payloads, event-sourcing logs, data interchange between systems with evolving schemas | Data lake / warehouse tables meant for querying and analytics |

**Practical rule of thumb:** Avro for **data in motion** (streaming ingestion, message queues) and as a landing/staging format; Parquet for **data at rest** meant to be queried repeatedly and analytically. Many pipelines explicitly convert Avro (from Kafka) into Parquet (for the analytical data lake) as an early ETL step for exactly this reason.

### 10.2 Avro schema evolution rules (why it's more formal than Parquet's)

Avro defines explicit compatibility types when a **reader schema** differs from a **writer schema**:
- **Backward compatible**: new schema can read data written with an old schema (e.g., adding a field **with a default value** is backward compatible; readers using the new schema can still parse old records by falling back to the default).
- **Forward compatible**: old schema can read data written with a new schema.
- **Full compatible**: both directions hold.

This formalism is why Avro pairs so naturally with **schema registries** (e.g., Confluent Schema Registry in Kafka ecosystems) — every message can be validated against explicit compatibility rules before being allowed to publish, which Parquet (no registry concept, schema is just "whatever this file says") doesn't natively provide.

---

## 11. Databricks-specific notes (Delta Lake, since it's the dominant format there)

While this guide is Parquet/JDBC/Avro-focused (the OSS formats), on Databricks the default recommended table format is **Delta Lake**, which is built *on top of* Parquet and directly addresses several pain points above:

- **`OPTIMIZE table_name`** — compacts small files automatically (the manual `coalesce`+rewrite from §6.5, done for you, with intelligent bin-packing).
- **`OPTIMIZE table_name ZORDER BY (col)`** — co-locates related data across files for a given column (beyond simple directory partitioning), improving predicate pushdown/file-skipping for columns that aren't practical to use as full directory partitions (e.g., high-cardinality columns).
- **Schema evolution is transaction-log-based** — `mergeSchema`/`overwriteSchema` options on Delta writes update a central log instead of requiring `mergeSchema=true` footer-scanning across every file on every read (§7.1's performance caveat goes away).
- **`VACUUM`** — cleans up old file versions after updates/deletes (Delta keeps old Parquet files around to support time travel until vacuumed).
- **JDBC to Delta is indirect** — Delta tables aren't queried over JDBC directly by Spark; JDBC is for external relational databases as sources/sinks, while Delta is Spark's own storage layer. (Databricks SQL Warehouses do expose their own separate JDBC endpoint for BI tools, which is a different concept.)
- **Auto Loader (`cloudFiles` format)** — a Databricks-specific incremental file ingestion mechanism that discovers new files (Parquet, Avro, JSON, CSV, etc.) landing in cloud storage without needing to reprocess a whole directory each time, using cloud-native notification services under the hood — directly relevant if your I/O involves continuously arriving files.

---

## 12. Consolidated "gotchas" table (quick revision)

| Situation | Common mistake | Correct behavior / fix |
|---|---|---|
| Filtering after a UDF/function wraps the column | Assuming predicate pushdown still applies | It usually doesn't — filter on raw columns before transforming |
| Partitioning by a high-cardinality column | Expecting faster queries | Explodes into a small-files problem instead — pick low-cardinality partition columns |
| Writing a small DataFrame with many partitions | Ending up with hundreds of tiny files | `coalesce()` (or set `maxRecordsPerFile`) before writing |
| Reading multi-schema Parquet directories | Assuming Spark merges schemas automatically | Default `mergeSchema=false` — must set explicitly, and know it costs a footer scan of every file |
| JDBC `lowerBound`/`upperBound` | Treating them as row filters | They only shape partition range math — set them to the table's real min/max or ranges skew badly |
| JDBC default read | Assuming it's parallel automatically | Single connection/task unless `column`/`lowerBound`/`upperBound`/`numPartitions` are all set |
| JDBC `fetchsize`/`batchsize` | Leaving at driver defaults | Often far too small (e.g., 10) for large transfers — set explicitly for real throughput |
| JDBC `overwrite` mode | Expecting the table to just be refreshed | Default DROPS and recreates the table (loses indexes/constraints) unless `truncate=true` is set |
| JDBC parallel writes | Not considering the target DB's connection limits | Can overwhelm an OLTP database — `coalesce()` before writing and coordinate with DB capacity |
| Choosing Avro for a queryable data lake | Expecting Parquet-like scan performance | Avro is row-based — no column pruning/pushdown benefit for analytical queries |
| Compressed CSV files | Assuming parallel reads like Parquet | Gzip-compressed CSV is NOT splittable — forces single-task reads per file, unlike Parquet's codecs |

---

## 13. Suggested practice exercise

On your local Spark (with a local Postgres/MySQL via Docker for the JDBC parts, optional):
1. Write a few million synthetic rows to Parquet with a deliberately high-cardinality partition column (e.g., a UUID) and observe the resulting file count — then rewrite it partitioned by a low-cardinality column instead and compare.
2. Run a filtered query on both layouts and compare `.explain()` output for `PartitionFilters` and `PushedFilters`.
3. Deliberately create a small-files scenario with `repartition(200)` on a small DataFrame, then fix it with `coalesce`.
4. Write two Parquet batches with slightly different schemas (extra column in the second) and read them together with and without `mergeSchema`.
5. If you have a local database available, do a JDBC read with intentionally wrong `lowerBound`/`upperBound` (too narrow) and inspect the resulting partition sizes/skew via the Spark UI, then fix it using the table's actual min/max.

This exercise makes the file-layout and JDBC-parallelism concepts concrete rather than theoretical.
