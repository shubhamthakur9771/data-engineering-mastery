# Module A8 — Reading, Writing & File Format Handling
### PART 1 of 2

> **Roadmap position:** Basic → A8 (last Basic module before Intermediate I1–I10)
> **Purpose:** Handle the real-world variety of file formats and folder layouts you'll actually ingest.
> **Conventions used:** RG `rg-adf-learning`, ADF `adf-learning-dev`, Storage `stadflearningdev`, naming `PL_/DS_/LS_/DF_/TR_`, branch `feature/a8-file-formats`.

---

## 0. MODULE START — Resources, Git, Datasets

### 0.1 New Azure resources needed for A8
Good news — **A8 needs zero new Azure services.** You already have everything from prior modules:

| Resource | Needed? | Why |
|---|---|---|
| `rg-adf-learning` | Already exists | No change |
| `adf-learning-dev` | Already exists | No change |
| `stadflearningdev` (ADLS Gen2) | Already exists | We'll just add new containers/folders under it |
| Databricks | ❌ Not yet | Only required from I4+ |
| Azure SQL DB | ❌ Not needed this module | Every subtopic here is file→file or file→binary |

**Action required:** create two new containers (or folders, if you prefer a flat container) in `stadflearningdev` for this module's raw and curated zones. This is free — ADLS Gen2 containers cost nothing until you store data, and the volumes here are tiny (a few KB–MB).

Portal steps:
1. Storage account `stadflearningdev` → **Containers** (left nav, under Data storage) → **+ Container**.
2. Name: `raw` (skip if it already exists from a previous module — we'll just namespace inside it).
3. Inside `raw`, create the folder path `a8/` (you can create folders on the fly during upload, or via **Storage browser → raw → + Add Directory**).
4. Repeat to ensure a `curated/a8/` path exists for module outputs.

No SKU changes, no billing warning needed — Gen2 storage in LRS/hot tier at these volumes is pennies (< ₹1/month for a few MB) and is already provisioned from earlier modules.

### 0.2 Git — branch setup for this module
Run these locally in your cloned repo:

```bash
git checkout main
git pull origin main
git checkout -b feature/a8-file-formats
```

**Restoring prior state:** A8 does not depend on any pipeline/dataset from A1–A7 being live in the ADF Studio canvas — but if you deleted your Linked Service to `stadflearningdev` after a previous module's cleanup, recreate it now:

- ADF Studio → **Manage** → **Linked services** → **+ New** → **Azure Data Lake Storage Gen2** → name `LS_ADLS_stadflearningdev` → auth via **Account key** or **Managed Identity** (prefer Managed Identity if your storage account has "Storage Blob Data Contributor" role assigned to the ADF's system-assigned identity — this is the production-correct pattern and what an interviewer expects you to say) → point to `stadflearningdev`.

If you have prior module JSON checked into `/modules/`, and you deleted the actual ADF pipelines from the Studio, you can re-import them via **ADF Studio → Manage → ARM template → Import** using the exported template from that module's folder. Not required for A8 specifically, but good practice to confirm your Git-mode is correctly attached to `adf-learning-dev` before starting (Manage → Git configuration → confirm repo/branch).

### 0.3 Dataset strategy for A8
Because this module is about **format mechanics**, not business logic, I'm using **Option (a): tiny inline sample datasets** for every subtopic except one, where a public dataset is more realistic. Reasons stated per subtopic below. Small files also mean your debug/pipeline runs finish in seconds and cost near-zero.

Where a public dataset is used (wildcard/incremental section, Part 2), I'll give exact name, link, size, and upload path.

---

## SUBTOPIC 1 — DelimitedText Format Options

### 1. WHAT
`DelimitedText` is ADF's dataset/format type for row-and-column text files where fields are separated by a character — CSV (comma), TSV (tab), pipe-delimited, etc. It is the single most common ingestion format you'll meet in real pipelines because every legacy system, every "export to Excel/CSV" button, and most flat-file vendor feeds land here.

### 2. WHY
Production systems rarely emit Parquet natively — ERPs, mainframes, SFTP drops from partners, and manual business-user exports almost always give you delimited text. You need to know every option because malformed delimited files (wrong encoding, embedded commas, no header) are the #1 cause of "pipeline works in dev, breaks in prod" tickets for junior data engineers.

### 3. WHERE ELSE it applies
- Synapse pipelines (identical engine).
- Databricks `spark.read.csv()` — the same concepts (quote char, escape char, header) map 1:1 to Spark's CSV reader options.
- SSIS Flat File Connection Manager (same concepts, older tooling).
- Any ETL tool (Informatica, Talend, Fivetran) — "delimiter, quote, escape, encoding, header row" is a universal vocabulary.

### 4. HOW — step by step in ADF Studio
**Create the dataset:**
1. ADF Studio → **Author** (pencil icon) → **Datasets** → **+** → **New dataset**.
2. Search/select **Azure Data Lake Storage Gen2** → Continue.
3. Format: **DelimitedText** → Continue.
4. Set name: `DS_DelimitedText_A8_Sample` (per your `DS_` convention).
5. Linked service: `LS_ADLS_stadflearningdev`.
6. File path: browse to `raw/a8/delimited/` or type it manually.
7. **First row as header**: toggle ON if your file has column names in row 1 (it usually does).
8. Import schema: choose **From connection/store** (only works if the file already exists at that path — upload the sample first, see §Dataset below) or **None** (define later) or **From sample file**.
9. Click **OK**.

**Configure format options** (Dataset → **Connection** tab, or in a Copy Activity's Source/Sink tab under "Open" on the dataset):
| Option | Where in UI | What it controls | Typical prod value |
|---|---|---|---|
| Column delimiter | Connection tab, dropdown | `,` `Tab` `Pipe` `Semicolon` or **Custom** (type any char/multi-char) | `,` for CSV, custom `\|` for pipe files |
| Row delimiter | Connection tab | `\n`, `\r\n`, or Default (auto-detect) | Default, unless mainframe files use `\r` only |
| Encoding | Connection tab | UTF-8, UTF-16, Windows-1252, etc. | **UTF-8** default; Windows-1252 needed for legacy Excel exports with special chars (₹, é) |
| Escape character | Connection tab | Char used to escape a quote inside quoted text | `\` or none |
| Quote character | Connection tab | Char wrapping fields containing the delimiter | `"` (double quote) — almost always |
| First row as header | Connection tab, toggle | Whether row 1 becomes column names vs `Prop_0`, `Prop_1`... | ON for business files |
| Null value | Connection tab | String literal to interpret as SQL NULL | empty string, or `NULL`, or `\N` (MySQL exports) |
| Compression type | Connection tab | none / gzip / bzip2 / deflate / ZipDeflate / snappy | covered fully in Subtopic on Compression (Part 2) |
| Max rows/columns | Preview data pane | just for the UI preview, not the actual read | n/a |

**In a Copy Activity source (Source tab, not just dataset-level):**
- **Compression type** can be overridden at the activity level even if the dataset says "none" — useful for parameterized datasets that sometimes receive `.csv` and sometimes `.csv.gz`.
- **Wildcard file path / recursive** live here too (fully covered in Part 2).

**Sample dataset (inline, Option a — chosen because 15 rows is enough to demonstrate every delimiter/quote/encoding edge case without needing a "real" business dataset):**

Save this as `orders_sample.csv` and upload to `raw/a8/delimited/orders_sample.csv` (Storage browser → raw/a8/delimited → Upload):

```csv
OrderID,CustomerName,City,Amount,Notes
1001,"Sharma, Raj",Hyderabad,4599.50,"First order, priority"
1002,Divya Patel,Pune,1200.00,
1003,"O'Neil, Mark",Chennai,899.99,"Damaged box, replaced"
1004,Aditi Rao,Bengaluru,\N,No amount captured
1005,"Singh ""VIP"" Kunal",Delhi,15000.00,Escaped quote test
```

This single file forces you to configure: quote char (`"`), escape char (`"` doubled, i.e. `""` — the CSV standard escape), embedded delimiter inside quotes (`Sharma, Raj`), and a null-token (`\N`).

**Upload steps (Azure Portal):**
1. Storage account `stadflearningdev` → Containers → `raw` → navigate/create `a8/delimited/`.
2. **Upload** → select the file → Upload.

### 5. EDGE CASES & gotchas
- **BOM (Byte Order Mark):** Files saved from Excel on Windows often carry a UTF-8 BOM. ADF's default UTF-8 reader usually handles it, but if you see a mangled first column name like `ï»¿OrderID`, that's an un-stripped BOM — switch encoding or pre-process.
- **Trailing delimiter / ragged rows:** A row with fewer/more columns than the header causes either silent NULLs or a schema mismatch error downstream, depending on sink. Always test with a deliberately "dirty" row like the sample above.
- **Doubled quotes vs backslash escape mismatch:** If the source system escapes quotes with `\"` (backslash) instead of the CSV-standard `""`, ADF's DelimitedText parser will NOT auto-detect this — you must set escape character to `\` explicitly, or rows corrupt silently.
- **Encoding mismatches** are the single most common "why do I see garbage characters" support ticket — always check source system's default encoding (SAP exports are often Windows-1252 or ISO-8859-1, not UTF-8).
- **Header inference is greedy:** if "First row as header" is ON but the file actually starts with a blank line or a title row ("Report generated on..."), your column names become garbage. Always preview before publishing.
- **Quotas/limits:** No hard row/column limit in DelimitedText copy, but extremely wide files (1000+ columns) slow schema mapping in the UI; extremely large single files (>few GB) should use partitioned reads instead of a single Copy Activity for performance.
- **Interview angle:** "How does ADF handle a CSV where a text field itself contains a comma?" → Answer: quote character wraps it; ADF's parser is quote-aware, splits only on delimiters outside quotes.

---

## SUBTOPIC 2 — JSON Format & Hierarchical Mapping

### 1. WHAT
JSON format lets ADF read/write JSON documents — either a single JSON object, an array of objects, or JSON Lines (one JSON object per line, `.jsonl`). "Hierarchical mapping" refers to how ADF's Copy Activity or Data Flow flattens nested JSON (objects-in-objects, arrays-in-objects) into tabular columns, or conversely writes tabular data back out as nested JSON.

### 2. WHY
APIs (REST, Cosmos DB, MongoDB, Application Insights, web analytics platforms) almost universally emit JSON, and it is almost always nested (a customer object containing an array of orders, each order containing an array of line items). Relational sinks (SQL DB, Synapse, Delta tables) are flat/tabular, so you need to know exactly how to "unroll" nested structures — this is a daily task, not a rare one.

### 3. WHERE ELSE it applies
- Cosmos DB connector (native JSON documents).
- REST API / HTTP connector responses.
- Event Hub / Kafka message payloads (often JSON).
- Databricks `spark.read.json()` and `explode()` for arrays — identical conceptual model to ADF's "Array" cross-apply pattern in Data Flows.
- Log Analytics / Application Insights export pipelines.

### 4. HOW — step by step in ADF Studio

**A. Simple case — Copy Activity JSON→SQL/flat sink (auto-flatten via schema mapping):**
1. Author → Datasets → **+** → Azure Data Lake Storage Gen2 → **JSON** format → Continue.
2. Name `DS_JSON_A8_Customers`, linked service `LS_ADLS_stadflearningdev`, path `raw/a8/json/customers.json`.
3. In a Copy Activity, Source = this dataset. **File pattern**: choose **Set of objects** (each line/element is one JSON doc) vs **Single document** (whole file is one array/object) — this dropdown is under Source → **File pattern**.
4. Go to **Mapping** tab → **Import schemas**. ADF will detect nested arrays and, for a *tabular* sink, offer a **Collection reference** dropdown — pick the array path (e.g. `$.orders`) to make ADF cross-apply (one output row per array element, repeating parent fields).

**B. Full control — Data Flow with Flatten transformation (the production-correct way for deep nesting):**
1. Author → Data flows → **+ Data flow** → name `DF_A8_JsonFlatten`.
2. Add **Source** → dataset = the JSON dataset above → in **Source Options**, confirm **Document Form**: `Single document`, `Document per line`, or `Array of documents` (must match your actual file shape — wrong choice = parse error or 1-row-of-garbage).
3. In **Projection** tab, click **Import projection** to detect the nested schema — you will see complex types shown as `(struct)` or `(array)`.
4. Add a **Flatten** transformation (+ next to source) → **Unroll by**: pick the array (e.g. `orders`). This is ADF's equivalent of Spark's `explode()`.
5. Map the flattened output columns (parent fields + the now-flattened array fields) in **Mapping** tab.
6. Add **Sink** (e.g. Delimited or Parquet) → map final columns.

**C. Writing nested JSON out (flat→JSON):** In a sink JSON dataset, ADF will nest columns back into objects if you use a Data Flow **Derived Column**/**Select** with dot-notation naming, or you can build the structure explicitly with the **Flatten (inverse) = "Parse"/"Stringify"** pattern using a `Derived Column` with an expression like `toString(complexColumn)`. Realistically, for A8 you only need to demonstrate flat→nested minimally; deep JSON *construction* is more of an I-series (transformation) topic — flag this for I-series revisit.

**Sample dataset (inline, Option a — nested JSON is small and self-contained, no public dataset needed to demonstrate the concept):**

Save as `customers.json`, upload to `raw/a8/json/customers.json`:

```json
[
  {
    "customerId": "C001",
    "name": "Ananya Verma",
    "city": "Hyderabad",
    "orders": [
      { "orderId": "O-9001", "amount": 2500, "items": ["Pen", "Notebook"] },
      { "orderId": "O-9002", "amount": 799,  "items": ["Mouse"] }
    ]
  },
  {
    "customerId": "C002",
    "name": "Rohit Nair",
    "city": "Kochi",
    "orders": [
      { "orderId": "O-9003", "amount": 15999, "items": ["Monitor", "Cable", "Stand"] }
    ]
  }
]
```

### 5. EDGE CASES & gotchas
- **Document Form mismatch is the #1 JSON error**: if the file is a JSON array `[ {...}, {...} ]` but you set Document Form = "Document per line", ADF throws a parse error immediately. If it's actual JSON Lines (`{...}\n{...}\n{...}`, no enclosing brackets/commas), you must set **Array of documents = false / Document per line = true**.
- **Deeply nested arrays-of-arrays** (array inside array inside object) require **multiple chained Flatten transformations** — one Flatten unrolls one level only.
- **NULL/missing keys across records** (schema drift within the same file — record 1 has `"discount"`, record 2 doesn't) — ADF's schema-drift handling (see dedicated subtopic, Part 2) applies here; without `allowSchemaDrift: true` in the Data Flow source, missing-key records may error or silently produce nulls depending on validateSchema setting.
- **Numbers vs strings ambiguity**: JSON numbers with leading zeros or very large integers (>2^53) can lose precision when auto-typed as `double` — explicitly cast to `string` or `decimal` in Projection if you're moving IDs.
- **Cross-apply explosion**: flattening a customer with 500 orders each with 20 line items produces 10,000 output rows from 1 input row — always sanity-check row-count multiplication before running on real volumes; this is a classic "why did my pipeline suddenly write 50M rows" incident.
- **Interview angle:** "How do you flatten a nested JSON array in ADF without code?" → Answer: Data Flow **Flatten** transformation with "Unroll by" set to the array path; for pure Copy Activity, use **Collection reference** in the mapping tab (simpler, but only works for a single level and only when going straight to a tabular sink).

---

## SUBTOPIC 3 — Parquet Format

### 1. WHAT
Parquet is a columnar, binary, self-describing (schema embedded in file footer), compressed file format built for analytics workloads. It's the de-facto standard "curated/silver/gold layer" format in modern data lakes.

### 2. WHY
Columnar storage means analytical queries (aggregations, filtering on a few columns out of hundreds) read only the needed columns from disk — dramatically faster and cheaper than row-based formats (CSV/JSON) at scale. Every downstream consumer you'll meet in real jobs — Synapse Serverless SQL, Databricks, Power BI via Lake, Spark jobs — prefers Parquet over CSV for anything beyond small reference files.

### 3. WHERE ELSE it applies
- Databricks Delta Lake is *built on top of* Parquet (Delta = Parquet files + a transaction log).
- Synapse Serverless SQL pools query Parquet directly with `OPENROWSET`, no loading required.
- AWS Athena / Redshift Spectrum, Google BigQuery external tables — Parquet is the universal "query-in-place" format across all clouds.
- Power BI's "Lakehouse"/Direct Lake mode reads Parquet/Delta natively.

### 4. HOW — step by step in ADF Studio

**Create Parquet sink dataset (most common real use: DelimitedText source → Parquet sink, the "bronze→silver" pattern):**
1. Author → Datasets → **+** → Azure Data Lake Storage Gen2 → **Parquet** → Continue.
2. Name `DS_Parquet_A8_Orders`, linked service `LS_ADLS_stadflearningdev`.
3. File path: `curated/a8/parquet/orders/` (a **folder**, not a filename — Parquet output from a distributed engine is naturally split into part-files; even Copy Activity will write one or more part-files under this folder).
4. Leave filename blank to let ADF auto-generate part-file names, or set a specific file name if you want single-file output (only safe for small volumes).
5. **Compression**: dataset-level dropdown → `snappy` (default, and the production standard — fast compress/decompress, good ratio), `gzip`, or `none`.

**Build the Copy Activity:**
1. New pipeline `PL_A8_CsvToParquet`.
2. Copy Activity → Source = `DS_DelimitedText_A8_Sample` (from Subtopic 1) → Sink = `DS_Parquet_A8_Orders`.
3. Sink tab → **File extension**: `.parquet` (default). **Max rows per file** can be set to control part-file sizing for large volumes (leave blank for small demo data).
4. Mapping tab → Import schemas → confirm type mapping (ADF auto-maps CSV strings to Parquet's typed columns based on your dataset schema/Detect data types).
5. Debug/Run. Check output: Storage browser → `curated/a8/parquet/orders/` → you'll see a file like `part-00000-....snappy.parquet`.

**In Data Flows:** Parquet can be used as an **inline dataset** directly on Source/Sink (Dataset type dropdown → "Inline" → Parquet) — this avoids needing a separate Dataset object at all, common in production Data Flow-heavy pipelines to reduce object sprawl.

### 5. EDGE CASES & gotchas
- **Schema evolution across files**: if file A has columns [id, name] and file B (written later) has [id, name, email], a downstream reader that expects a uniform schema across the whole folder may error or silently drop the extra column depending on the reading engine's merge-schema setting — this is why production lakes use Delta (see Subtopic 6) instead of raw Parquet folders once schema changes are expected.
- **Small file problem**: writing many tiny Parquet files (from small/frequent pipeline runs) causes the classic "small files problem" — expensive to list/open thousands of tiny files later. Set **Max rows per file** and/or batch your triggers to consolidate.
- **Column name restrictions**: Parquet does not allow spaces or special characters in some processing engines (Hive-style); ADF will write them but Databricks/Synapse consumption later may choke on `Order Amount ($)` as a header — sanitize column names to `snake_case` or `PascalCase` without symbols before writing to Parquet in production.
- **Type mapping surprises**: ADF maps CSV "empty string" differently from "true null" in some type-mapping configurations; when writing to Parquet, verify integer/decimal columns don't silently become `string` because of an unparsed value (e.g. our `\N` from Subtopic 1's sample) — always check the Data Preview before publishing.
- **Interview angle:** "Why Parquet over CSV for a data lake silver layer?" → Answer: columnar storage → column pruning + predicate pushdown for query engines, built-in compression, embedded schema (self-describing, no manual DDL needed to read it), splittable for parallel processing (unlike gzip-compressed CSV, which is NOT splittable — a key follow-up gotcha, covered again in Compression subtopic).

---

## SUBTOPIC 4 — Avro Format

### 1. WHAT
Avro is a row-based, binary, schema-embedded format (schema stored as JSON inside the file, data stored as compact binary) commonly used for **streaming and message-passing systems** (Kafka, Event Hubs) and for scenarios needing strong schema evolution guarantees.

### 2. WHY
When you consume from Event Hubs/Kafka in real pipelines (common at I-series and Capstone level), the messages are frequently Avro-encoded (often with a schema registry). Understanding Avro now means you won't be lost when you hit a real streaming ingestion pipeline. It's also preferred over Parquet for **write-heavy, append-only, row-at-a-time** patterns because row-based formats are cheaper to append to than columnar ones.

### 3. WHERE ELSE it applies
- Kafka / Confluent Schema Registry — Avro is the dominant serialization there.
- Azure Event Hubs Capture (auto-archives streaming data as Avro by default!).
- Hadoop/Hive intermediate storage (legacy but still common in enterprises with on-prem Hadoop migrating to Azure).
- Data Lake "landing zone" for IoT telemetry.

### 4. HOW — step by step in ADF Studio

1. Author → Datasets → **+** → Azure Data Lake Storage Gen2 → **Avro** → Continue.
2. Name `DS_Avro_A8_Events`, linked service `LS_ADLS_stadflearningdev`, path `curated/a8/avro/events/`.
3. Compression codec dropdown (dataset-level): `none`, `deflate`, `snappy`, `xz` — `deflate` and `snappy` are the common production choices.
4. Build pipeline `PL_A8_JsonToAvro`: Copy Activity, Source = `DS_JSON_A8_Customers` (flatten via Mapping/Collection reference as in Subtopic 2, since Avro is row-based/tabular like Parquet at the copy-activity level) → Sink = `DS_Avro_A8_Events`.
5. Mapping tab → confirm each source field maps to an Avro field; ADF auto-generates the embedded Avro schema (`.avsc`-equivalent) from your mapping — you don't hand-write schema JSON in the no-code path (you *can* via a custom schema in Data Flow **Inline dataset with "Define schema"** if the exact field ordering/types must match an existing external schema/registry).
6. Debug/Run, verify output file at path is binary (opening it in a text editor shows a mix of readable schema JSON header + binary garbage body — that's expected and correct).

**Inline Data Flow alternative:** same as Parquet — Source/Sink dataset type dropdown → Inline → Avro, avoids a separate Dataset object.

### 5. EDGE CASES & gotchas
- **Schema evolution rules are strict but well-defined**: Avro supports adding new fields with a `default` value without breaking old readers, and readers with an older schema can still read data written with a newer compatible schema ("schema resolution") — this is the theoretical strength of Avro; ADF's no-code layer does NOT expose per-field defaults easily, so true schema-registry-grade evolution is usually handled at the producer (e.g. Kafka producer) side, not at ADF ingestion time.
- **Row-based ≠ good for analytics scans**: don't use Avro as your final "gold"/reporting layer — it's for landing/streaming ingestion; convert to Parquet/Delta downstream for query performance (a very common real architecture: Event Hub → Avro landing → Databricks job converts to Delta).
- **Logical types confusion**: Avro's `long` with logical type `timestamp-millis` looks like a plain integer if the consuming tool doesn't respect Avro logical types — verify downstream tools understand Avro logical types before trusting datetime columns.
- **Binary content isn't human-debuggable**: unlike JSON/CSV, you cannot eyeball an Avro file's data in a text editor for troubleshooting — always keep a small JSON/CSV sample of the same data during dev for comparison debugging.
- **Interview angle:** "When would you pick Avro over Parquet?" → Answer: Avro for row-based streaming/append-heavy ingestion with schema evolution needs (Kafka/Event Hubs landing); Parquet for columnar analytical query performance on the curated layer. They're often used together in the same pipeline at different stages.

---

## SUBTOPIC 5 — Binary / Copy-as-is

### 1. WHAT
The **Binary** dataset format tells ADF: "don't try to parse or understand the content at all — just move the bytes." No schema, no serialization/deserialization, no row/column concept.

### 2. WHY
Real pipelines constantly need to move files that are NOT tabular data at all: PDFs, images, videos, zip archives, proprietary vendor binary formats, or even files you simply want to archive/relocate without inspecting. Trying to force these through a DelimitedText/JSON reader would error immediately — Binary is the escape hatch, and it's also the **fastest** copy mode since there's zero parsing overhead.

### 3. WHERE ELSE it applies
- Archival/backup pipelines (move raw files from one storage tier/account to another, e.g. hot → cool → archive tier lifecycle staging).
- Any "lift and shift" migration of a file server to ADLS before any transformation work begins.
- Copying model artifacts (ML `.pkl`/`.onnx` files), images for a CDN, or media files as part of a broader orchestration pipeline.

### 4. HOW — step by step in ADF Studio

1. Author → Datasets → **+** → Azure Data Lake Storage Gen2 → **Binary** → Continue.
2. Name `DS_Binary_A8_Files`, linked service `LS_ADLS_stadflearningdev`, source path `raw/a8/binary/` (leave file name blank to point at a folder for multi-file copy).
3. Create a second Binary dataset `DS_Binary_A8_FilesDest` pointing at `curated/a8/binary/`.
4. New pipeline `PL_A8_BinaryCopy`: Copy Activity → Source = `DS_Binary_A8_Files`, with **File path type: Wildcard file path**, pattern `*.*` (or `*.pdf`, `*.png` etc. to filter by extension) → **Recursive**: ON if subfolders should be included.
5. Sink = `DS_Binary_A8_FilesDest`. In Binary copy, there is no Mapping tab at all (nothing to map) — this is the visual tell that you've correctly selected Binary.
6. Optional: **Preserve** settings (Sink tab → "Preserve" section, if using ADLS Gen2 on both ends) let you carry over **ACLs** and **metadata** from source to destination — important in real migrations where file permissions matter.

**Sample "dataset" (Option a — trivial, since content is irrelevant to Binary copy):** Upload any small file, e.g. a one-line `readme.txt` or a tiny placeholder image, to `raw/a8/binary/sample.dat`. The content genuinely does not matter for this subtopic — that's the point.

### 5. EDGE CASES & gotchas
- **No schema drift concept applies** — because there's no schema at all. Binary copy is inherently drift-proof; this is actually a common interview trick question ("does schema drift apply to binary copy?" → No).
- **Large file copy performance**: for very large binaries (multi-GB video files), tune **Data Integration Unit (DIU)** and parallel copy settings in the Copy Activity's **Settings** tab — Binary benefits most from raw throughput tuning since there's no CPU-bound parsing to bottleneck on.
- **Cannot use Data Flows for pure binary passthrough**: Mapping Data Flows require tabular projection; Binary is a **Copy Activity-only** format. If asked to "transform" binary content (e.g. resize an image), you need Azure Function/Databricks activity instead — flag this as an I-series topic.
- **Overwrite behavior**: Binary copy's default sink behavior on a naming collision is to overwrite silently unless you set **Copy behavior**: "Flatten hierarchy," "Preserve hierarchy," or "Merge files" appropriately, and there's no dedupe/versioning built in — you must handle collisions via file-naming patterns (partition output naming, covered Part 2) or a pre-copy Delete activity.
- **Interview angle:** "How do you migrate a file share of mixed file types (PDFs, images, docs) into ADLS without any transformation?" → Answer: Binary format dataset + Copy Activity with wildcard/recursive source, Preserve hierarchy in sink — no Mapping needed, fastest possible copy mode.

---

## SUBTOPIC 6 — Delta Format Support (Delta Lake Sink)

### 1. WHAT
Delta is an open table format — Parquet files plus a **transaction log** (`_delta_log/`) that adds ACID transactions, schema enforcement/evolution, time travel, and support for UPDATE/DELETE/UPSERT (MERGE) on what would otherwise be immutable file-based storage. In ADF, Delta is available **only as an inline dataset inside Mapping Data Flows** (source and sink) — there is no standalone "Delta" Dataset object type like Parquet/Avro/JSON have. <cite index="2-1">This connector is available as an inline dataset in mapping data flows as both a source and a sink</cite>

### 2. WHY
Raw Parquet folders can't safely handle concurrent writers, can't do row-level updates/deletes, and have no built-in versioning — exactly the gaps that break real incremental/CDC pipelines. Delta closes those gaps and is the storage layer behind Databricks' "Lakehouse" architecture and Microsoft Fabric's OneLake — you will build on this constantly from I-series onward (SCD Type 2, upserts, CDC).

### 3. WHERE ELSE it applies
- Azure Databricks Lakehouse (Delta is Databricks' native default table format).
- Microsoft Fabric Lakehouse / OneLake (Delta is the standard table format across Fabric).
- Synapse Spark pools.
- Power BI Direct Lake mode reads Delta tables directly with no import/DirectQuery overhead.

### 4. HOW — step by step in ADF Studio

Because Delta is inline-only, you build it inside a **Data Flow**:

1. Author → Data flows → **+ Data flow** → name `DF_A8_DeltaSink`.
2. Add **Source** → **Source type: Inline** → **Inline dataset type: DelimitedText** (or reuse `DS_DelimitedText_A8_Sample`) → point at `raw/a8/delimited/orders_sample.csv`.
3. Add **Sink** (+ after source) → **Sink type: Inline** → **Inline dataset type: Delta**. <cite index="5-1">In the Sink tab for the sink settings that appear after the sink is added, select Inline for the Sink type, and then Delta for the Inline dataset type. Then select your Azure Data Lake Storage Gen2 for the Linked service</cite>
4. **Linked service**: `LS_ADLS_stadflearningdev`. **Folder path**: `curated/a8/delta/orders/` (this becomes your Delta table's root — the `_delta_log` folder will be created here automatically).
5. Sink → **Settings** tab: choose **Update method** — Allow insert / Allow upsert / Allow delete etc. For a first-load demo, just "Allow insert" is enough. <cite index="6-1">insertable: true, updateable: true, deletable: true, upsertable: false, keys: ['movieId']</cite> shows the underlying script pattern when you enable update methods and set key columns for merge matching.
6. **Optimize write** (Settings tab checkbox): when enabled, <cite index="2-1">sink transformation dynamically optimizes partition sizes based on the actual data by attempting to write out 128 MB files for each table partition... Optimized writes improve the overall efficiency of the writes and subsequent reads</cite> — but note the trade-off: <cite index="2-1">The optimized write process will slow down your overall ETL job because the Sink will issue the Spark Delta Lake Optimize command after your data is processed. It is recommended to use Optimized Write sparingly</cite>, e.g. run it daily on an hourly pipeline rather than every run.
7. **Vacuum**: a retention-hours setting to physically delete old data files no longer referenced by the transaction log (Delta's "time travel" cleanup) — leave default unless you have a specific retention need.
8. Add this Data Flow into a pipeline via a **Data Flow activity** in `PL_A8_DeltaLoad`, Debug/Run.
9. To **read schema back**: <cite index="2-1">Delta is only available as an inline dataset and, by default, doesn't have an associated schema. To get column metadata, click the Import schema button in the Projection tab</cite> on a Delta *source* (needs an active debug session).

### 5. EDGE CASES & gotchas
- **Inline-only limitation**: you cannot reference a Delta table from a plain Copy Activity the way you can Parquet/Avro/JSON datasets — Delta requires the Data Flow (Spark) engine. This surprises people coming from Parquet.
- **Schema drift + Merge limitation**: <cite index="3-1">Adding a derived column in the dataflow that has a delta sink with upsert operation... Job failed due to reason: at Sink 'sinkEntity': cannot resolve target.column1 in UPDATE clause given columns</cite> — in plain English: merge schema evolution does not automatically extend to newly-derived columns in an UPSERT's UPDATE clause; you must explicitly map new columns in the sink's mapping, schema drift alone won't rescue an upsert with a mismatched target schema.
- **Optimize Write cost/latency trade-off** (see above) — a classic "why is my Delta load suddenly slower" production question; always ask whether the pipeline is high-frequency (turn Optimize Write off, compact separately/less often) or low-frequency (fine to leave on).
- **CDM entity dependency for schema import in some legacy docs**: older guidance mentions needing a Common Data Model entity definition for schema import, but for standard Import Schema on a Delta source you generally just need an active debug session against real data at the path.
- **Vacuum and time-travel interplay**: if you vacuum too aggressively (short retention), you lose the ability to time-travel or recover from a bad write — production default is usually 168 hours (7 days) minimum.
- **Interview angle:** "How do you do an UPSERT into a data lake table with ADF, with no database involved?" → Answer: Mapping Data Flow, inline Delta sink, Alter Row transformation upstream to tag rows Insert/Update/Delete, sink's Update method set to Allow Upsert with key columns defined — this is the canonical no-code lakehouse upsert pattern, and you'll build a full version of this in I-series.

---

## SUBTOPIC 7 — ORC Awareness

### 1. WHAT
ORC (Optimized Row Columnar) is another columnar binary format, conceptually a sibling to Parquet, but born from the Hadoop/Hive ecosystem rather than the Spark/Impala world. <cite index="18-1">ORC (Optimized Row Columnar) is a columnar storage format designed for efficient large-scale data processing in Hadoop workloads</cite>

### 2. WHY
This is labeled "awareness" rather than a deep hands-on subtopic deliberately — in the Azure ecosystem you'll meet ORC almost exclusively when **migrating off an existing Hadoop/Hive/HDInsight estate**, or ingesting from a partner/legacy system that still writes Hive tables. You need to recognize it, know it's supported, and know its one key difference from Parquet (compression codec defaults), but you won't build a whole architecture around it the way you will with Parquet/Delta.

### 3. WHERE ELSE it applies
- On-prem/legacy Hadoop and Hive table storage.
- HDInsight (Azure's managed Hadoop) — ORC is Hive's traditionally preferred format there.
- Migration projects: "lift Hive tables into ADLS, keep ORC initially, convert to Delta later" is a common phased-migration pattern.

### 4. HOW — step by step in ADF Studio

1. Author → Datasets → **+** → Azure Data Lake Storage Gen2 → **ORC** → Continue.
2. Name `DS_ORC_A8_Legacy`, linked service `LS_ADLS_stadflearningdev`, path `curated/a8/orc/orders/`.
3. In Copy Activity source/sink, ORC exposes format settings including compression codec: <cite index="11-1">Supported types are none, zlib, snappy (default), and lzo. Note currently Copy activity doesn't support LZO when read/write ORC files</cite> — so in practice your real choices via Copy Activity are `none`, `zlib`, or `snappy`.
4. Build `PL_A8_CsvToOrc`: Source = `DS_DelimitedText_A8_Sample`, Sink = `DS_ORC_A8_Legacy`, Mapping as usual. Debug/Run.
5. **Connector coverage**: <cite index="12-1">In mapping data flows, you can read and write to ORC format in the following data stores: Azure Blob Storage, Azure Data Lake Storage Gen1, Azure Data Lake Storage Gen2 and SFTP, and you can read ORC format in Amazon S3</cite> — note S3 is **read-only** for ORC, not a valid sink target.
6. You can also use ORC as an **inline dataset** in Data Flows the same way as Parquet/Avro/Delta: <cite index="12-1">You can point to ORC files either using ORC dataset or using an inline dataset</cite>.

### 5. EDGE CASES & gotchas
- **LZO not supported for read/write via Copy Activity** — if a legacy Hive table was written with LZO compression, plain Copy Activity cannot read it; you'd need a Spark/Databricks activity or HDInsight Hive job instead as a workaround.
- **Self-hosted IR memory errors**: <cite index="13-1">If you copy data to/from ORC format using Self-hosted Integration Runtime and hit error saying "An error occurred when invoking java, message: java.lang.OutOfMemoryError:Java heap space", you can add an environment variable _JAVA_OPTIONS... Example: set variable _JAVA_OPTIONS with value -Xms256m -Xmx16g</cite> — ORC/ORC-family parsing runs through a JVM library under the hood even in ADF's managed engine when using Self-hosted IR, which is why this Java-specific error can surface even though you never wrote any Java code.
- **Don't over-invest**: unless your organization has an active Hadoop/Hive estate, treat ORC as "know it exists, know it's Parquet's Hadoop-era cousin, know snappy is default compression" — don't build production architecture around it from scratch today.
- **Interview angle:** "What's the difference between ORC and Parquet?" → Answer: both are columnar binary formats with similar performance characteristics; ORC originated in the Hive/Hadoop ecosystem (better native Hive integration, built-in lightweight indexes/bloom filters historically), Parquet originated in the Spark/Impala ecosystem and became the broader industry/multi-cloud standard — today, for new Azure-native lakes, Parquet (or Delta, which wraps Parquet) is the default choice; ORC is a compatibility/migration format.

---

## MODULE A8 — PROGRESS TRACKER (after Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | DelimitedText format options | ✅ Done |
| 2 | JSON format & hierarchical mapping | ✅ Done |
| 3 | Parquet format | ✅ Done |
| 4 | Avro format | ✅ Done |
| 5 | Binary / copy-as-is | ✅ Done |
| 6 | Delta format support (Delta Lake sink) | ✅ Done |
| 7 | ORC awareness | ✅ Done |
| 8 | Compression types (gzip, snappy, deflate) | ⬜ Remaining — Part 2 |
| 9 | Schema drift basics | ⬜ Remaining — Part 2 |
| 10 | File partition output naming patterns | ⬜ Remaining — Part 2 |
| 11 | Wildcard file paths & folder path parameters | ⬜ Remaining — Part 2 |
| 12 | Incremental file pickup via LastModified filters | ⬜ Remaining — Part 2 |
| 13 | Handling corrupt/malformed files | ⬜ Remaining — Part 2 |

**Mastery check, cleanup steps, and Git end-of-module steps are also in Part 2** (they only make sense once all subtopics are covered).

### Continuation instruction to paste back
```
Continue Module A8, Part 2 of 2.
Subtopics remaining: Compression types (gzip, snappy, deflate); Schema drift basics;
File partition output naming patterns; Wildcard file paths & folder path parameters;
Incremental file pickup via LastModified filters; Handling corrupt/malformed files.
Then provide: cleanup steps, git end-of-module steps, and the full Mastery Check
(recap, 20-25 practice questions, practice-target pipeline, readiness checklist).
Follow the same WHAT/WHY/WHERE/HOW/EDGE-CASES structure and depth as Part 1.
```
