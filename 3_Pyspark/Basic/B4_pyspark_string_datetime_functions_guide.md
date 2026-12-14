# PySpark String & Date/Time Functions — A Complete Beginner's Guide

This guide covers: `upper`, `lower`, `trim`, `ltrim`, `rtrim`, `length`, `substring`, `concat`,
`concat_ws`, `split`, `regexp_replace`, `regexp_extract`, `replace`, `initcap`, `to_date`,
`to_timestamp`, `year`, `month`, `day`/`dayofmonth`, `dayofweek`, `weekofyear`, `datediff`,
`date_add`, `date_sub`, `add_months`, `months_between`, `current_date`, `current_timestamp`,
date formatting, timestamp conversion, and time-zone basics.

Same format as the column-expressions guide: one shared sample DataFrame, beginner explanations,
lots of examples, and edge cases called out explicitly. Copy this into a `.py` file or notebook
and run top to bottom.

---

## 0. Setup — Run This First

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit

spark = (
    SparkSession.builder
    .appName("StringDateFunctionsGuide")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Sample data: messy strings (extra spaces, mixed case) + date/timestamp strings, with nulls
data = [
    ("E001", "  alice johnson  ", "New York, USA",   "2019-03-15", "2019-03-15 09:30:00"),
    ("E002", "BOB SMITH",         "London,UK",        "2016-07-01", "2016-07-01 14:45:20"),
    ("E003", "Charlie O'Neil",    "san francisco,usa","2010-01-20", "2010-01-20 08:00:00"),
    ("E004", "diana   prince",    None,                "2021-11-11", "2021-11-11 23:59:59"),
    ("E005", None,                "Berlin,Germany",    None,          None),
    ("E006", "frank-lee_jr",      "Tokyo,Japan",       "2022-05-05", "2022-05-05 00:00:00"),
    ("E007", "Grace   O.  Hart",  "Paris, France",     "1998-09-09", "1998-09-09 12:15:00"),
]

df = spark.createDataFrame(data, ["emp_id", "raw_name", "location", "join_date", "join_ts"])
df.show(truncate=False)
```

```
+------+--------------------+-------------------+----------+-------------------+
|emp_id|raw_name            |location            |join_date |join_ts            |
+------+--------------------+--------------------+----------+-------------------+
|E001  |  alice johnson     |New York, USA        |2019-03-15|2019-03-15 09:30:00|
|E002  |BOB SMITH           |London,UK            |2016-07-01|2016-07-01 14:45:20|
|E003  |Charlie O'Neil      |san francisco,usa    |2010-01-20|2010-01-20 08:00:00|
|E004  |diana   prince      |NULL                 |2021-11-11|2021-11-11 23:59:59|
|E005  |NULL                |Berlin,Germany       |NULL      |NULL               |
|E006  |frank-lee_jr        |Tokyo,Japan          |2022-05-05|2022-05-05 00:00:00|
|E007  |Grace   O.  Hart    |Paris, France        |1998-09-09|1998-09-09 12:15:00|
+------+--------------------+---------------------+----------+-------------------+
```

Keep `df` in your session for every example below.

---

## 1. `upper()` / `lower()` — Case Conversion

### What it is
Converts string columns to all-uppercase or all-lowercase.

### Examples

```python
# 1. Basic usage
df.select("raw_name", F.upper(col("raw_name")).alias("upper_name")).show(truncate=False)
df.select("raw_name", F.lower(col("raw_name")).alias("lower_name")).show(truncate=False)

# 2. Case-insensitive comparison pattern (very common use)
df.filter(F.lower(col("raw_name")).contains("bob")).show(truncate=False)

# 3. Standardizing text before grouping/deduplication
df.withColumn("name_key", F.lower(F.trim(col("raw_name")))).select("raw_name", "name_key").show(truncate=False)

# 4. EDGE CASE: upper/lower on NULL returns NULL, not an error or empty string
df.select("raw_name", F.upper(col("raw_name")).alias("u")).filter(col("raw_name").isNull()).show()

# 5. EDGE CASE: upper/lower only affect letters — numbers, punctuation, spaces are untouched
spark.createDataFrame([("abc123!@#",)], ["x"]).select(F.upper(col("x"))).show()
```

### Edge cases
- `NULL` in → `NULL` out (never throws, never becomes an empty string).
- Case conversion is locale-independent basic ASCII/Unicode case folding; for some non-Latin
  scripts (Turkish "İ/I" being the classic example) results can differ from Python's `str.upper()`.
- Case conversion does not trim whitespace — combine with `trim()` when standardizing text.

---

## 2. `trim()` / `ltrim()` / `rtrim()` — Whitespace Removal

### What it is
`trim()` removes leading **and** trailing whitespace. `ltrim()` removes only leading (left)
whitespace, `rtrim()` only trailing (right) whitespace.

### Examples

```python
# 1. Basic trim
df.select("raw_name", F.trim(col("raw_name")).alias("trimmed")).show(truncate=False)

# 2. ltrim / rtrim
spark.createDataFrame([("   padded text   ",)], ["x"]).select(
    F.ltrim(col("x")).alias("left_trimmed"),
    F.rtrim(col("x")).alias("right_trimmed"),
    F.trim(col("x")).alias("fully_trimmed")
).show(truncate=False)

# 3. Combine trim with lower for clean keys
df.withColumn("clean_name", F.trim(F.lower(col("raw_name")))).select("raw_name", "clean_name").show(truncate=False)

# 4. EDGE CASE: trim() only removes SPACE characters by default, not tabs/newlines automatically
#    (Spark's default trim removes standard whitespace; for custom characters use the 2-arg form)
weird = spark.createDataFrame([("xxHelloxx",)], ["x"])
weird.select(F.trim(F.lit("x"), col("x")).alias("custom_trim")).show()
# trim(trimStr, src) -- removes the given characters, not just spaces!

# 5. EDGE CASE: trim() does NOT collapse multiple internal spaces
#    "diana   prince" -> trim() still leaves the extra spaces BETWEEN words
df.select("raw_name", F.trim(col("raw_name")).alias("t")).filter(col("emp_id") == "E004").show(truncate=False)
# use regexp_replace (Section 11) to collapse internal whitespace too

# 6. EDGE CASE: trim on NULL -> NULL
df.select(F.trim(col("raw_name"))).filter(col("raw_name").isNull()).show()
```

### Edge cases
- `trim()` has a **2-argument overload**: `F.trim(trimString, srcColumn)` strips specific
  characters (not just whitespace) from both ends — easy to confuse with the 1-arg whitespace
  version.
- None of these functions collapse **internal** repeated whitespace (`"diana   prince"` stays
  `"diana   prince"`) — that needs `regexp_replace(col, "\\s+", " ")`.
- All three return `NULL` for `NULL` input.

---

## 3. `length()` — String Length

### What it is
Returns the number of characters in a string column.

### Examples

```python
# 1. Basic length
df.select("raw_name", F.length(col("raw_name")).alias("char_count")).show(truncate=False)

# 2. Length after trimming (common real length check)
df.select("raw_name", F.length(F.trim(col("raw_name"))).alias("trimmed_len")).show(truncate=False)

# 3. Filtering by length — e.g., find short/likely-invalid entries
df.filter(F.length(F.trim(col("raw_name"))) < 5).show(truncate=False)

# 4. EDGE CASE: length() on NULL returns NULL, not 0
df.select("raw_name", F.length(col("raw_name")).alias("len")).filter(col("raw_name").isNull()).show()

# 5. EDGE CASE: length counts leading/trailing spaces too if you don't trim first
spark.createDataFrame([("  hi  ",)], ["x"]).select(F.length(col("x"))).show()   # -> 6, not 2

# 6. length() works on binary columns too (counts bytes, not chars) — rare for beginners but good to know
```

### Edge cases
- `NULL` → `NULL`, **not** `0`. If you need "0 for missing", wrap with
  `F.coalesce(F.length(col("x")), F.lit(0))`.
- Untrimmed whitespace inflates the count — always decide whether you want raw length or
  trimmed length.
- For multi-byte/Unicode characters, `length()` counts characters (not bytes) for string
  columns — different from `octet_length()`, which counts bytes.

---

## 4. `substring()` — Extracting Part of a String

### What it is
`substring(col, pos, len)` extracts `len` characters starting at position `pos`. **Positions
are 1-indexed**, not 0-indexed like Python.

### Examples

```python
# 1. Basic substring — first 3 characters
df.select("raw_name", F.substring(col("raw_name"), 1, 3).alias("first3")).show(truncate=False)

# 2. Substring from the middle
df.select("location", F.substring(col("location"), 5, 4).alias("mid_chars")).show(truncate=False)

# 3. Negative starting position — counts from the END of the string
spark.createDataFrame([("HelloWorld",)], ["x"]).select(
    F.substring(col("x"), -5, 5).alias("last5")   # "World"
).show()

# 4. Using substring to pull year/month/day out of a fixed-format date string
spark.createDataFrame([("2021-11-11",)], ["d"]).select(
    F.substring(col("d"), 1, 4).alias("year_str"),
    F.substring(col("d"), 6, 2).alias("month_str"),
    F.substring(col("d"), 9, 2).alias("day_str")
).show()
# NOTE: to_date/year() (Section 15+) are the correct, robust way to do this — substring is
# fragile if the format ever changes.

# 5. EDGE CASE: length longer than the remaining string just returns what's available (no error)
spark.createDataFrame([("Hi",)], ["x"]).select(F.substring(col("x"), 1, 100)).show()   # -> "Hi"

# 6. EDGE CASE: pos beyond the string length returns an empty string, not an error or NULL
spark.createDataFrame([("Hi",)], ["x"]).select(F.substring(col("x"), 10, 3)).show()   # -> ""

# 7. EDGE CASE: substring on NULL -> NULL
df.select(F.substring(col("raw_name"), 1, 3)).filter(col("raw_name").isNull()).show()

# 8. Column-style method equivalent
df.select(col("raw_name").substr(1, 3).alias("first3")).show(truncate=False)
```

### Edge cases
- **1-indexed, not 0-indexed** — `substring(col, 1, 3)` gets the first 3 characters (Python
  users often mistakenly start at 0).
- Negative `pos` counts from the end of the string (a lesser-known but handy feature).
- Out-of-range positions return `""` (empty string), not `NULL` or an error — only a truly
  `NULL` input produces `NULL` output.

---

## 5. `concat()` — Joining Columns/Strings

### What it is
Concatenates multiple columns/literals into one string, with **no separator** — you must add
separators manually.

### Examples

```python
# 1. Basic concatenation
df.select(F.concat(col("emp_id"), lit(" - "), col("raw_name")).alias("combined")).show(truncate=False)

# 2. Concatenating trimmed/cleaned columns
df.select(
    F.concat(F.trim(col("raw_name")), lit(" ("), col("emp_id"), lit(")")).alias("label")
).show(truncate=False)

# 3. EDGE CASE: if ANY input is NULL, the ENTIRE result is NULL (this trips up many people!)
df.select("emp_id", "raw_name", F.concat(col("emp_id"), col("raw_name")).alias("combo")).show(truncate=False)
# E005 has raw_name = NULL -> combo becomes NULL entirely, even though emp_id is present

# 4. Fixing the null-propagation issue with coalesce
df.select(
    F.concat(col("emp_id"), lit(" - "), F.coalesce(col("raw_name"), lit("Unknown"))).alias("combo")
).show(truncate=False)

# 5. concat() with numbers — auto-casts to string
spark.createDataFrame([(5, "apples")], ["qty", "item"]).select(
    F.concat(col("qty"), lit(" "), col("item")).alias("desc")
).show()

# 6. concat() can also join arrays (returns a combined array) — different overload
spark.createDataFrame([([1, 2], [3, 4])], ["a", "b"]).select(
    F.concat(col("a"), col("b")).alias("merged")
).show()
```

### Edge cases
- **`concat()` returns `NULL` if any single input is `NULL`** — this is the #1 gotcha; always
  `coalesce()` nullable columns first if you want partial results instead of a totally null row.
- No automatic separator — `concat("a","b")` gives `"ab"`, not `"a b"`. Use `concat_ws` (next
  section) when you want a separator with null-safety built in.
- Numeric types are implicitly cast to string; booleans become `"true"`/`"false"`.

---

## 6. `concat_ws()` — Concatenate With Separator (Null-Safe)

### What it is
`concat_ws(separator, col1, col2, ...)` joins columns with a separator **and automatically
skips/ignores `NULL` values** instead of nulling the whole result — much safer than `concat()`.

### Examples

```python
# 1. Basic usage
df.select(F.concat_ws(", ", col("emp_id"), col("raw_name")).alias("combined")).show(truncate=False)

# 2. EDGE CASE (the big difference from concat): NULLs are skipped, not propagated
df.select("emp_id", "raw_name", F.concat_ws(" - ", col("emp_id"), col("raw_name")).alias("combo")).show(truncate=False)
# E005: raw_name is NULL -> result is just "E005" (separator not even added for the missing part)

# 3. Building a full "address-style" string from multiple nullable parts
df.select(
    F.concat_ws(", ", col("raw_name"), col("location"), col("join_date")).alias("summary")
).show(truncate=False)

# 4. Using concat_ws to join an ARRAY column into a single string
arr_df = spark.createDataFrame([(["a", "b", "c"],)], ["tags"])
arr_df.select(F.concat_ws("|", col("tags")).alias("joined")).show()   # -> "a|b|c"

# 5. EDGE CASE: if ALL columns are null, result is an empty string "" — NOT null
spark.createDataFrame([(None, None)], ["a", "b"]).select(
    F.concat_ws(",", col("a"), col("b")).alias("r")
).show()   # -> "" (empty string, not NULL)
```

### Edge cases
- `concat_ws` **skips nulls** individually rather than nulling the whole result — the opposite
  behavior of `concat()`. Prefer `concat_ws` whenever nullable columns are involved.
- If **every** input is null, the result is an **empty string `""`**, not `NULL` — different
  from `coalesce()`'s all-null behavior.
- Works directly on array columns (flattens the array using the separator) — handy without
  needing a separate `array_join`.

---

## 7. `split()` — Splitting a String into an Array

### What it is
`split(col, pattern)` splits a string into an array of substrings using a **regular expression**
pattern as the delimiter.

### Examples

```python
# 1. Basic split on comma
df.select("location", F.split(col("location"), ",").alias("parts")).show(truncate=False)

# 2. Accessing elements of the resulting array (0-indexed!)
df.select(
    "location",
    F.split(col("location"), ",").getItem(0).alias("city"),
    F.split(col("location"), ",").getItem(1).alias("country")
).show(truncate=False)
# alternative indexing syntax:
df.select(F.split(col("location"), ",")[0].alias("city")).show(truncate=False)

# 3. EDGE CASE: split pattern is a REGEX, so special regex characters must be escaped
#    Splitting on a literal "." requires "\\." not "."
dots = spark.createDataFrame([("a.b.c",)], ["x"])
dots.select(F.split(col("x"), "\\.").alias("parts")).show(truncate=False)   # correct
dots.select(F.split(col("x"), ".").alias("wrong")).show(truncate=False)     # "." matches ANY char -> mostly empty strings!

# 4. Splitting on whitespace (including collapsing multiple spaces) using a regex
spark.createDataFrame([("diana   prince",)], ["x"]).select(
    F.split(col("x"), "\\s+").alias("words")
).show(truncate=False)

# 5. EDGE CASE: split on NULL -> NULL (not an empty array)
df.select(F.split(col("location"), ",")).filter(col("location").isNull()).show()

# 6. EDGE CASE: getItem() with an out-of-range index -> NULL, not an error
df.select(F.split(col("location"), ",").getItem(5).alias("nonexistent")).show(truncate=False)

# 7. limit parameter — controls max number of splits (3rd optional arg)
spark.createDataFrame([("a,b,c,d",)], ["x"]).select(
    F.split(col("x"), ",", 2).alias("limited")   # -> ["a", "b,c,d"]
).show(truncate=False)
```

### Edge cases
- The delimiter is a **regex pattern**, not a literal string — characters like `.`, `|`, `*`,
  `+`, `(`, `)` need escaping (`\\.` etc.) or they'll match more than intended.
- Result array indexing with `getItem()`/`[]` is **0-indexed** (unlike `substring`, which is
  1-indexed) — an easy source of off-by-one bugs.
- Accessing a missing index returns `NULL`, not an `IndexError`.
- `split()` on `NULL` input returns `NULL` (not an empty array `[]`).

---

## 8. `regexp_replace()` — Regex-Based Find & Replace

### What it is
`regexp_replace(col, pattern, replacement)` replaces **all** matches of a regex pattern with a
replacement string.

### Examples

```python
# 1. Basic replace — remove all digits
spark.createDataFrame([("abc123def456",)], ["x"]).select(
    F.regexp_replace(col("x"), "[0-9]+", "").alias("no_digits")
).show()

# 2. Collapsing multiple internal spaces into one (fixes the trim() limitation from Section 2)
df.select(
    "raw_name",
    F.regexp_replace(F.trim(col("raw_name")), "\\s+", " ").alias("clean_name")
).show(truncate=False)

# 3. Removing punctuation
spark.createDataFrame([("Charlie O'Neil!",)], ["x"]).select(
    F.regexp_replace(col("x"), "[^a-zA-Z0-9 ]", "").alias("alnum_only")
).show(truncate=False)

# 4. Masking sensitive data — e.g., masking all but the last 4 digits of an ID
spark.createDataFrame([("1234567890",)], ["ssn"]).select(
    F.regexp_replace(col("ssn"), "\\d(?=\\d{4})", "*").alias("masked")
).show()   # -> "******7890"

# 5. Replacing using a captured group (backreference)
spark.createDataFrame([("John Smith",)], ["full_name"]).select(
    F.regexp_replace(col("full_name"), "(\\w+) (\\w+)", "$2, $1").alias("last_first")
).show()   # -> "Smith, John"

# 6. EDGE CASE: no match found -> original string is returned unchanged (not NULL, not error)
spark.createDataFrame([("hello",)], ["x"]).select(
    F.regexp_replace(col("x"), "[0-9]+", "#").alias("r")
).show()   # -> "hello" (unchanged)

# 7. EDGE CASE: regexp_replace on NULL -> NULL
df.select(F.regexp_replace(col("raw_name"), "a", "@")).filter(col("raw_name").isNull()).show()

# 8. Case-insensitive replace using inline regex flag (?i)
spark.createDataFrame([("Hello WORLD",)], ["x"]).select(
    F.regexp_replace(col("x"), "(?i)world", "Earth").alias("r")
).show()   # -> "Hello Earth"
```

### Edge cases
- Pattern is standard Java regex syntax (via Spark's engine) — mostly like Python `re`, but
  double-check lookaheads/lookbehinds and flags syntax if porting patterns from Python.
- No match simply returns the original string — it does **not** return `NULL` or throw.
- Remember to **double-escape backslashes** in normal Python strings (`"\\d"` not `"\d"`)
  unless you use raw strings (`r"\d"`).
- Replacement strings can reference capture groups with `$1`, `$2`, etc.

---

## 9. `regexp_extract()` — Regex-Based Extraction

### What it is
`regexp_extract(col, pattern, groupIdx)` extracts the substring matching a specific **capture
group** from a regex pattern. `groupIdx = 0` means "the whole match."

### Examples

```python
# 1. Extracting the area code from a phone number
spark.createDataFrame([("(212) 555-0199",)], ["phone"]).select(
    F.regexp_extract(col("phone"), "\\((\\d{3})\\)", 1).alias("area_code")
).show()   # -> "212"

# 2. Extracting the domain from an email
spark.createDataFrame([("alice@example.com",)], ["email"]).select(
    F.regexp_extract(col("email"), "@(.+)$", 1).alias("domain")
).show()   # -> "example.com"

# 3. Extracting year from join_date using regex instead of to_date (illustrative — prefer year() in practice)
df.select("join_date", F.regexp_extract(col("join_date"), "^(\\d{4})", 1).alias("year_str")).show()

# 4. Extracting the whole match with group 0
spark.createDataFrame([("Order #A1234",)], ["x"]).select(
    F.regexp_extract(col("x"), "#[A-Z0-9]+", 0).alias("order_code")
).show()   # -> "#A1234"

# 5. EDGE CASE: no match -> returns EMPTY STRING "", not NULL
spark.createDataFrame([("no numbers here",)], ["x"]).select(
    F.regexp_extract(col("x"), "\\d+", 0).alias("r")
).show()   # -> "" (empty string, easy to mistake for "no result found -> null")

# 6. EDGE CASE: requesting a group index that doesn't exist in the pattern -> error
try:
    spark.createDataFrame([("abc",)], ["x"]).select(
        F.regexp_extract(col("x"), "(a)(b)", 5)   # only 2 groups exist, asking for group 5
    ).show()
except Exception as e:
    print("Error:", str(e)[:150])

# 7. regexp_extract on NULL -> NULL
df.select(F.regexp_extract(col("raw_name"), "[A-Z]+", 0)).filter(col("raw_name").isNull()).show()

# 8. Multiple extraction in one pass using multiple calls (there's no direct "extract all groups at once" in one column)
spark.createDataFrame([("2021-11-11",)], ["d"]).select(
    F.regexp_extract(col("d"), "(\\d{4})-(\\d{2})-(\\d{2})", 1).alias("yr"),
    F.regexp_extract(col("d"), "(\\d{4})-(\\d{2})-(\\d{2})", 2).alias("mo"),
    F.regexp_extract(col("d"), "(\\d{4})-(\\d{2})-(\\d{2})", 3).alias("dy")
).show()
```

### Edge cases
- **No match returns `""` (empty string), not `NULL`** — a very common source of confusion
  since it "looks like nothing happened" in a `.show()` output. Check with
  `col("x") == ""` if you need to detect no-match rows, not `isNull()`.
- Requesting a capture-group index beyond what the pattern defines throws an
  `IllegalArgumentException` at runtime (this one DOES error, unlike most string functions).
- `NULL` input still correctly returns `NULL` output (this is consistent with other string
  functions).

---

## 10. `replace()` — Simple Literal Replace (SQL function) vs Column method

### What it is
There are two different "replace" tools in PySpark:
1. **`F.regexp_replace`** (already covered) — regex-based.
2. **SQL's `replace(str, search, replace)`** via `expr()`/`selectExpr` — **literal** substring
   replacement, no regex involved. There is no plain `F.replace()` function for strings in
   older PySpark versions — it's commonly done via `expr("REPLACE(...)")` or DataFrame's
   `.replace()` (which is actually for replacing *values*, not substrings — see edge cases).

### Examples

```python
# 1. Literal (non-regex) substring replace via expr()
df.select("location", F.expr("REPLACE(location, ',', ' -')").alias("replaced")).show(truncate=False)

# 2. Why this matters: regexp_replace would need escaping for special regex chars,
#    REPLACE() treats the search string as a literal
special = spark.createDataFrame([("3.14 is pi",)], ["x"])
special.select(F.expr("REPLACE(x, '.', '_')").alias("literal_replace")).show()  # -> "3_14 is pi" (only literal dots)
special.select(F.regexp_replace(col("x"), ".", "_")).show()                     # -> "___________" (regex "." matches ANY char!)

# 3. DataFrame.replace() — DIFFERENT tool entirely: replaces whole VALUES, not substrings
vals = spark.createDataFrame([("NA",), ("Unknown",), ("Active",)], ["status"])
vals.replace("NA", "Not Available", subset=["status"]).show()
# This replaces the ENTIRE cell value "NA" -> "Not Available", it does NOT do substring matching

# 4. EDGE CASE: confusing DataFrame.replace() (value replacement) with substring replace
#    is one of the most common PySpark mistakes for beginners
vals.replace("N", "X", subset=["status"]).show()
# "NA" is NOT partially replaced to "XA" -- replace() only matches EXACT full values, so "NA" stays "NA"

# 5. Multiple literal replacements chained
df.select(
    F.expr("REPLACE(REPLACE(location, ',', ' -'), '  ', ' ')").alias("cleaned")
).show(truncate=False)
```

### Edge cases
- **`DataFrame.replace()` matches whole cell values**, not substrings — do not use it thinking
  it behaves like Python's `str.replace()`. For substring replacement use `regexp_replace()`
  (regex) or SQL's `REPLACE()` via `expr()` (literal).
- SQL's `REPLACE()` is literal — no regex metacharacter escaping needed, unlike
  `regexp_replace`.
- All replace variants return `NULL` when the input string is `NULL`.

---

## 11. `initcap()` — Capitalize First Letter of Each Word

### What it is
Converts the first character of every word to uppercase and the rest to lowercase (Title Case).

### Examples

```python
# 1. Basic usage
df.select("raw_name", F.initcap(F.trim(col("raw_name"))).alias("title_case")).show(truncate=False)

# 2. initcap on all-caps input
spark.createDataFrame([("BOB SMITH",)], ["x"]).select(F.initcap(col("x"))).show()   # -> "Bob Smith"

# 3. initcap on mixed/odd casing
spark.createDataFrame([("mCdONALD's fARM",)], ["x"]).select(F.initcap(col("x"))).show()
# -> "Mcdonald'S Farm"  <-- NOTE the apostrophe edge case below!

# 4. EDGE CASE: initcap treats any non-letter (including apostrophes, hyphens) as a "word boundary"
spark.createDataFrame([("o'neil-smith",)], ["x"]).select(F.initcap(col("x"))).show()
# -> "O'Neil-Smith"  (capitalizes after ' and - too, which may not always be desired)

# 5. EDGE CASE: initcap on NULL -> NULL
df.select(F.initcap(col("raw_name"))).filter(col("raw_name").isNull()).show()

# 6. Common real-world pattern: clean + initcap for display names
df.select(
    "raw_name",
    F.initcap(F.regexp_replace(F.trim(col("raw_name")), "\\s+", " ")).alias("display_name")
).show(truncate=False)
```

### Edge cases
- `initcap` treats **any** non-alphanumeric character (spaces, hyphens, apostrophes,
  underscores) as a word boundary, which can produce surprising capitalization like
  `"O'Neil"` → `"O'Neil"` but `"mcdonald's"` → `"Mcdonald'S"`.
- Does not collapse extra whitespace — combine with `regexp_replace` for fully clean display
  names, as shown in Example 6.
- `NULL` input → `NULL` output.

---

## 12. `to_date()` — Parsing Strings into Dates

### What it is
Converts a string (or timestamp) column into a `DateType` column. Optionally takes a format
string describing how to parse it.

### Examples

```python
# 1. Basic parse — default format is 'yyyy-MM-dd'
df.select("join_date", F.to_date(col("join_date")).alias("date_parsed")).show()
df.select("join_date", F.to_date(col("join_date")).alias("date_parsed")).printSchema()

# 2. Parsing a non-default format — MUST supply the pattern
custom = spark.createDataFrame([("15/03/2019",), ("01-Jul-2016",)], ["d"])
custom.select(
    "d",
    F.to_date(col("d"), "dd/MM/yyyy").alias("parsed_slash")   # only works for the first row's format
).show()

custom2 = spark.createDataFrame([("01-Jul-2016",)], ["d"])
custom2.select(F.to_date(col("d"), "dd-MMM-yyyy").alias("parsed")).show()

# 3. EDGE CASE: wrong/mismatched format -> returns NULL silently, no error (like cast())
custom.select("d", F.to_date(col("d"), "yyyy-MM-dd").alias("wrong_format")).show()
# both rows -> NULL because the pattern doesn't match either string's actual layout

# 4. EDGE CASE: to_date on an already-valid DateType or TimestampType column just works directly
df.select(F.to_date(F.to_timestamp(col("join_ts"))).alias("date_from_ts")).show()

# 5. to_date on NULL -> NULL
df.select(F.to_date(col("join_date"))).filter(col("join_date").isNull()).show()

# 6. Common format patterns cheat sheet
# yyyy-MM-dd      -> 2021-11-11
# dd/MM/yyyy      -> 11/11/2021
# MM/dd/yyyy      -> 11/11/2021 (US style)
# dd-MMM-yyyy     -> 11-Nov-2021
# yyyyMMdd        -> 20211111
formats_df = spark.createDataFrame([
    ("2021-11-11", "yyyy-MM-dd"),
    ("11/11/2021", "MM/dd/yyyy"),
    ("11-Nov-2021", "dd-MMM-yyyy"),
    ("20211111", "yyyyMMdd"),
], ["date_str", "fmt"])
# (format must be passed as a literal pattern per-column, this table is just for reference)
```

### Edge cases
- **Wrong format pattern silently returns `NULL`** — same "silent failure" behavior as
  `.cast()`. Always spot-check with `.filter(col("parsed").isNull() & col("original").isNotNull())`
  after parsing untrusted date strings.
- If you don't pass a format string, Spark assumes `yyyy-MM-dd` (ISO format) by default — any
  other layout needs an explicit pattern.
- Format letters are **case-sensitive and specific**: `MM` = month (2-digit), `mm` = **minutes**
  (only relevant for timestamps) — mixing these up is a classic bug.
- Since Spark 3.0, date/time parsing uses the **Proleptic Gregorian calendar** and stricter
  parsing by default (`spark.sql.legacy.timeParserPolicy`); very old dates or edge-case formats
  from pre-3.0 pipelines may parse differently — worth knowing if migrating old code.

---

## 13. `to_timestamp()` — Parsing Strings into Timestamps

### What it is
Like `to_date()`, but produces a `TimestampType` (date + time + implicit timezone handling).

### Examples

```python
# 1. Basic parse — default format 'yyyy-MM-dd HH:mm:ss'
df.select("join_ts", F.to_timestamp(col("join_ts")).alias("ts_parsed")).show(truncate=False)
df.select(F.to_timestamp(col("join_ts"))).printSchema()

# 2. Parsing a custom timestamp format
custom_ts = spark.createDataFrame([("15/03/2019 09:30 AM",)], ["t"])
custom_ts.select(
    F.to_timestamp(col("t"), "dd/MM/yyyy hh:mm a").alias("parsed")
).show(truncate=False)

# 3. EDGE CASE: mismatched format -> NULL, no exception (same pattern as to_date/cast)
custom_ts.select(F.to_timestamp(col("t"), "yyyy-MM-dd HH:mm:ss").alias("wrong")).show()

# 4. Parsing a date-only string into a timestamp (time defaults to 00:00:00)
spark.createDataFrame([("2021-11-11",)], ["d"]).select(
    F.to_timestamp(col("d"), "yyyy-MM-dd").alias("ts")
).show(truncate=False)   # -> 2021-11-11 00:00:00

# 5. to_timestamp on NULL -> NULL
df.select(F.to_timestamp(col("join_ts"))).filter(col("join_ts").isNull()).show()

# 6. Converting between date and timestamp
df.select(
    F.to_date(col("join_ts")).alias("date_only"),          # truncates time part
    F.to_timestamp(col("join_date")).alias("ts_from_date")  # adds 00:00:00 time part
).show()
```

### Edge cases
- Same silent-`NULL`-on-mismatch behavior as `to_date` — always validate after parsing.
- `HH` = 24-hour format hour, `hh` = 12-hour format hour (needs `a` for AM/PM) — mixing these
  up silently produces wrong times rather than an error.
- Precision: Spark's `TimestampType` stores microsecond precision internally, but string
  parsing/formatting typically works at second (or specified) precision unless your pattern
  includes fractional seconds (`SSSSSS`).

---

## 14. `year()`, `month()`, `dayofmonth()`/`day()` — Extracting Date Parts

### What it is
Extract the year, month, or day-of-month as integers from a `DateType`/`TimestampType` column
(or a string that Spark can implicitly parse).

### Examples

```python
# 1. Extracting year, month, day
df.select(
    "join_date",
    F.year(col("join_date")).alias("yr"),
    F.month(col("join_date")).alias("mo"),
    F.dayofmonth(col("join_date")).alias("dy")
).show()

# 2. day() is an alias-style shortcut some versions expose via dayofmonth; safest to use dayofmonth()
df.select(F.dayofmonth(col("join_date")).alias("day_of_month")).show()

# 3. These functions work directly on STRING columns too (Spark implicitly casts if the format is standard)
strdf = spark.createDataFrame([("2021-11-11",)], ["d"])
strdf.select(F.year(col("d")), F.month(col("d")), F.dayofmonth(col("d"))).show()

# 4. EDGE CASE: implicit string parsing fails silently for non-ISO formats -> NULL
strdf2 = spark.createDataFrame([("11/11/2021",)], ["d"])   # MM/dd/yyyy, not ISO
strdf2.select(F.year(col("d"))).show()   # -> NULL, because "11/11/2021" isn't auto-parsed
# Fix: parse explicitly first
strdf2.select(F.year(F.to_date(col("d"), "MM/dd/yyyy"))).show()   # -> 2021

# 5. Extracting parts from a timestamp column works the same way
df.select(F.year(col("join_ts")), F.month(col("join_ts")), F.dayofmonth(col("join_ts"))).show()

# 6. year()/month()/day() on NULL -> NULL
df.select(F.year(col("join_date"))).filter(col("join_date").isNull()).show()

# 7. Using extracted parts to build filters — e.g., "joined in 2019 or later"
df.filter(F.year(col("join_date")) >= 2019).show(truncate=False)
```

### Edge cases
- These functions **implicitly attempt to parse strings** as ISO dates (`yyyy-MM-dd`) — for
  any other string format, always call `to_date()`/`to_timestamp()` with an explicit pattern
  first, or you'll silently get `NULL`.
- `NULL` in → `NULL` out.
- `dayofmonth()` is the canonical/explicit function name; some tutorials refer to a generic
  "day()" — always use `dayofmonth()` for clarity and to avoid version-specific naming quirks.

---

## 15. `dayofweek()` — Day of the Week

### What it is
Returns an integer representing the day of the week. **Spark's convention: 1 = Sunday,
2 = Monday, ... 7 = Saturday** (this differs from Python's `datetime.weekday()`, which uses
0 = Monday).

### Examples

```python
# 1. Basic usage
df.select("join_date", F.dayofweek(col("join_date")).alias("dow_num")).show()

# 2. Mapping the number to a readable name
df.withColumn(
    "day_name",
    F.when(F.dayofweek(col("join_date")) == 1, "Sunday")
     .when(F.dayofweek(col("join_date")) == 2, "Monday")
     .when(F.dayofweek(col("join_date")) == 3, "Tuesday")
     .when(F.dayofweek(col("join_date")) == 4, "Wednesday")
     .when(F.dayofweek(col("join_date")) == 5, "Thursday")
     .when(F.dayofweek(col("join_date")) == 6, "Friday")
     .when(F.dayofweek(col("join_date")) == 7, "Saturday")
).select("join_date", "day_name").show(truncate=False)

# 3. Simpler alternative: date_format() with pattern "EEEE" gives the name directly
df.select("join_date", F.date_format(col("join_date"), "EEEE").alias("day_name")).show(truncate=False)

# 4. Filtering for weekend joiners (Spark convention: Sunday=1, Saturday=7)
df.filter(F.dayofweek(col("join_date")).isin(1, 7)).show(truncate=False)

# 5. EDGE CASE: comparing to Python's weekday() convention will silently give wrong results
# Python: Monday=0 ... Sunday=6   |   Spark dayofweek: Sunday=1 ... Saturday=7
# Always verify which convention you're using when porting logic from pandas/Python.

# 6. dayofweek on NULL -> NULL
df.select(F.dayofweek(col("join_date"))).filter(col("join_date").isNull()).show()
```

### Edge cases
- **Spark's `dayofweek()` starts at Sunday=1**, not Monday=0/1 like many other languages —
  this is the most common source of off-by-one weekday bugs when migrating code.
- `date_format(col, "EEEE")` (full name) or `"E"` (short name, e.g. "Sun") is often more
  readable/less error-prone than mapping numbers manually.
- `NULL` in → `NULL` out.

---

## 16. `weekofyear()` — ISO Week Number

### What it is
Returns the ISO 8601 week number (1–53) of the year for a given date.

### Examples

```python
# 1. Basic usage
df.select("join_date", F.weekofyear(col("join_date")).alias("week_num")).show()

# 2. Grouping/aggregating by year + week (common for weekly reporting)
df.withColumn("yr", F.year(col("join_date"))) \
  .withColumn("wk", F.weekofyear(col("join_date"))) \
  .groupBy("yr", "wk").count().orderBy("yr", "wk").show()

# 3. EDGE CASE: ISO week-numbering can assign the LAST days of December to week 1 of
# the NEXT year, or the FIRST days of January to the LAST week of the PREVIOUS year
edge = spark.createDataFrame([("2018-12-31",), ("2019-01-01",)], ["d"])
edge.select("d", F.year(col("d")).alias("yr"), F.weekofyear(col("d")).alias("wk")).show()
# 2018-12-31 -> week 1 (belongs to 2019 in ISO terms!) even though year() still says 2018
# This mismatch between year() and weekofyear() near year boundaries is a classic gotcha.

# 4. weekofyear on NULL -> NULL
df.select(F.weekofyear(col("join_date"))).filter(col("join_date").isNull()).show()
```

### Edge cases
- **ISO week numbering can disagree with the calendar year** near Dec 31/Jan 1 boundaries —
  combining raw `year()` with `weekofyear()` for a "year-week" key can produce a mismatched
  pair (e.g., `year=2018, week=1`). If you need a truly aligned year-week label, derive the
  "week year" carefully (e.g., using `date_format(col, "YYYY")`, capital Y, which is the
  week-based year) or handle the boundary explicitly.
- `NULL` in → `NULL` out.

---

## 17. `datediff()` — Difference Between Two Dates (in Days)

### What it is
`datediff(end, start)` returns `end - start` in whole days. **Argument order matters**: the
first argument is the "later" date, second is the "earlier" one, for a positive result.

### Examples

```python
# 1. Basic usage
d2 = df.withColumn("today", F.current_date())
d2.select("join_date", "today", F.datediff(col("today"), col("join_date")).alias("days_employed")).show()

# 2. EDGE CASE: reversing the argument order flips the sign — no error, just wrong sign
d2.select(F.datediff(col("join_date"), col("today")).alias("negative_days")).show()
# This is negative because join_date is BEFORE today; datediff(end, start) = end - start

# 3. datediff between two arbitrary date columns
pairs = spark.createDataFrame([("2021-01-01", "2021-01-10")], ["start", "end"])
pairs.select(F.datediff(col("end"), col("start")).alias("days_between")).show()   # -> 9

# 4. datediff works even if inputs are timestamp strings (time part is ignored/truncated to date)
ts_pairs = spark.createDataFrame([("2021-01-01 23:59:00", "2021-01-02 00:01:00")], ["start", "end"])
ts_pairs.select(F.datediff(col("end"), col("start")).alias("days")).show()
# -> 1, even though only 2 minutes actually passed! datediff operates on the DATE portion only.

# 5. EDGE CASE: datediff on NULL -> NULL
d2.select(F.datediff(col("today"), col("join_date"))).filter(col("join_date").isNull()).show()

# 6. Converting to weeks/months/years (approximate) using datediff
d2.select((F.datediff(col("today"), col("join_date")) / 365.25).alias("years_employed_approx")).show()
```

### Edge cases
- **Argument order is `datediff(end, start)`**, i.e., "later minus earlier" — swapping the
  arguments silently flips the sign rather than erroring.
- Operates on the **date portion only** — passing full timestamps still truncates to whole
  days, which surprises people expecting hour/minute-level precision (use `unix_timestamp()`
  differences for sub-day precision — not covered by name here, but good to know).
- `NULL` in either argument → `NULL` output.

---

## 18. `date_add()` / `date_sub()` — Adding/Subtracting Days

### What it is
`date_add(col, days)` / `date_sub(col, days)` shift a date forward/backward by a whole number
of days.

### Examples

```python
# 1. Basic usage
df.select("join_date", F.date_add(col("join_date"), 30).alias("plus_30_days")).show()
df.select("join_date", F.date_sub(col("join_date"), 30).alias("minus_30_days")).show()

# 2. date_add with a negative number = same as date_sub (they're interchangeable this way)
df.select(F.date_add(col("join_date"), -30).alias("same_as_date_sub")).show()

# 3. Using a COLUMN (not just a literal) as the number of days to add — supported since Spark 3.x
d3 = df.withColumn("extra_days", F.lit(10))
d3.select(F.date_add(col("join_date"), col("extra_days")).alias("shifted")).show()

# 4. EDGE CASE: date_add/date_sub always return DateType, even if input was a timestamp
#    (the time-of-day component is silently dropped!)
df.select(F.date_add(col("join_ts"), 1).alias("plus_1_day")).show()
df.select(F.date_add(col("join_ts"), 1).alias("plus_1_day")).printSchema()   # -> date, not timestamp

# 5. date_add/date_sub on NULL -> NULL
df.select(F.date_add(col("join_date"), 5)).filter(col("join_date").isNull()).show()

# 6. Common use: computing a deadline / expiry date
df.select("join_date", F.date_add(col("join_date"), 90).alias("probation_end")).show()
```

### Edge cases
- **Always returns `DateType`**, even when given a `TimestampType` input — the time-of-day is
  silently discarded. If you need to preserve time while shifting days, use interval arithmetic
  instead (e.g., `col("ts") + F.expr("INTERVAL 1 DAY")`).
- Days argument can be negative (equivalent to the other function) or a column expression, not
  just a fixed literal.
- `NULL` date in → `NULL` out.

---

## 19. `add_months()` — Adding/Subtracting Months

### What it is
`add_months(col, numMonths)` shifts a date forward (positive) or backward (negative) by whole
calendar months, correctly handling month-length differences.

### Examples

```python
# 1. Basic usage
df.select("join_date", F.add_months(col("join_date"), 6).alias("plus_6_months")).show()

# 2. Negative months = subtraction
df.select("join_date", F.add_months(col("join_date"), -6).alias("minus_6_months")).show()

# 3. EDGE CASE: end-of-month rollover behavior — Spark clamps to the last valid day of the
# target month rather than overflowing into the next month
eom = spark.createDataFrame([("2021-01-31",)], ["d"])
eom.select(F.add_months(col("d"), 1).alias("plus_1_month")).show()
# -> 2021-02-28 (NOT 2021-03-03!) because Feb has only 28 days in 2021 -- Spark clamps correctly

# 4. Leap year handling
leap = spark.createDataFrame([("2020-01-31",)], ["d"])
leap.select(F.add_months(col("d"), 1).alias("plus_1_month")).show()
# -> 2020-02-29 (2020 IS a leap year, so Feb has 29 days)

# 5. add_months on NULL -> NULL
df.select(F.add_months(col("join_date"), 3)).filter(col("join_date").isNull()).show()

# 6. Practical use: computing a contract renewal date
df.select("join_date", F.add_months(col("join_date"), 12).alias("first_anniversary")).show()
```

### Edge cases
- **Correctly clamps to the last day of the target month** when the original day doesn't exist
  there (e.g., Jan 31 + 1 month = Feb 28, not an invalid "Feb 31" or an overflowed March date).
  This is actually the *safe*, expected behavior — but worth knowing explicitly since naive
  day-based arithmetic would get this wrong.
- Also returns `DateType` even for timestamp input, same caveat as `date_add`.
- `NULL` in → `NULL` out.

---

## 20. `months_between()` — Number of Months Between Two Dates

### What it is
Returns the number of months between two dates as a **decimal** (fractional months), based on
a 31-day month convention for partial months.

### Examples

```python
# 1. Basic usage
d4 = df.withColumn("today", F.current_date())
d4.select("join_date", F.months_between(col("today"), col("join_date")).alias("months_employed")).show()

# 2. Whole-month case — exact day-of-month match gives a clean whole number
whole = spark.createDataFrame([("2021-01-15", "2021-04-15")], ["start", "end"])
whole.select(F.months_between(col("end"), col("start")).alias("months")).show()   # -> 3.0 exactly

# 3. Partial month case — fractional result
partial = spark.createDataFrame([("2021-01-15", "2021-04-20")], ["start", "end"])
partial.select(F.months_between(col("end"), col("start")).alias("months")).show()
# -> 3.16129... (3 months + 5 days, expressed as a fraction of a 31-day month)

# 4. roundOff parameter (3rd optional arg, default True) — rounds to 8 decimal places
partial.select(
    F.months_between(col("end"), col("start"), False).alias("months_unrounded"),
    F.months_between(col("end"), col("start"), True).alias("months_rounded")
).show()

# 5. EDGE CASE: argument order matters — months_between(end, start), reversing flips the sign
partial.select(F.months_between(col("start"), col("end")).alias("negative_months")).show()

# 6. EDGE CASE: special case — if both dates are the LAST day of their respective months,
# the result is a whole number regardless of the actual day count difference (28 vs 30 vs 31 days)
eom2 = spark.createDataFrame([("2021-01-31", "2021-02-28")], ["start", "end"])
eom2.select(F.months_between(col("end"), col("start")).alias("months")).show()   # -> 1.0 exactly

# 7. months_between on NULL -> NULL
d4.select(F.months_between(col("today"), col("join_date"))).filter(col("join_date").isNull()).show()
```

### Edge cases
- Result is a **decimal**, not an integer — round or truncate explicitly if you need whole
  months (`F.round()`, `F.floor()`).
- **Argument order is `months_between(end, start)`** — same "later first" convention as
  `datediff`.
- Special-cased: when both input dates fall on the **last day of their respective months**, the
  result is an exact whole number even though the months have different lengths (28/29/30/31
  days) — a deliberate, useful behavior for age/tenure calculations, but surprising if you
  don't know about it.

---

## 21. `current_date()` / `current_timestamp()` — Current Date/Time

### What it is
`current_date()` returns today's date; `current_timestamp()` returns the current date+time
(with precision to the second/microsecond), both evaluated at **query execution time**, in the
Spark session's configured time zone.

### Examples

```python
# 1. Basic usage
df.select(F.current_date().alias("today"), F.current_timestamp().alias("now")).show(truncate=False)

# 2. Using current_date() in a computed column (e.g., "days since joining")
df.withColumn("days_since_joining", F.datediff(F.current_date(), col("join_date"))).show()

# 3. EDGE CASE: current_date()/current_timestamp() are evaluated PER QUERY, not per row —
# but if the query runs long, or is cached vs re-evaluated, results can differ slightly
# between two separate actions (e.g., two separate .show() calls) run moments apart
df.select(F.current_timestamp().alias("t1")).show(truncate=False)
df.select(F.current_timestamp().alias("t2")).show(truncate=False)   # likely a few ms/sec later than t1

# 4. Using current_date() to filter "recent" records
df.filter(F.datediff(F.current_date(), col("join_date")) <= 365 * 5).show(truncate=False)

# 5. Freezing "now" as a literal value for consistent use across multiple columns in one query
#    (best practice when you need the SAME timestamp reused many times in one query)
now_lit = F.lit(spark.sql("SELECT current_timestamp()").collect()[0][0])
df.withColumn("snapshot_time", now_lit).select("emp_id", "snapshot_time").show(truncate=False)
```

### Edge cases
- These functions are **non-deterministic** across separate query executions — don't assume
  two different actions in the same script return identical timestamps; if you need one fixed
  "snapshot" value reused everywhere, compute it once (e.g., with Python's own
  `datetime.now()` or by collecting it once) and pass it in as a literal.
- Time zone: the actual date/time returned depends on `spark.sql.session.timeZone` (see
  Section 24) — "today" in one time zone setting may be "tomorrow" in another for
  timestamps near midnight.
- `current_date()` returns `DateType`; `current_timestamp()` returns `TimestampType` — don't mix
  them up when the schema matters downstream.

---

## 22. Date Formatting — `date_format()`

### What it is
`date_format(col, pattern)` converts a date/timestamp column into a **formatted string**,
using the same pattern letters as `to_date`/`to_timestamp` (Java `SimpleDateFormat`/
`DateTimeFormatter`-style patterns).

### Examples

```python
# 1. Basic formatting
df.select("join_date", F.date_format(col("join_date"), "dd/MM/yyyy").alias("formatted")).show(truncate=False)

# 2. Formatting a timestamp with time components
df.select("join_ts", F.date_format(col("join_ts"), "yyyy-MM-dd HH:mm:ss").alias("formatted")).show(truncate=False)

# 3. Common format patterns
df.select(
    "join_date",
    F.date_format(col("join_date"), "MMMM d, yyyy").alias("long_form"),     # "March 15, 2019"
    F.date_format(col("join_date"), "EEEE").alias("weekday_name"),          # "Friday"
    F.date_format(col("join_date"), "MM/yyyy").alias("month_year"),         # "03/2019"
    F.date_format(col("join_date"), "yyyyMMdd").alias("compact")            # "20190315"
).show(truncate=False)

# 4. EDGE CASE: date_format() output is ALWAYS a string — you cannot do date math on the result
formatted = df.select(F.date_format(col("join_date"), "dd/MM/yyyy").alias("f"))
formatted.printSchema()   # f: string, not date

# 5. EDGE CASE: date_format on NULL -> NULL (not an empty string)
df.select(F.date_format(col("join_date"), "yyyy")).filter(col("join_date").isNull()).show()

# 6. Round-tripping: format then re-parse (useful for validating a pattern works both ways)
df.select(
    F.to_date(F.date_format(col("join_date"), "dd/MM/yyyy"), "dd/MM/yyyy").alias("round_tripped")
).show()
```

### Edge cases
- Always produces a **string** output — a common mistake is trying to compare a
  `date_format()` result directly with a `DateType` column without casting/reparsing.
- Pattern letters are case-sensitive (`MM` month vs `mm` minute, `yyyy` year vs `YYYY`
  week-based year) — small typos cause silently wrong (not erroring) output.
- `NULL` in → `NULL` out (never an empty string, unlike some other functions).

---

## 23. Timestamp Conversion — Unix Time, `to_utc_timestamp`, `from_utc_timestamp`

### What it is
Tools for converting between `TimestampType`, Unix epoch seconds, and between time zones.

### Examples

```python
# 1. Timestamp -> Unix epoch seconds
df.select("join_ts", F.unix_timestamp(col("join_ts")).alias("epoch_seconds")).show()

# 2. Unix epoch seconds -> Timestamp (the reverse)
epoch_df = spark.createDataFrame([(1609459200,)], ["epoch"])   # 2021-01-01 00:00:00 UTC
epoch_df.select(F.from_unixtime(col("epoch")).alias("ts")).show(truncate=False)

# 3. Specifying a custom format for unix_timestamp parsing
custom_ts2 = spark.createDataFrame([("15/03/2019 09:30:00",)], ["t"])
custom_ts2.select(
    F.unix_timestamp(col("t"), "dd/MM/yyyy HH:mm:ss").alias("epoch")
).show()

# 4. EDGE CASE: unix_timestamp() with a mismatched format -> NULL, not an error (same silent pattern)
custom_ts2.select(F.unix_timestamp(col("t"), "yyyy-MM-dd HH:mm:ss").alias("wrong")).show()

# 5. from_unixtime with a custom output format
epoch_df.select(F.from_unixtime(col("epoch"), "yyyy/MM/dd").alias("formatted")).show()

# 6. Converting a "local" timestamp to UTC and vice versa
tz_df = spark.createDataFrame([("2021-06-15 12:00:00",)], ["local_ts"])
tz_df.select(
    F.to_utc_timestamp(col("local_ts"), "America/New_York").alias("utc_ts"),   # local -> UTC
).show(truncate=False)

tz_df2 = spark.createDataFrame([("2021-06-15 16:00:00",)], ["utc_ts"])
tz_df2.select(
    F.from_utc_timestamp(col("utc_ts"), "America/New_York").alias("local_ts")  # UTC -> local
).show(truncate=False)

# 7. unix_timestamp() on NULL -> NULL
df.select(F.unix_timestamp(col("join_ts"))).filter(col("join_ts").isNull()).show()
```

### Edge cases
- `unix_timestamp()` returns seconds (integer), **not milliseconds** — a very common bug when
  interoperating with systems (like JavaScript) that use millisecond epochs; multiply/divide
  by 1000 as needed.
- Same silent-`NULL`-on-format-mismatch behavior applies here too.
- `to_utc_timestamp`/`from_utc_timestamp` treat the input timestamp as "wall clock time in the
  given zone" — they do **not** look at any timezone info embedded in the timestamp itself
  (Spark's `TimestampType` doesn't store a zone).

---

## 24. Time-Zone Basics

### What it is
Spark's `TimestampType` is stored internally as UTC-based instants but **displayed/parsed**
according to the session's configured time zone (`spark.sql.session.timeZone`). Understanding
this setting is essential to avoid "my timestamps are off by N hours" bugs.

### Examples

```python
# 1. Checking the current session time zone
print(spark.conf.get("spark.sql.session.timeZone"))

# 2. Setting the session time zone explicitly (recommended for reproducibility across machines)
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(spark.conf.get("spark.sql.session.timeZone"))

# 3. Same UTC epoch, displayed under different session time zones
epoch_df2 = spark.createDataFrame([(1609459200,)], ["epoch"])  # a fixed instant

spark.conf.set("spark.sql.session.timeZone", "UTC")
epoch_df2.select(F.from_unixtime(col("epoch")).alias("as_utc")).show(truncate=False)

spark.conf.set("spark.sql.session.timeZone", "America/New_York")
epoch_df2.select(F.from_unixtime(col("epoch")).alias("as_ny")).show(truncate=False)
# SAME underlying instant, but the displayed wall-clock string differs by the UTC offset

# reset to UTC for the rest of this guide's examples, for consistency
spark.conf.set("spark.sql.session.timeZone", "UTC")

# 4. EDGE CASE: current_date()/current_timestamp() shift based on session time zone —
# "today" near midnight can differ depending on this setting
spark.conf.set("spark.sql.session.timeZone", "Pacific/Kiritimati")  # UTC+14, far ahead
far_ahead_today = spark.sql("SELECT current_date() AS today").collect()[0][0]
spark.conf.set("spark.sql.session.timeZone", "Etc/GMT+12")           # UTC-12, far behind
far_behind_today = spark.sql("SELECT current_date() AS today").collect()[0][0]
print("Far ahead zone 'today':", far_ahead_today)
print("Far behind zone 'today':", far_behind_today)
# these can legitimately be DIFFERENT calendar dates at the exact same real-world instant!
spark.conf.set("spark.sql.session.timeZone", "UTC")   # reset

# 5. Best practice: pin the time zone explicitly at the start of any script/job that deals
# with dates/timestamps, so results are reproducible regardless of the machine's local TZ
spark.conf.set("spark.sql.session.timeZone", "UTC")

# 6. Converting a timestamp column between two explicit zones (recap from Section 23)
df.select(
    "join_ts",
    F.to_utc_timestamp(col("join_ts"), "Asia/Kolkata").alias("as_utc_from_ist")
).show(truncate=False)
```

### Edge cases
- If you never set `spark.sql.session.timeZone`, Spark defaults to the **JVM's local time
  zone**, which differs machine-to-machine — this makes date/time results non-reproducible
  across environments unless you set it explicitly. **Set it once at the top of every script.**
- `TimestampType` values have **no embedded time zone** — the same stored value can render as
  different wall-clock strings depending on the session setting; conversions
  (`to_utc_timestamp`/`from_utc_timestamp`) are about *reinterpreting* the string, not about
  metadata carried with the value.
- Functions like `current_date()`/`current_timestamp()`, and even simple date math near
  midnight, can produce different calendar-date results purely due to time zone configuration
  — always pin the zone for reproducible pipelines (Example 5 above).

---

## Quick Reference Cheat Sheet

| Function | Purpose | Gotcha |
|---|---|---|
| `upper` / `lower` | Case conversion | NULL in → NULL out |
| `trim` / `ltrim` / `rtrim` | Remove outer whitespace | Doesn't collapse internal spaces |
| `length` | Character count | NULL → NULL, not 0 |
| `substring(col, pos, len)` | Extract substring | 1-indexed; out-of-range → `""` not error |
| `concat` | Join strings, no separator | ANY null input → entire result NULL |
| `concat_ws(sep, ...)` | Join with separator | Skips nulls individually; all-null → `""` |
| `split(col, pattern)` | String → array | Pattern is regex; result is 0-indexed |
| `regexp_replace` | Regex find & replace all | No match → original string unchanged |
| `regexp_extract` | Regex capture-group extract | No match → `""` not NULL |
| SQL `REPLACE()` via `expr` | Literal substring replace | Different from `DataFrame.replace()` |
| `initcap` | Title Case | Any non-letter counts as word boundary |
| `to_date` / `to_timestamp` | Parse string → date/ts | Wrong format → silent NULL |
| `year/month/dayofmonth` | Extract date parts | Only auto-parses ISO-format strings |
| `dayofweek` | Weekday number | Sunday=1 ... Saturday=7 (not 0-indexed Monday!) |
| `weekofyear` | ISO week number | Can disagree with `year()` near Dec/Jan boundary |
| `datediff(end, start)` | Days between dates | Order matters; date-only precision |
| `date_add` / `date_sub` | Shift by days | Always returns DateType (drops time) |
| `add_months` | Shift by months | Clamps to valid end-of-month |
| `months_between(end, start)` | Fractional months between | Order matters; whole number for month-end pairs |
| `current_date` / `current_timestamp` | Now | Non-deterministic across calls; depends on session TZ |
| `date_format(col, pattern)` | Date/ts → formatted string | Always returns string type |
| `unix_timestamp` / `from_unixtime` | Epoch conversions | Seconds, not milliseconds |
| `to_utc_timestamp` / `from_utc_timestamp` | Timezone reinterpretation | No embedded TZ in TimestampType |

## General Rules to Remember

1. **Silent `NULL` on failure is the dominant pattern** across `cast`, `to_date`,
   `to_timestamp`, `unix_timestamp` — always validate parsed columns for unexpected nulls
   rather than trusting a clean-looking `.show()`.
2. **`concat` nulls the whole row on any null input; `concat_ws` doesn't** — prefer
   `concat_ws` whenever nullable columns are involved.
3. **Indexing conventions differ by function**: `substring` is 1-indexed, `split`/array access
   is 0-indexed, `dayofweek` starts at Sunday=1. Don't assume consistency.
4. **Regex functions (`split`, `regexp_replace`, `regexp_extract`) treat patterns as regex**,
   not literal strings — escape special characters (`. * + ? ( ) [ ] \`) when you mean them
   literally.
5. **Format-pattern letters are case-sensitive** (`MM` vs `mm`, `yyyy` vs `YYYY`, `HH` vs `hh`)
   — a wrong-case letter silently produces wrong output instead of erroring.
6. **Always pin `spark.sql.session.timeZone` explicitly** at the top of scripts that do
   date/time work, for reproducible results across machines.

---

## Running This Guide Locally

```bash
pip install pyspark   # requires Java 8/11/17 installed and JAVA_HOME set
python your_script.py
```
