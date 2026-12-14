# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 8 of 8 (Final): PyTest and the OS Module

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism
> 4. Polymorphism in code, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (fundamentals, requests, query params, tokens)
> 8. PyTest (concept, basics, classes, errors, parametrize, mocks) and the OS module ← *you are here (last part)*

This part covers **Chapter 8 (PyTest)** and **Chapter 9 (OS module)**.

---

# Chapter 8: PyTest

## 1. What is PyTest and why do we need it?

> **PyTest = Python's testing library.** It's used to write **test cases for your Python functions, classes and utilities**: anything.

### 1.1 Two kinds of testing

| Type | Who does it | What it is |
|---|---|---|
| **UAT (User Acceptance Testing)** | End users / stakeholders / QA team | Business-level checking: "the data isn't matching, fix it." These people don't know Python |
| **Unit / development testing** | **You, the developer** | Testing the **logic you wrote** (functions, classes, utilities) |

PyTest belongs to the **second** layer, which comes **before** UAT. It's **your own testing for your development**, not UAT.

### 1.2 Why you should do it

- Even if a QA team exists, it's the **developer's responsibility** to write unit tests whenever you push code.
- Otherwise you get **back-and-forth**: you say "it's working fine", they say "data isn't matching", you check and find nothing, and they shout. Instead, you say, "Let's write test cases."
- Your code is "right" today, but it can break later. Maybe you created a **newer version** of your utilities and must make sure it is **compatible** and **passes all the tests**.

---

## 2. Project structure and naming rules

PyTest isn't "run anything and it works". You have to follow conventions. Create `Ch-8_PyTest` with **one folder per example** (`1_Basics`, `2_Classes`, `3_CheckErrors`, `4_Parametrized_Testing`, `Mocks`). Each folder has:

- `main.py`: the code you want to test.
- `test_main.py`: the tests.

**Naming convention:** the test file's name should contain **`test`** (as a prefix, `test_main.py`, or suffix, `main_test.py`). PyTest looks for that pattern to discover tests. (You could also move test files into a separate `tests` folder; here they sit beside `main.py` for easy access.)

Install it in your virtual environment:

```bash
pip install pytest
```

---

## 3. Basics: testing a function (`1_Basics`)

### 3.1 The code to test (`main.py`)

```python
def weather_check(temp: float) -> str:
    if temp < 0:
        return "It's freezing outside!"
    elif temp < 15:
        return "It's a bit chilly."
    elif temp < 25:
        return "The weather is pleasant."
    else:
        return "It's hot outside!"

print(weather_check(10))      # It's a bit chilly.
```

### 3.2 The tests (`test_main.py`)

```python
from main import weather_check

# Test cases for weather_check function
def test_weather_check():
    assert weather_check(-5) == "It's freezing outside!"
    assert weather_check(10) == "It's a bit chilly."
    assert weather_check(20) == "The weather is pleasant."
    assert weather_check(30) == "It's hot outside!"


if __name__ == "__main__":
    test_weather_check()
```

Step by step:

1. **Import** the function you want to test (`from main import weather_check`). The file is called `main`, so `from main import ...`.
2. **Write a test function.** Name it starting with **`test_`** (for example `test_weather_check`). Any name technically works, but it's the standard and PyTest looks for the `test_` prefix.
3. **Use `assert`**, the tester. `assert weather_check(-5) == "It's freezing outside!"` means: *call the function with -5; the result must exactly match this string.* If it matches, the check passes; if not, the **test fails**.
4. Add more `assert` lines to cover more cases (negative, chilly, pleasant, hot).
5. `if __name__ == "__main__":` means "only run this when I run *this file directly*, not when it's imported from another file." (Python fundamentals.)

### 3.3 Running it

From the terminal (virtual environment active), give `pytest` the path to your test file (relative path from your working directory):

```bash
pytest Ch-8_PyTest/1_Basics/test_main.py
```

Output (essentially):

```
1 passed in 0.01s
```

(If you forgot to install it you'll get a "pytest not found" error: `pip install pytest`.)

### 3.4 What if the file isn't named `test_...`?

In the demo, the file was renamed to something like `quality_main.py` and running `pytest <that path>` still showed "passed". Because you **pointed PyTest straight at the file**, it ran it. But you should still always use `test_` naming: PyTest's **automatic discovery** (running just `pytest` in a folder) only collects files and functions matching the test pattern (prefix or suffix). The naming also protects you if you make a mistake while importing the module.

---

## 4. Testing classes (`2_Classes`)

Classes aren't more complex to test; you just **import the class, create an object, and `assert`** (exactly the object idea from Part 1).

### 4.1 `main.py`

```python
class weather:

    def weather_check(self, temp: float) -> str:
        if temp < 0:
            return "It's freezing outside!"
        elif temp < 15:
            return "It's a bit chilly."
        elif temp < 25:
            return "The weather is pleasant."
        else:
            return "It's hot outside!"

    def rain_check(self, rain_chance: float) -> str:
        if rain_chance > 0.7:
            return "It's likely to rain. Don't forget your umbrella!"
        elif rain_chance > 0.3:
            return "There's a chance of rain. You might want to carry an umbrella."
        else:
            return "It's unlikely to rain today."
```

### 4.2 `test_main.py`

```python
from main import weather

# Test cases for weather_check method
def test_weather_check():
    w = weather()
    assert w.weather_check(-5) == "It's freezing outside!"
    assert w.weather_check(10) == "It's a bit chilly."
    assert w.weather_check(20) == "The weather is pleasant."
    assert w.weather_check(30) == "It's hot outside!"

# Test cases for rain_check method
def test_rain_check():
    w = weather()
    assert w.rain_check(0.8) == "It's likely to rain. Don't forget your umbrella!"
    assert w.rain_check(0.5) == "There's a chance of rain. You might want to carry an umbrella."
    assert w.rain_check(0.2) == "It's unlikely to rain today."
```

Result: **`2 passed`**, one for each test function.

Notes:

- A **new object is created inside each test function**. That's the recommended basic approach. (PyTest has **fixtures** for sharing setup; this is the basic level.)
- If the class constructor takes parameters, you pass them when creating the object. For different parameter values, create multiple objects (or multiple test functions) with different values.

---

## 5. Testing errors (`3_CheckErrors`)

We should test the **good errors** too: the ones we raise on purpose.

### 5.1 A method that raises an error

```python
    def divide(self, a: float, b: float) -> float:
        if b == 0:
            raise ValueError("Cannot divide by zero!")
        return a / b
```

Dividing by zero is undefined (infinity-like), so we deliberately `raise ValueError` with a message.

### 5.2 Testing the normal behaviour

```python
def test_divide():
    w = weather()
    assert w.divide(10, 2) == 5
    assert w.divide(9, 3) == 3
```

This passes, but **it doesn't prove the error case works**, because we haven't tested that the `ValueError` is raised.

### 5.3 The wrong way

```python
assert w.divide(10, 0) == ValueError("Cannot divide by zero!")   # ❌
```

You can't test an error with a normal `assert ... ==`: the exception is *raised* (it interrupts the code), not *returned*, so this test **fails**.

### 5.4 The right way: `pytest.raises` as a context manager

```python
import pytest

def test_divide():
    w = weather()
    assert w.divide(10, 2) == 5
    assert w.divide(9, 3) == 3

    with pytest.raises(ValueError, match="Cannot divide by zero!"):
        w.divide(10, 0)
```

- `pytest.raises(ValueError, ...)`: the code inside the `with` block **must** raise a `ValueError`; if it doesn't, the test fails.
- `match="Cannot divide by zero!"`: the error **message** must also match.
- Any numerator works (10/0, 1/0, 3/0). It's the zero denominator that matters.
- You need `import pytest`.

Now all **3 tests pass**. This is "checking value errors": errors you define in your own scripts.

> 🔎 **Extra note:** `match` is a **regular-expression search** against the message. A wrong message (for example `match="nope"`) fails with *"Regex pattern did not match"*, which is useful to confirm your test really checks what you think.

---

## 6. Parametrized testing (`4_Parametrized_Testing`)

### 6.1 The problem

`assert` statements are the backbone of testing; more asserts means more edge cases covered. But stuffing many `assert` lines into one function **looks messy** and isn't good practice when there are many cases.

> "Parametrized testing" is a **concept**, not a separate component. PyTest implements it through a decorator.

### 6.2 The solution: `@pytest.mark.parametrize`

```python
from main import weather_check
import pytest


@pytest.mark.parametrize("temp,expected", [
    (-5, "It's freezing outside!"),
    (10, "It's a bit chilly."),
    (20, "The weather is pleasant."),
    (30, "It's hot outside!")
])
def test_weather_check(temp, expected):
    assert weather_check(temp) == expected
```

How it works:

- The first argument names the **two variables**: `"temp,expected"` (the input, and the expected output).
- The second argument is the **list of cases**; each tuple is `(input, expected_output)`.
- The test function takes those two variables as parameters, and contains **just one `assert`**.
- PyTest automatically **runs the test once per tuple**, putting each pair into `temp` and `expected`. You've turned hard-coded asserts into **variables/data**. It's a better way to test.

Running it gives **`4 passed`**, one per case. (With `-v` you can see each case listed separately.)

> 🔎 **Extra note: running from the project root.** In this repo every example folder has a file called `test_main.py` (and a `main.py`). If you run `pytest` from the **parent** folder, PyTest can complain about **duplicate test file names** ("import file mismatch" or collection errors). Simplest fix: run PyTest **inside each example folder**, or give the test files unique names.

---

## 7. Mocks (`Mocks`)

### 7.1 The requirement

You have a utility that **calls an API** (data engineers make a lot of API calls). Here's `main.py`:

```python
import requests

def api_call(url):

    import requests
    response = requests.get(url)
    return {"data": response.json()}
```

You *could* test it with the real API. But you shouldn't:

- The **server side** can fail: the API may be **down** while you test, and your test would fail even though **your code is fine**. That's not under your control.
- In a big code base one server error can create **10+ linked errors**, and you'd spend ages debugging before discovering it was a server issue.

> You are writing **unit tests for your own code**. So you **mock** the API: use **sample (fake) information** instead of making the real call. "Check my function's logic; don't worry about the API's response."

Mocks are **optional**. If you want server-side errors included in your tests, skip them. But if you want to remove those confusions, mock.

### 7.2 The test

```python
from main import api_call
import pytest

def test_api_call(mocker):

    mock_get = mocker.patch("main.requests.get")
    mock_get.return_value.json.return_value = {"main": {"key": "value"}}

    result = api_call("https://api.openweathermap.org/data/2.5/weather?q=London&appid=1234567890")
    assert result == {"data": {"main": {"key": "value"}}}
```

Line by line:

- **`mocker`** is a **fixture** you take as a parameter; you don't create it.
- **`mocker.patch("main.requests.get")`**: "wherever `main.py` uses `requests.get`, replace it with a fake." `"main.requests.get"` = file `main` → module `requests` → function `get`.
- **`mock_get.return_value.json.return_value = {...}`**: when the code calls `requests.get(...)` it gets a fake response, and when it calls `.json()` on that, it returns **this dictionary**. Put the structure your real API would return (the demo assumes a `main` key containing key/value pairs). You could also set a status code (like 200), but that's optional.
- Call your function normally, then **`assert`** the result equals what you expect: the function wraps the JSON in `{"data": ...}`.

No real network request is made; the test runs against the fake response.

### 7.3 The two errors you'll hit (and the fixes)

1. **`fixture 'mocker' not found`**
   `mocker` comes from a **separate plugin**, not from PyTest itself. Install it:
   ```bash
   pip install pytest-mock
   ```
   (Modern tools like `uv` may pull it in automatically, but plain `pip` doesn't.)

2. **`module 'main' has no attribute 'requests'`**
   `mocker.patch("main.requests.get")` looks for `requests` **at the file (module) level of `main.py`**. So **`import requests` must be at the top of `main.py`**, not only inside the function. (That's why the file has `import requests` at the top.)

> 🔎 **Extra note:** the rule of thumb is **"patch where it is used"**: the string you pass to `patch` is the path as seen from the module being tested (`main.requests.get`), not the library's original location.

> 🔎 **Extra note (validated):** this same behaviour can be reproduced with Python's built-in `unittest.mock.patch("main.requests.get")`; `pytest-mock`'s `mocker` is just a friendlier wrapper around it. The call returned `{'data': {'main': {'key': 'value'}}}` without touching the network.

### 7.4 A tip on AI and testing

Writing test cases is an area that **AI / code agents can largely automate**: build your utilities, then ask an AI coding agent to write the tests. Your real value is writing good functions, classes and objects. But you **still need the fundamentals** (what `assert` is, how the tests work) so that you understand what the AI wrote. Don't be someone who doesn't know what's been generated.

> 💡 **Connect it to what you already know:** unit tests with mocks are the Python version of testing a transformation function on a tiny in-memory dataset instead of the production table. In a Databricks/PySpark project, you'd test your transformation function on a small hand-made DataFrame, and mock the API call or storage read, so a flaky upstream never fails your test suite.

---

# Chapter 9: The OS Module

## 8. Why the OS module matters for data engineers

> **OS module = Python's operating-system module**: it lets you work with the **file system** (create folders, create files, read the contents of folders, and so on).

Imagine a big code base or working directory with nested folders and many files. With the OS module you can navigate and manage all of that using Python.

### 8.1 Why this matters in pipelines

Data engineers automate everything. A typical pipeline:

```
Extract (e.g. Parquet files)  →  Raw layer  →  Silver layer  →  Curated layer
```

Each layer **reads from the previous and writes to the next**. You can't write static code; you need **dynamic code that scans the files and picks the latest ones automatically**. A very common industry standard is to **name files with the timestamp/date of ingestion**, so you can do **incremental loading** by reading **file names** and picking only the new ones.

So how do you read the folders and file names? Not with raw Python `os` on big platforms, but with the **platform utilities**:

- **Databricks:** `dbutils.fs`
- **Microsoft Fabric:** `notebookutils.fs`

These do **the same things** you'll learn here with the OS module. If you know the OS module, these will be a piece of cake; if not, you'd be lost reading that code. You may also use the OS module directly sometimes. For example, in **Apache Airflow** you write Python to create directories on worker machines.

> 💡 **Connect it to what you already know:** `os.listdir` / `os.path.join` correspond to `dbutils.fs.ls` / path concatenation in Databricks, and to a Get Metadata (child items) activity in ADF. Same idea: list a folder, filter names, decide what's new.

---

## 9. OS module basics (`1_basics.py`)

Use a **Python file** (not a notebook): in notebooks, paths and `__file__` behave differently.

```python
import os
```

### 9.1 Current working directory

```python
print(os.getcwd())
```

Gives the **current working directory**: the **root of the project** (where the project folder is hosted / where you're running from).

> **Working directory ≠ directory of the file.** The directory of the file is the folder the file sits in (for example `Ch-9_OS`). The working directory is the root folder you're running from. This is also the explanation behind the relative-path problems you saw in earlier parts.

### 9.2 Absolute path of the current file

```python
print(os.path.abspath(__file__))
```

`__file__` refers to the **current file**; `os.path.abspath` gives the **full path** to it.

### 9.3 The directory that contains the file

```python
print(os.path.dirname(os.path.abspath(__file__)))
```

`os.path.dirname` returns **only the directory** (the path up to the folder, without the file name).

### 9.4 List the contents of a directory

```python
print(os.listdir())
```

Lists everything (files and folders) in the **current working directory**.

### 9.5 Is it a file or a directory?

```python
for i in os.listdir():
    if os.path.isfile(i):
        print(f"{i} is a file")
    elif os.path.isdir(i):
        print(f"{i} is a directory")
```

`os.path.isfile` and `os.path.isdir` tell you which. (In the demo, everything in the project root was a folder.)

---

## 10. The real data-engineering use case: incremental loading

### 10.1 Setup

Inside `Ch-9_OS`, create a **`Data`** folder with date-named CSV files:

```
Ch-9_OS/
├── 1_basics.py
└── Data/
    ├── 2026-01-01.csv
    ├── 2026-01-14.csv
    └── 2026-01-15.csv
```

Goal: load **only the new data**. Suppose the **last load was `2026-01-14`**, so only `2026-01-15.csv` is new.

### 10.2 Building the path to the `Data` folder

- `os.listdir()` with no argument lists the **working directory**.
- `os.listdir(os.path.dirname(os.path.abspath(__file__)))` lists the **file's folder** (`Ch-9_OS`: you'll see `1_basics.py` and `Data`), but we want the **contents of `Data`**.
- So we add `Data` to the path with **`os.path.join`**:

```python
os.path.join(os.path.dirname(os.path.abspath(__file__)), "Data")
```

`os.path.join(path, "Data")` **joins** path parts together correctly for your operating system (this also solves the Windows-versus-Mac slash problem from earlier). Now this path can be passed to `listdir`:

```python
os.listdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), "Data"))
# ['2026-01-01.csv', '2026-01-14.csv', '2026-01-15.csv']
```

You can list all the CSV file names. This works with **zero setup**. On Databricks/Fabric you'd first have to connect to cloud storage (for example ADLS Gen2) or set up a lakehouse. Here you can play with it freely.

### 10.3 The incremental-load loop (`1_basics.py`)

```python
import os

last_load = "2026-01-14"
for i in os.listdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), "Data")):
    if i.split(".")[0] > last_load:
        # Logic to process the file
        print(f"Processing {i} new file")
```

Explanation:

- `i` is a file name like `2026-01-15.csv`.
- **`i.split(".")[0]`** splits on the dot and takes the first part (`2026-01-15`), removing the `.csv` extension.
- If it is **greater than `last_load`**, it's a **new file**, so process it. Otherwise it's already processed, so do nothing.
- Put your **custom processing logic** where the print is.

Output:

```
Processing 2026-01-15.csv new file
```

The files for `01-01` and `01-14` are ignored. **That's incremental loading**, and you can't ignore it in the big-data world: you can't process all the data every time. That's why the OS module is "non-negotiable" for data engineers. It's used a lot with PySpark and data lakes in Databricks.

> 🔎 **Extra note:** comparing date strings with `>` works only because the format is **`YYYY-MM-DD`** (year first, zero-padded), so alphabetical order equals chronological order. A format like `15-01-2026` would break this comparison. Also, `pathlib.Path` is a modern alternative to `os.path`; both are widely used.

---

## 11. Quick revision recap

**PyTest**
- Unit tests = **developer testing**; UAT = end-user testing (different layer). Write unit tests whenever you push code.
- Files: `main.py` + `test_main.py`; test functions start with `test_`. `pip install pytest`; run `pytest path/to/test_main.py`.
- `assert func(x) == expected` → pass/fail. Import the function (or class and create an object) first.
- Errors: `with pytest.raises(ValueError, match="message"):`. You can't `assert` an exception with `==`.
- Many cases: `@pytest.mark.parametrize("temp,expected", [(…), (…)])` with a single `assert`.
- Mocks: `pip install pytest-mock`; `mocker.patch("main.requests.get")`; set `mock_get.return_value.json.return_value = {...}`; keep `import requests` at the **top of the module**. Protects tests from server-side failures.
- AI can generate tests, but you still need to understand them.

**OS module**
- Works with the file system; the foundation for understanding `dbutils.fs` and `notebookutils.fs`.
- `os.getcwd()` (working directory), `os.path.abspath(__file__)` (full path of the file), `os.path.dirname(...)` (its folder), `os.listdir(path)` (contents), `os.path.isfile` / `os.path.isdir`, **`os.path.join`** (build paths).
- **Incremental loading:** list files, strip the extension (`split(".")[0]`), compare the date in the file name with `last_load`, process only the newer ones.

### Self-check questions

1. What's the difference between unit testing and UAT, and who does each?
2. What are the naming rules for test files and test functions? How do you run the tests?
3. What does `assert func(x) == "…"` do when it matches / doesn't match?
4. How do you test a class method? Where should the object be created?
5. Why can't you test a raised exception with `assert ... ==`, and what do you use instead? What does `match` do?
6. How does `@pytest.mark.parametrize` clean up repeated asserts? How many tests does a 4-tuple list create?
7. Why mock an API call? Write the three key lines of a `mocker.patch` test.
8. What two errors can occur when using `mocker`, and what fixes them?
9. Difference between `os.getcwd()` and `os.path.dirname(os.path.abspath(__file__))`?
10. Write the loop that processes only files newer than `last_load`, and explain why date-named files make this possible.

---

# Final summary: the whole course on one page

| Chapter | Core takeaway |
|---|---|
| **1. OOP** | A class is a bundle of related functions and variables. Constructors (`__init__`) take per-object values; `self` is the object. Encapsulation is by naming convention (`_protected`, `__private`). Methods: instance, class (`cls`), static. Dunder methods. |
| **2. Inheritance** | `class child(parent)`. Single, several children of one parent, multi-level chains, and two parents. Closest member wins; ask for all parent attributes in the child's constructor. |
| **3. Polymorphism and decorators** | Same action, different implementation. A decorator is a function that wraps another function (`@decorator`), seen in Spark pipelines and Airflow. |
| **4. Multi-threading** | `ThreadPoolExecutor` runs I/O-bound tasks in parallel (25 s → 5 s). |
| **5. Pydantic** | `BaseModel` schemas validate and parse data: coercion vs strict, `Field` rules, `Optional`, `Literal`, `model_dump`. |
| **6. Async** | One thread used fully; event loop + coroutines; `async`/`await`; `gather` for many tasks; never block with synchronous calls. |
| **7. APIs** | API = middleman; endpoints; `requests` GET/POST; `params`; headers and auth (Bearer/JWT, API key, Basic); status codes. |
| **8. PyTest** | `assert`, `pytest.raises`, `parametrize`, and mocks for tests that don't depend on servers. |
| **9. OS module** | Navigate the file system and build incremental loads by comparing file names to the last load. |

**You've completed all 8 parts.** For revision, the quickest route is: read each part's recap, then the self-check questions, and go back to the code only where you can't answer.
