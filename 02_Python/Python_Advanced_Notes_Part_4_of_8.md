# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 4 of 8: Polymorphism in Code, Decorators, and Multi-Threading

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism
> 4. Polymorphism in code, decorators, multi-threading ← *you are here*
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

This part covers **Chapter 3 (Polymorphism and Decorators)** and **Chapter 4 (Multi-Threading)**.

---

# Chapter 3, Section A: Polymorphism in code

You already know the idea from Part 3: **many forms of the same thing**. Now let's see it in code (`1_polymorphism.py`).

## 1. The three classes

We simulate three data sources. Each class has the **same method name (`fetch`)** but **a different implementation**:

```python
class api_fetch:
    def fetch(self):
        print("Fetching data from API...")


class database_fetch:
    def fetch(self):
        print("Fetching data from Database...")


class s3_fetch:
    def fetch(self):
        print("Fetching data from S3...")
```

## 2. Using them

Create an object and call `fetch`:

```python
obj = api_fetch()
obj.fetch()           # Fetching data from API...
```

Now switch the source. You **don't touch** `obj.fetch()`; you only change the class:

```python
obj = database_fetch()
obj.fetch()           # Fetching data from Database...
```

That's how you build utilities where **the method stays the same** even though the work behind it differs. It fits perfectly when the **goal is the same** but there can be **multiple "clients" (implementations)** doing it: fetching data from many different sources, each with its own class. You can then manage the classes independently.

## 3. "Why not just one class with many methods?"

Someone might say: *"I could create one `data_fetch` class with methods `api_fetch()`, `database_fetch()`, `something_fetch()`."* You can, but:

- It is **not scalable**.
- When you make upgrades it is **risky**: you're editing one big class that is already in production, and **in production you can't take risks**. The best way is to make sure that existing code will not break.
- With separate classes, adding or upgrading one source doesn't touch the others.

> There are **infinite ways** to do a single task in programming. It's about creativity, but also about **how easily you'll be able to manage, upgrade and maintain** it later. When you build solutions for organisations, think about the future.

## 4. One-line definition to memorise

> **Polymorphism = same action, different implementation.**
> (Same method name/functionality across classes; different logic inside each.)

There are many other forms of polymorphism you'll see as you read code, but this is the simplest and most important one. The word is scary, the concept is not.

---

# Chapter 3, Section B: Decorators

## 5. Why decorators? Where have you already seen them?

Decorators are growing rapidly in modern data engineering. Look at modern framework code:

- **Spark Declarative Pipelines** (the modern way of writing PySpark pipelines): you write a function, and on top of it put something like `@dp.materialized_view`.
- **Apache Airflow's Task API** (the modern way to write Airflow code): you'll see `@dag` and `@task` above functions.

That `@something` on top of a function is a **decorator**. It's a **declarative** style: you don't do everything inside your function; you *declare* what the function is, and the framework handles the rest.

## 6. The concept (before any code)

1. You write a simple Python function. This is your logic, and you **don't want to change it**.
2. But you want to **modify its behaviour a little**: something should happen **before** and **after** it.
3. So someone writes a **decorator**. You keep your function exactly as is and put `@decorator_name` on top.
4. The result: the function now runs **with the decorator's extra steps around it**.

A simple example: the decorator prints **"hello bro"** before the function runs and **"bye bro"** after. You never wrote those two prints; the decorator added them. A decorator could just as well fetch data, write data, create a table, and so on.

How this relates to Spark: you only write the transformation (for example, return a table). Because of the decorator, the framework also reads the data and writes the data around your code. Your function gets **wrapped into a new function** that does more than you wrote.

## 7. Two ways decorators help you

1. If you're building utilities, business logic or transformation logic for your organisation, you can **create your own decorators**.
2. If you're **using** decorators from frameworks, once you understand what a decorator is and how it's built, you can **work with these modern frameworks easily**.

A candid note: in most cases you'll **use** decorators rather than create them. In many organisations they're still a relatively new way to build utilities, while classes, objects and inheritance are more established. But if you know how a simple decorator is built, you'll **not be intimidated** when you see `@something` in modern code. You'll know "this wraps my function", and you'll write better code and be comfortable with the modern approach in the data domain. (Code written 10 or 15 years ago isn't necessarily bad; the advice is simply to **upgrade yourself**.)

> The `@` symbol is read "at the rate" in some regions.

## 8. Building a decorator step by step (`2_decorators.py`)

### Step 1: a normal function

```python
def fetch_data(url: str, path: str):
    return f"Fetching data from {url} and saving to {path}"

response = fetch_data("https://example.com/data", "/tmp/data.csv")
print(response)
```

Output: `Fetching data from https://example.com/data and saving to /tmp/data.csv`

(It uses `return` rather than `print`, which is better since printing would keep dumping to the console.)

### Step 2: a decorator is just a function

> **A decorator is nothing but a function that takes another function as its argument.**

When you write `@something` above a function, that `something` receives your **entire function** as a parameter.

```python
def my_decorator(fx):          # fx = the function being decorated
    ...
```

(`fx` is a common name; the key idea is "function as an argument".)

### Step 3: define an inner function (the "main function")

Inside the decorator, create another function (commonly called `mainfunc` / `wrapper` for readability; any name works):

```python
def my_decorator(fx):

    def mainfunc(*args):
        ...
```

- `*args` means **"accept all positional arguments"**. We don't know whether your function takes two arguments or ten, so we accept them all. When we later call the decorated function, whatever arguments are passed get funnelled into `*args`.
- This inner function is where the logic runs.

### Step 4: do things before/after and call the original function

```python
def my_decorator(fx):

    def mainfunc(*args):
        print("Before calling the function")
        response = fx(*args)               # call the ORIGINAL function
        print("After calling the function")
        return response

    return mainfunc
```

Details:

- The original function's name is no longer `fetch_data` inside the decorator; **its name here is the parameter name, `fx`**. So you call `fx(*args)`.
- Whatever it returns, we store as `response`.
- Instead of `print` statements, you could write any logic: create a table, write a file, log something, and so on.
- We then **return `response`** (optional, your choice, but normally you return it).
- Finally we **return `mainfunc`**, the inner function itself (not a call, no brackets). The decorator hands back the new, wrapped function.

### Step 5: apply it with `@`

```python
@my_decorator
def fetch_data(url: str, path: str):
    return f"Fetching data from {url} and saving to {path}"


response = fetch_data("https://example.com/data", "/tmp/data.csv")
print(response)
```

Output:

```
Before calling the function
After calling the function
Fetching data from https://example.com/data and saving to /tmp/data.csv
```

Flow: you call `fetch_data(...)` → Python actually runs `mainfunc` → prints "Before" → runs your real `fetch_data` → prints "After" → returns the result → you print it.

> 🔎 **Extra note: what `@` really does.** `@my_decorator` above `def fetch_data` is shorthand for `fetch_data = my_decorator(fetch_data)`. That's why `fetch_data` now refers to `mainfunc`.

> 🔎 **Extra note: two gotchas of this minimal decorator.**
> 1. It only accepts **positional** arguments. Calling `fetch_data(url="u", path="p")` raises `TypeError: ... got an unexpected keyword argument 'url'`. To also accept keyword arguments, use `def mainfunc(*args, **kwargs)` and call `fx(*args, **kwargs)`.
> 2. After decoration, `fetch_data.__name__` is `"mainfunc"` and the docstring is lost. Putting `@functools.wraps(fx)` on top of `mainfunc` preserves the original name and docstring (useful for logging and debugging).

## 9. A live example: a pandas decorator (`3_decorator_pandas.py`)

Goal: build something similar to what the Spark decorator does. You write a function that **reads** data and returns a DataFrame. The decorator **automatically saves** that DataFrame in Parquet format.

- Your function: read `orders.csv` with pandas and return the DataFrame.
- The decorator: call your function, get the DataFrame, **write it as Parquet**, return it.

```python
def pandas_decorator(fx):

    def mainfunc(*args):
        response = fx(*args)                 # this is a DataFrame
        # Do some pandas specific processing here
        response.to_parquet("Ch-3_Polymorphism&Decorators\\temp.parquet")
        return response

    return mainfunc


@pandas_decorator
def csv_to_parquet(file_path: str):
    import pandas as pd
    df = pd.read_csv(file_path)
    return df


response = csv_to_parquet("Ch-3_Polymorphism&Decorators\\orders.csv")
print(response.head())
```

What happens:

1. You call `csv_to_parquet(path)`.
2. The decorator runs your function, gets the DataFrame back (`response`).
3. It writes `temp.parquet` in the folder.
4. It returns the DataFrame, so you can still print it.

Result: **you never wrote the logic to save as Parquet inside your function**; the decorator did it. That's the same idea as Spark's decorators doing the read/write for you.

**Practical notes:**

- Put **your own paths** in. The demo used Windows-style paths, and a double backslash (`\\`) because `\` is an escape character in Python strings. **On a Mac, use forward slashes** (`"Ch-3_Polymorphism&Decorators/orders.csv"`), or better, build paths with `os.path.join` / `pathlib` (covered in the OS chapter).
- Writing Parquet requires a Parquet engine (`pyarrow`) in your virtual environment: `pip install pyarrow`.
- If you see "No such file", it's the **working directory / relative path** issue from Part 2.
- This decorator was created on the fly, which is precisely how you learn: you can build utilities like this for your organisation. You can keep all the decorators in a separate module in the back end and simply **import** them. It's clean.

> 💡 **Connect it to what you already know:** think of a decorator like a reusable pipeline wrapper: the "logging + retry + write-to-sink" behaviour sits outside your transformation logic, so every notebook/function gets it by adding one line, much like attaching a common pre/post step around an activity.

---

# Chapter 4: Multi-Threading

## 10. Why this matters

Multi-threading is very important for any data engineer or data professional. You'll mostly see it used in **orchestration** (running many tasks together), not usually in heavy data processing, though on a single machine it can also be a way to do the work.

**What about multi-processing?** You don't need to learn it here. With multi-processing you can face issues with data whose state cannot be distributed. Multi-threading is what you should use **wherever you can**.

## 11. The problem

Say you have a function that takes an argument (for example `x`). You want to run it many times with different values (`x=1`, `x=2`, …, eight times, or a thousand).

The normal way: call it for each value **one after another**. Each call must finish before the next starts. That's fine for something tiny, but you feel the pain when the function does **heavy lifting**: importing data, extracting data, making **API calls** where you must **wait for the response**. You can't sit and wait for each one in sequence, especially with thousands of calls.

## 12. The solution: run them together

> Instead of running independent function calls one by one, **run all of them together** using a **ThreadPoolExecutor**.

**ThreadPoolExecutor vs multi-threading:** they're the same thing. `ThreadPoolExecutor` is the **modern and better** way to run multiple threads. The older ways (`threading.Thread(...)` then starting it, `thread.submit`-style approaches) involve a lot of overhead because you manage each thread yourself. With a pool executor, you release all the threads together and it manages them.

### What the Python documentation says (key points)

- The **`threading`** module provides **thread-based parallelism**: it runs multiple threads (smaller units of a process) concurrently within a **single process**, **sharing memory space**.
- Threads are especially useful when tasks are **I/O-bound** (input/output bound): **file operations, network requests, API calls**, where much of the time is spent **waiting for external resources**. When you call an API you aren't "talking" to anyone; you send the request and sit idle until it responds.
- Using `threading.Thread` directly is the older way: create a thread, launch a thread, lots of overhead.
- The **`concurrent.futures`** module offers a **high-level interface** (`ThreadPoolExecutor`) to push tasks to background threads **without blocking** the calling thread. It is always available in modern Python.
- **Multiprocessing** is for **CPU-bound** tasks (heavy computation). Multi-threading is for tasks that depend on **I/O**, not the CPU.
- **`asyncio`** is a different approach to a similar problem (covered in Part 6). Async and multi-threading are different things.

## 13. Code (`1_multi-threading.py`)

### Step 1: a function that simulates an API call

```python
import time

def fetch_data(url: str):
    print("Fetching data from:", url)
    time.sleep(5)                       # simulate 5 seconds of waiting for an API
    print("Data fetched from:", url)
    return "Data from " + url
```

`time.sleep(5)` simulates real-world waiting so you can clearly see the difference.

### Step 2: a list of URLs

```python
urls_list = ["https://example.com/api/data1",
             "https://example.com/api/data2",
             "https://example.com/api/data3",
             "https://example.com/api/data4",
             "https://example.com/api/data5"]
```

### Step 3: the traditional way (sequential)

```python
for url in urls_list:
    fetch_data(url)
```

It fetches the first URL (waits 5 seconds), then the second, and so on. Total: **5 × 5 = 25 seconds**. With hundreds of URLs, or big data taking minutes each, you can't wait for that.

### Step 4: the ThreadPoolExecutor way

```python
from concurrent.futures import ThreadPoolExecutor

results = []
with ThreadPoolExecutor(max_workers=len(urls_list)) as executor:
    futures = executor.map(fetch_data, urls_list)
    results.extend(futures)

print(results)
```

Explanation:

- **Imported from `concurrent.futures`.**
- **Used with a context manager (`with`)** so the pool is managed and cleaned up automatically.
- **`max_workers`** = how many threads run at the same time.
  - For full parallelism, make it the **size of your list** (here `len(urls_list)`, not hard-coded).
  - If you have thousands of URLs, don't create thousands of workers; use something like 100 or 200 and it'll run in **batches**.
- **`executor.map(function, iterable)`** runs the function for **each item** of the list. It automatically does the `submit` for the first item, second, third, and so on.
- **`futures`** is the industry-standard name for what `map` returns.
- **Why `results.extend(futures)`?** The futures are only available while the executor context is open. Once the `with` block ends they're gone. To use the results afterwards (print, log, save, build a monitoring pipeline, create JSON files per run…), **store them in your own list**.

**The alternative: `submit` in a loop**

```python
with ThreadPoolExecutor(max_workers=5) as executor:
    for url in urls_list:
        executor.submit(fetch_data, url)     # function, then its argument
```

This works too, one submit per URL. `executor.map` is the neater way, so prefer it.

### Result

Instead of waiting 25 seconds, everything finishes in about **5 seconds**. All five "Fetching data from…" lines print together at the start, and all five "Data fetched…" lines appear together about 5 seconds later. Every call ran **in parallel**.

(I ran it with a 1-second sleep to double check: sequential took 5.0 s, the pool took 1.0 s, and the results came back in the original order.)

### What if my function needs multiple parameters?

> Best practice: **a function that is mapped should have only one parameter.** If you need multiple values, **pass a dictionary** (instead of a string) as that single parameter and read the keys inside the function. The variable should be only one.

> 🔎 **Extra note:** `executor.map` returns results **in input order**, even if the threads finish in a different order. And if one call raises an exception, it is raised when you iterate over the results, so wrap that part in `try/except` if you need to handle failures.

## 14. Where you'll use it

This example is data extraction, but multi-threading is most commonly used for **orchestrating workflows**. For example, if you have one Python script to run many times, you can create threads and release them together. It depends entirely on your requirements and how you want to do the work.

> 💡 **Connect it to what you already know:** this is the Python-level equivalent of a ForEach activity with a high batch count (parallel iterations) in ADF, or launching several independent API pulls at once inside a Databricks job. Threads shine here because the wait is on the network, not the CPU.

---

## 15. Quick revision recap

**Polymorphism**
- Same method name across classes, different implementation: *same action, different implementation*.
- Swap objects by changing the class only; calling code stays the same.
- Separate classes are more scalable and safer to upgrade in production than one giant class with many methods.

**Decorators**
- A decorator is **a function that takes a function and returns a new (wrapped) function**.
- Structure: `def deco(fx): def mainfunc(*args): ...; return mainfunc`.
- Apply with `@deco` above the function (equivalent to `f = deco(f)`).
- Use `*args` so any number of arguments pass through; call the original as `fx(*args)`; return its result.
- Seen in modern frameworks (Spark declarative pipelines, Airflow Task API). More often you **use** them than create them, but knowing how they work removes the mystery.
- Pandas example: decorator saves the returned DataFrame as Parquet automatically.
- Extras: handle `**kwargs`, use `functools.wraps`.

**Multi-threading**
- For **I/O-bound** work (API calls, file/network operations), where you mostly wait.
- Use **`ThreadPoolExecutor`** from `concurrent.futures` (modern, less overhead than raw `threading.Thread`).
- `with ThreadPoolExecutor(max_workers=N) as executor: futures = executor.map(func, items)`.
- Store results in your own list before the `with` block ends.
- 5 calls of 5 seconds each: sequential 25 s vs parallel ~5 s.
- One parameter per mapped function; use a dictionary for many values.
- Multi-processing is for CPU-bound work and not needed here; `asyncio` is a different approach (Part 6).

### Self-check questions

1. Show polymorphism with three classes. Why is it better than one class with many fetch methods?
2. What is a decorator in one sentence? What does `@my_decorator` do to the function underneath?
3. Why does the inner function use `*args`?
4. Why does the decorator return `mainfunc` (without brackets)?
5. What does the pandas decorator add automatically? What do you change on a Mac?
6. Which kinds of tasks benefit from multi-threading, and why not CPU-heavy ones?
7. How do you decide `max_workers` for 5 URLs vs 5,000 URLs?
8. Why do you copy `futures` into a list? What if the function needs several parameters?

---

**Next up (Part 5):** Chapter 5, **Pydantic**: what data validation and parsing mean, why it beats `TypedDict` and dataclasses, then basics, fields, and serialization.
