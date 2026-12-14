# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 6 of 8: Asynchronous Python (`asyncio`)

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism
> 4. Polymorphism in code, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`) ← *you are here*
> 7. APIs (fundamentals, requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

This part is **Chapter 6**. A fair warning: asynchronous Python is one of the more complex topics here. It isn't impossible; it just takes some extra effort to understand. Once you get the model in your head, the code is tiny.

---

## 1. Why asynchronous Python matters

Python used to do only **synchronous** work, which is part of why it lagged behind languages like JavaScript for some kinds of workloads. Now Python supports **asynchronous programming**, and that is one of the major reasons Python has become the go-to choice for building things in data and AI (the number-one choice in data; one of the best in AI).

**When does it matter?**

- On a local machine for hobby projects, normal Python is fine.
- In **production**, where you must handle many tasks efficiently, you need async.
- As a data engineer you'll often collaborate with **backend developers** who build things for your data use cases. If you understand async Python, your collaboration and integration with them is far better; without it, it would be very difficult.

---

## 2. The core idea, built up from a picture

### 2.1 The synchronous problem

Say you have a simple function that makes an **API call**, and another function `execute()` that calls it:

```python
def execute():
    response = api_call()      # takes at least ~5 seconds
    return response
```

When you run Python code, work is done by a **thread**. Think of a thread as a **worker** that performs everything you do in Python (a software-level concept that sits on top of hardware, OS and CPU cores).

In normal (synchronous) Python:

- The thread makes the API call and then **waits for 5 seconds**. It is **blocked**.
- But think about what's really happening: during an API call, **your computer's resources aren't being used**. The work is executed on the **other machine/server**. Your thread is simply **idle**.
- A thread isn't a human; it can work 24/7. Letting it sit idle is a waste of resources.

### 2.2 The asynchronous solution

> **If the thread is idle (waiting), give it another task.**

- The thread makes the API call (Task 1), sees it has to wait 5 seconds, and says: "I'll be back." It picks up Task 2, maybe sees that it's waiting too, and picks up Task 3. When any waiting task has its response ready and the thread is free, it goes back to finish that one.
- In the example: one thread did **three tasks** during the time it would otherwise have completed only one.

**Important rule:** it all depends on the **state of the thread**.

| Situation | Thread state | What happens |
|---|---|---|
| Waiting on something external (API call, sleep) | **Idle** | The thread jumps to the next task |
| Actually busy computing | **Not idle (engaged)** | It finishes that task before moving on |

This is called **thread management**.

### 2.3 How is this different from multi-threading?

- **Multi-threading:** you create **one thread per task** (three tasks → three threads).
- **Asynchronous Python:** you create **only one thread** and **use it fully**. You never let it sit idle; you keep giving it work.

An office analogy: if you only have 2 days of work in the week and are idle for the other 3, no manager lets you just sit on a sofa; they'll find you more work. The thread is you; the one assigning more work is the event loop.

### 2.4 The event loop = the manager

> **Event loop:** the manager of your thread. It keeps looking at your tasks: "Are you busy with this one? You're waiting? Take this other task meanwhile. Done with that and still waiting? Take a third. The first one's response has arrived? Go back and finish it."

**Goal: the thread should never sit idle.** That's it.

### 2.5 Coroutines = the tasks

How is each task defined? Each task is a function, but a special kind: a **coroutine**.

- Each asynchronous function = a **coroutine** = a task.
- When you run a coroutine, you **start the event loop**. The event loop looks at what's inside and manages it.

Summary chain: **event loop** (manager) → **coroutines** (tasks) → goal: **keep the thread busy**.

---

## 3. Code: the basics (`1_basics.py`)

Create a `Ch-6_Async` folder and a file `1_basics.py`. The library is **`asyncio`** (asynchronous input/output), which is for I/O-bound tasks where a thread gets blocked or released.

### 3.1 A normal (synchronous) function first

```python
import time

def main():
    print("Hello")
    time.sleep(3)
    print("World")

main()
```

You see `Hello`, then a 3-second wait, then `World`. During those 3 seconds your thread is **locked**. It's sleeping but still occupied, because this is synchronous Python.

### 3.2 Make it a coroutine with `async def`

Adding the keyword **`async`** before `def` turns it into a **coroutine function**. To run a coroutine you can't just call it; you must start the event loop with **`asyncio.run(...)`**:

```python
import asyncio
import time

async def main():
    print("Hello")
    time.sleep(3)      # <- still synchronous library!
    print("World")

asyncio.run(main())
```

Surprise: it **still waits** the same way. Why?

### 3.3 The big gotcha: `time.sleep` is a synchronous library

> **Even inside an `async` function, if you use a synchronous library, the code still behaves synchronously.**

The `time` module is synchronous. You must use **asynchronous versions** of libraries. Many older packages are written in the synchronous style, so check the package documentation/repository to see whether it supports async. For sleeping, asyncio provides **`asyncio.sleep`**.

### 3.4 Use `asyncio.sleep`

```python
import asyncio

# Coroutine function
async def main():
    print("Hello")            # prints immediately
    await asyncio.sleep(3)    # the thread is idle here
    print("World")            # executed right after the thread is idle

# Run the main coroutine
asyncio.run(main())
```

Here's what happens in sequence:

1. `asyncio.run(main())` starts the event loop and enters the coroutine.
2. `Hello` prints immediately.
3. It reaches `sleep`: the thread is now **idle**. The event loop says, "Why sit here for 3 seconds? Do your next task."
4. The sleep still takes 3 seconds, but **your resources are not locked**; the thread can do other work.

> (A subtlety: if there's literally nothing else to run, you'll still see a 3-second pause between `Hello` and `World`. The difference is only visible when other tasks are available, as in the gather examples below.)

### 3.5 What does `await` do?

> **`await` is a guard rail.** It says: "Don't jump to the next step until this one has completed, **but release the thread while you wait**."

Compare:

| | Synchronous `time.sleep(3)` | Asynchronous `await asyncio.sleep(3)` |
|---|---|---|
| Output | Hello, wait 3 s, World | Hello, wait 3 s, World |
| What the thread does while waiting | **Locked** | **Released** to do other tasks |

The result looks the same, but with better resource management, and that's the whole point. In production you must make sure threads are used efficiently.

---

## 4. Code: awaiting an API call (`2_await_api.py`)

### 4.1 The synchronous version (the goal to replicate)

```python
import time

def api_call():
    time.sleep(3)
    return "orders data"

def execute():
    print("Executing API Call")
    result = api_call()
    print("Data Fetched: ", result)

execute()
```

Output: `Executing API Call` → 3-second wait → `Data Fetched:  orders data`.

(`api_call` simulates a server; think of it as a pretend API.)

### 4.2 The asynchronous version

```python
import asyncio

async def api_call():
    await asyncio.sleep(3)
    return "orders data"


async def execute():
    print("Executing API Call")
    result = await api_call()
    print("Data Fetched: ", result)


asyncio.run(execute())
```

Key rules:

- If a function calls another function **asynchronously**, **both must be `async`** (and the call must be awaited).
- You **must `await`** the call. We can't print `result` until we actually have the data, so we wait for it.

### 4.3 Error 1: forgetting `await`

```python
result = api_call()       # no await
print("Data Fetched: ", result)
```

You get a warning: **`coroutine 'api_call' was never awaited`**. Without `await`, Python jumps straight to the next line; `result` is just a coroutine object (not the data). You can't use it. We need to **wait** until the data comes back.

### 4.4 Error 2: awaiting a normal function

If `api_call` is a normal `def` (not `async def`) and you write `await api_call()`:

```
TypeError: object str can't be used in 'await' expression
```

You can only `await` an **asynchronous** function/coroutine. Hence the popular advice: **when using async, make sure every function you call inside the async function is async too** (apples with apples, not oranges).

Fix: make it `async def` and use `await`. Now the flow is: `Executing API Call` → 3-second wait → `Data Fetched`. During the 3 seconds your **thread is released** and can do other work.

---

## 5. Code: multiple APIs with `gather` (`3_multiple_apis.py`)

### 5.1 The requirement

In real work you fetch from **many APIs**. We want asynchronous behaviour **between** the coroutines too, not just within one.

Setup: three coroutines (one per API). To make them run asynchronously with respect to each other, create a **parent coroutine** that runs all of them using **`asyncio.gather`**.

> **`gather`**: run many coroutines inside a parent coroutine and keep asynchronous behaviour **between them**.

**Two ways exist: `tasks` and `gather`.** `gather` is the easier and better approach, so that's the one used here (you can use tasks if you wish).

How it juggles: start fetching from API 1 → it must wait → immediately start API 2 → it must wait → immediately start API 3. Whichever response is ready is handled as soon as the thread is free.

### 5.2 The code

```python
import asyncio

async def api_call(url: str, delay: int):
    print("Fetching data from: ", url)
    await asyncio.sleep(delay)
    print("Data fetched from: ", url)
    return f"{url} data"


async def main():

    # Creating tasks with gather
    tasks = await asyncio.gather(
        api_call("https://api1.com", 2),
        api_call("https://api2.com", 3),
        api_call("https://api3.com", 1),
    )

    print("All API calls completed.")

asyncio.run(main())
```

Output (about **3 seconds in total**, not 2+3+1 = 6):

```
Fetching data from:  https://api1.com
Fetching data from:  https://api2.com
Fetching data from:  https://api3.com
Data fetched from:  https://api3.com
Data fetched from:  https://api1.com
Data fetched from:  https://api2.com
All API calls completed.
```

Reading the output:

- All three "Fetching…" lines print **immediately**, one after another. Each call started, hit its `await`, and the thread was free to start the next.
- **API 3 finishes first** (it only waits 1 s), then API 1 (2 s), then API 2 (3 s). The thread is **juggling** the calls; as soon as a task is ready and the thread is free, it handles it.
- Without the different delays, everything would appear to finish "at once" and you couldn't see the juggling. That's why we added a `delay` argument: to simulate real-world servers that respond at different speeds.

### 5.3 Why `await` on gather?

We use `await asyncio.gather(...)` because we **don't want to go to the next step until all the processing is finished**. Then we print "All API calls completed."

### 5.4 The second way to build the tasks: a list comprehension

When the list of URLs is dynamic you don't want to write each call manually:

```python
# Another way to create tasks with a list comprehension
tasks = [api_call(url, delay) for url, delay in [("https://api1.com", 2),
                                                   ("https://api2.com", 3),
                                                   ("https://api3.com", 1)]]
results = await asyncio.gather(*tasks)
```

- You build a **list of coroutines** dynamically, then pass the list to `gather` using **`*tasks`** (unpacking).
- Both approaches are the same in effect; the list version is better if you want to handle the code dynamically. Either is fine.

> 🔎 **Extra notes:**
> - `gather` returns the results **in the same order you passed the coroutines**, regardless of which finished first. So `results` is `['https://api1.com data', 'https://api2.com data', 'https://api3.com data']`.
> - `asyncio.run(...)` is called once, at the top level, to start the event loop.
> - If you're inside a Jupyter notebook an event loop is already running, so you typically write `await main()` directly instead of `asyncio.run(main())`.

> 💡 **Connect it to what you already know:** `gather` over many API coroutines is like a ForEach activity running iterations in parallel in ADF, but done inside **one thread** by juggling the waiting time rather than spawning one worker per iteration. Compare with the thread-pool approach from Part 4: both finish in roughly the slowest call's time, but async doesn't need a thread per call.

---

## 6. Code: multiple different tasks, and a blocking task (`4_multiple_tasks.py`)

Now three *different* kinds of coroutines to see what happens when one of them **blocks** the thread:

```python
import asyncio
import time

# First task
async def api_call(url: str, delay: int = 3):
    print("Fetching data from: ", url)
    await asyncio.sleep(delay)
    print("Data fetched from: ", url)

# Second task
async def execution():
    time.sleep(5)                    # SYNCHRONOUS sleep: blocks the thread for 5 s
    print("Execution Completed")

# Third task
async def transformation():
    asyncio.sleep(4)                 # NOTE: no await here (intentional)
    print("Transformation Completed")


async def main():
    tasks = await asyncio.gather(
        api_call("https://api1.com"),
        execution(),
        transformation(),
    )
    print("All API calls completed.")

asyncio.run(main())
```

### What happens (step by step)

1. `api_call` starts, prints `Fetching data from: https://api1.com`, hits its `await asyncio.sleep(3)` → thread idle → event loop moves on.
2. `execution()` starts. It uses **`time.sleep(5)`**, a *synchronous* call, so it **blocks the thread for 5 seconds** (the thread is not idle; it's engaged). Nothing else can run.
3. After 5 seconds it prints `Execution Completed`.
4. `transformation()` runs. Because there's **no `await`**, `asyncio.sleep(4)` is never actually waited on, so it prints `Transformation Completed` right away (and Python shows a **"coroutine 'sleep' was never awaited"** warning, which here is intentional).
5. Now back to `api_call`: its 3-second wait already passed (during the 5-second block), so it prints `Data fetched from: https://api1.com`.

Actual output:

```
Fetching data from:  https://api1.com
Execution Completed
Transformation Completed
Data fetched from:  https://api1.com
All API calls completed.
```

Total time: **~5 seconds**.

**The moral:** even though `api_call` only needed 3 seconds, you don't see its result until the blocking task finishes, because the blocked thread couldn't do anything else. This behind-the-scenes understanding is what matters. Once you understand it, you don't have to manage anything yourself: **the event loop manages it automatically.** You only need to know *how* it manages, so you can avoid mistakes like blocking calls inside coroutines.

---

## 7. Quick revision recap

- **Sync problem:** the thread waits (idle) during API calls and other I/O. Wasteful.
- **Async idea:** when a task is idle/waiting, **hand the thread another task**. If a task is busy computing, the thread finishes it first.
- **Async vs multi-threading:** async uses **one thread, used fully**; multi-threading uses **one thread per task**.
- **Event loop** = manager that assigns work so the thread never idles. **Coroutine** = an `async def` function = a task. Running a coroutine (`asyncio.run`) starts the event loop.
- Syntax: `import asyncio`; `async def f(): ...`; `await something_async()`; `asyncio.run(main())`.
- **Use async libraries** (`asyncio.sleep`, not `time.sleep`). A synchronous call inside a coroutine blocks everything.
- **`await`** = wait for the result before the next step, but release the thread meanwhile.
- Errors to recognise: *"coroutine was never awaited"* (forgot `await`) and *"object … can't be used in 'await' expression"* (awaited a non-async function).
- **`gather`**: run several coroutines together for async behaviour *between* them (`await asyncio.gather(a(), b(), c())` or `await asyncio.gather(*list_of_coroutines)`). Results come back in order; total time ≈ the slowest call.

### Self-check questions

1. Why is a thread "idle" during an API call, and what does async do about it?
2. When does the thread jump to another task, and when does it not?
3. Async vs multi-threading: what's the difference in terms of threads?
4. What are the event loop and a coroutine?
5. Why did `async def main(): time.sleep(3)` not help? What fixes it?
6. What does `await` do? What two errors appear if you misuse it?
7. Why did API 3 finish first in the gather example, and why did the whole thing take ~3 s, not 6 s?
8. In the blocking-task example, why was `Data fetched from api1` printed last even though it only needed 3 seconds?

---

**Next up (Part 7):** Chapter 7, **APIs**: how APIs work (the middleman idea, endpoints, tokens/JWT, front end vs back end), then using Python as an API client: GET/POST/PUT/DELETE, query parameters, and tokens.
