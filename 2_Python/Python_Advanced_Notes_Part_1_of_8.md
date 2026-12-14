# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 1 of 8: Course Overview, Why OOP, Setup, Classes, Objects and Constructors

> **Map of all 8 parts (so you know where you are)**
> 1. Course overview, why OOP, setup, classes, objects, constructors ← *you are here*
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level, MRO)
> 4. Polymorphism, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

---

## 0. What this course is about and who it is for

Python fundamentals (loops, functions, `if` conditions) are only the **starting point**. A data professional does not just write loops and ship code; a data professional **builds utilities**. That is the gap this course fills.

**What you will learn beyond fundamentals:**

| Topic | Why a data person needs it |
|---|---|
| Classes and objects, encapsulation, constructors | Build reusable, organised code |
| Single, multiple and multi-level inheritance | Reuse code across related classes |
| Polymorphism | Same action, different implementations |
| Decorators | Declarative utilities (logging, timing, validation) |
| Multi-threading | Parallel orchestration of I/O work |
| Pydantic | Schema validation of data |
| Asynchronous Python | Modern, efficient concurrency |
| APIs, query parameters, tokens (JWT) | Fetching data from APIs (*using* APIs, **not** building them) |
| PyTest | Writing test cases |
| OS module | Incremental data loading, working with folders/files |
| `gather`, coroutines and more | Running many async tasks together |

**Prerequisites:** you only need fundamentals. If you can write an `if/else`, run a `for` loop and write a function, you can follow everything here.

**How it is structured:** chapters 1 to 9, so you can progress step by step and track yourself. Don't rush it all at once — grow chapter by chapter. The code for every chapter lives in a chapter-wise folder, and you can keep that code base as your own reference notes.

**A mindset note worth remembering:** this material is not "advanced" in the fancy sense. If you work in data, it is **non-negotiable**. Competition is high and tools change fast (AI included), so the only reliable answer is to keep learning. There's no "learn this much and stop" point.

---

## 1. Why do we even need OOP (Object-Oriented Programming)?

OOP is the style of programming every developer should know. Even beginners should, because the moment you build anything at **production level** you will work with it.

### 1.1 The one-word answer: **Reusability**

Your natural objection: *"I don't need OOP. I can use functions for reusability."*

And you are right. Functions (and variables) are the **building blocks of reusability**. You define once, use many times. So why isn't that enough?

### 1.2 The problem with "only functions and variables"

Think about a real organisation:

- You will not have one function. You will have **hundreds** of functions even for a single feature.
- Along with them you will have **thousands of variables**.
- Imagine you are the **only** developer (rare, but imagine it). You need 10 functions that all belong to *data extraction*. Can you find those 10 among 100? Possible, but slow, and you can make mistakes.
- Variables are worse: you **cannot reuse the same variable name** in the same scope. So every variable needs a unique name, and you have to remember which name you gave to which variable for which task.

Result: your reusable code slowly turns into **a messy network**.

### 1.3 The OOP fix: **bundles**

OOP says: *"Don't keep floating functions and variables. Create bundles."*

- **Bundle 1 → data extraction.** Put all the functions *and* the variables that relate only to extraction inside it.
- **Bundle 2 → data transformation.**
- **Bundle 3 → data writing.**

Now, when you want to do anything with data writing, you go to the *writing bundle*. Your functions are no longer floating in the air; they have a **goal and a direction**. Variables are also **isolated**: you can use the same variable name inside two different bundles without conflict.

> **In technical terms, a bundle is called a CLASS.**
> A class = a bundle (a way to create a bundle) of related functions and variables.

> 💡 **Connect it to what you already know:** think of a class like a reusable pipeline template. All the activities and parameters that belong to one job live together, and anyone can instantiate it with their own parameter values.

### 1.4 Benefits you get from OOP

1. **Reusability** — the main goal.
2. **Scalability** — to add one more function, you add it inside that bundle only. You don't disturb any other bundle/class.
3. **Readability** — the heart of good coding. You will not be the only person using your code; a whole team will. A good developer is not someone who can write code, but someone who writes code **others can read**. If you ignore readability, even *you* won't understand your own code after a month or two.

### 1.5 Where do the function arguments go? → the **object**

Functions normally take arguments. In OOP, these are handled by the **object** of the class.

Imagine a new developer wants to use your class. They create an **object** of it and pass *their own parameters*. Same class, different parameters, different behaviour. (You'll see this in code very soon.) Inheritance, a second superpower, comes later; for now, treat all this as the tip of the iceberg.

**Quick answer for "What is a class?"** → *A bundle of related functions and variables.*

---

## 2. Setting up your machine

You need two things:

1. **Python** — go to the Python download page → Downloads → pick Windows or macOS.
   - **Don't pick the newest version (3.14)** — it is in the "bug-fix" zone and you may see breakages.
   - Prefer **3.11 or 3.12** — these are in the "green zone" (stable). The walkthrough uses 3.11.9.
2. **A code editor** — VS Code (or Cursor, or any editor of your choice). In theory you can write code in Notepad, but nobody does.

### 2.1 Open an empty folder

In VS Code: **File → Open Folder** → choose an **empty** folder (create one if needed, for example `Python Advanced`). Make sure it is empty.

### 2.2 Open the terminal

- Three dots menu → Terminal → New Terminal, **or**
- **Ctrl + Shift + `** (Windows) / **Cmd + Shift + `** (macOS).

Check your Python version:

```bash
python --version        # Windows
python3 --version       # macOS
```

### 2.3 Create a virtual environment (always, for every project)

**Why?** Python is installed globally on your machine with one global interpreter. If you `pip install` things there, they pollute the global environment. A **virtual environment** is an **isolated environment** with its own interpreter that points to the base one but behaves separately.

- Whatever you install (pandas, numpy, …) goes **only into this virtual environment**.
- If you delete the virtual environment folder, **all those packages are deleted with it**. Your global environment stays clean.

**Create it** (`-m` means "run as a module"):

```bash
python -m venv venv          # Windows
python3 -m venv venv         # macOS
```

(`.venv` is also a very common, industry-standard name. Use whichever you like. You may also hear about a modern tool called `uv`, but you don't need it for this course.)

**Activate it:**

```bash
# macOS / Linux
source venv/bin/activate

# Windows
.\venv\Scripts\activate
```

How do you know it worked? You'll see **`(venv)`** (sometimes a colour tag) at the start of the terminal line. From now on, any package you install goes into the virtual environment.

This is "boilerplate", but it is essential for good code management.

Now close the terminal, create a folder called **`Ch-1_OOP`** (chapters go in separate folders so you never wonder what to open first), and create your first file `1_basics.py`.

---

## 3. Your first class

### 3.1 Starting from loose variables and functions

Imagine you have two variables and two functions that you want to bundle (in real life it would be hundreds, but the idea is identical):

```python
var1 = "Alpha"
var2 = "Beta"

def func1():
    print("Hello World")

def func2():
    print("Hello Globe")
```

### 3.2 Bundle them into a class

Syntax: the keyword **`class`**, then the **class name** (note: for a function you use `def`; for a class you use `class`).

```python
class MyClass:

    # Class variables
    var1 = "Alpha"
    var2 = "Beta"

    def func1(self):
        print("Hello World")

    def func2(self):
        print("Hello Globe")
```

Two things to notice:

1. **Indentation matters** in Python. Python is an *interpreted* language: your code is converted to bytecode, and the bytecode is interpreted line by line, so indentation tells it what belongs to what. Everything inside the class must be indented.
2. **Every function inside a class takes `self` as its first parameter.** It is non-negotiable for normal methods. (Why? Explained in section 5. For now just remember it.)

### 3.3 New vocabulary (just renaming, same concept)

| Outside a class | Inside a class |
|---|---|
| function | **method** |
| variable | **attribute** (here: **class variable**) |

Calling a function a "method" when it lives in a class is the correct term. Calling attributes "variables" is still fine, but **do** call functions *methods*.

> Don't confuse this with a *class method* (a special kind of method with a decorator). That is a different thing and is covered in Part 2.

### 3.4 Creating an object (an *instance*) and calling methods

To use a class you must first **create an object** of it:

```python
# Create Python Object
obj = MyClass()
obj2 = MyClass()

obj.func1()     # Hello World
obj2.func2()    # Hello Globe
```

Output:

```
Hello World
Hello Globe
```

Key point: **you can create as many objects as you want from one class.** One class can be used by an infinite number of objects. That is the reuse power of OOP. (Obvious example, but it's good revision, and not everyone knows it.)

---

## 4. Why we need constructors

### 4.1 The problem with the class above

That class is **static**:

- The variables (`var1`, `var2`) are decided by **the class creator**.
- The methods rely on the creator's logic.
- As a user, you have **no control**. You can't make the class behave differently.

That is fine for static use cases. But what about **dynamic** ones? You want the **object** (created by the user) to pass in its own values, and you want the methods to **use those values** so that every object can behave differently.

### 4.2 The one-line rule

> **We use a constructor when we do not want to use the default values given by the class owner and want to assign our own values at object-creation time.**

That is the best way to remember it.

### 4.3 How to write a constructor

A constructor is a **special method** named **`__init__`** (two underscores each side), and it takes `self` plus whatever values you want the user to provide:

```python
def __init__(self, dyn1, dyn2, dyn3):
    ...
```

Full example (`2_constructors.py`):

```python
class MyClass:

    # Class variables (same for everyone, fixed by the class creator)
    var1 = "Alpha"
    var2 = "Beta"

    # Instance variables (different for each object, supplied at creation)
    def __init__(self, dyn1, dyn2, dyn3):
        self.dyn1 = dyn1
        self.dyn2 = dyn2
        self.dyn3 = dyn3

    def func1(self):
        print(f"Hello World, {self.dyn1}")

    def func2(self):
        print(f"Hello Globe, {self.dyn2}")

    def func3(self):
        print(f"Hello Globe, {self.dyn3}")


obj = MyClass("abc", "def", "xyz")
obj.func2()          # Hello Globe, def
```

(The f-string reminder: put `f` before the string and the variable in curly braces to mix variables with text.)

### 4.4 The most important line: `self.dyn1 = dyn1`

- `dyn1` on the right is the value the **user passed in**.
- `self.dyn1` on the left stores it **on the object**, so it is available **throughout the class**.

Why is this needed? Your methods cannot "see" a plain `dyn1` parameter that belongs to `__init__`. They can only reach things through **`self`**. By writing `self.dyn1 = dyn1`, you make that value available to every method as `self.dyn1`.

This is why we pass `self` into every method: so each method can use anything that is available inside the object/class. Without `self` you cannot refer to the object's data (and you'll get an error).

### 4.5 Instance variables vs class variables

| Type | Where it is defined | When it gets its value |
|---|---|---|
| **Class variable** | Directly in the class body (`var1 = "Alpha"`) | At **class creation** time (fixed by the class owner) |
| **Instance variable** | Inside `__init__` as `self.something` | At **object (instance) creation** time (supplied by the user) |

An **object is an instance** of a class, so variables defined at object creation are *instance variables*.

### 4.6 What happens if you forget the arguments?

```python
obj = MyClass()
```

```
TypeError: MyClass.__init__() missing 3 required positional arguments: 'dyn1', 'dyn2', and 'dyn3'
```

Python is saying: *"Where are your three parameters? I need them."*

### 4.7 "But I never called `__init__`! Why is it asking for values?"

A very natural question. The answer:

> **`__init__` is triggered automatically the moment you create an object.**

Writing `obj = MyClass(...)` fires `__init__` for you. That is the characteristic of a constructor, and that is why it's called a **constructor**: it *constructs* your object/class instance at creation.

**In production:** you will hardly ever see a class without a constructor. People rarely write purely static classes; they write dynamic ones so other developers can pass their own parameters and build their own objects.

> 💡 **Connect it to what you already know:** constructor arguments play the same role as pipeline parameters or notebook widgets. The "template" is the class, and each object is one parameterised run.

---

## 5. Understanding `self` properly

### 5.1 Why add `self`?

Now you have the answer: **`self` represents the object itself**, so methods can access the instance's data (`self.dyn1`, `self.dyn2`, …) and anything else inside the class.

### 5.2 Can you write methods without `self`?

Yes, you can. Methods without `self` are a different kind of method: **static methods** (covered in Part 2, including *why* we need them). Pro tip: you will hardly create such methods in practice, but you should know that they exist.

### 5.3 "I never passed anything for `self`. Why does it work?"

When we call `obj.func2()` we don't pass `self`, yet `func2(self)` has that parameter. The reason: **Python passes the object automatically behind the scenes.**

There are **two ways** to call the same method:

```python
# Way 1 (normal, readable): Python passes `obj` as self automatically
obj.func2()

# Way 2 (explicit, what actually happens behind the scenes)
MyClass.func2(obj)
```

Both print `Hello Globe, def`.

In Way 2 you write: **class name → method name → the object itself.** Way 1 is exactly this, but with Python doing the passing for you. We use Way 1 because it is cleaner and far more readable. The purpose of showing Way 2 is only so you know *where* the `self` actually goes.

---

## 6. Values can be changed from outside (a teaser for encapsulation)

After you create an object, you can modify its attributes:

```python
obj_new = MyClass("a", "b", "c")
obj_new.var2 = "Beta changed"
print(obj_new.var2)     # Beta changed
```

It's a small point, but important, because it raises a question: **what if someone changes a value that other code depends on?** That is the problem **encapsulation** solves, and it is where Part 2 begins.

---

## 7. Quick revision recap

- **Why OOP?** Reusability, **scalability**, **readability**. Bundles of related functions and variables instead of a messy network of floating ones.
- **Class** = a bundle (`class MyClass:`). **Object / instance** = a usable copy of that bundle (`obj = MyClass()`). One class → many objects.
- Function in a class = **method**; variable in a class = **attribute**.
- Every normal method takes **`self`**; Python passes it for you (`obj.m()` ≡ `MyClass.m(obj)`).
- **Constructor = `__init__`**: use it when you want users to provide their **own values at object creation**. It runs **automatically** when you create the object.
- `self.x = x` makes a value available across the whole class → **instance variable**. Variables defined directly in the class body → **class variables**.
- Always work inside a **virtual environment**; prefer Python 3.11/3.12.

### Self-check questions

1. Why isn't a pile of functions and variables enough at scale?
2. In one sentence, what is a class? What is an object?
3. When do you need a constructor, and when does it run?
4. What is the difference between a class variable and an instance variable?
5. Why don't you pass `self` when calling `obj.func2()`, and what does the explicit form look like?
6. What error do you get if you forget to pass the constructor's required arguments?

---

**Next up (Part 2):** Encapsulation and access modifiers (public / protected / private and name mangling), the reusable data-extraction class, and the different kinds of methods.
