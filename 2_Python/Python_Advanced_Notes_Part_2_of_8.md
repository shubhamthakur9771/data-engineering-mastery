# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 2 of 8: Encapsulation, a Reusable Data-Extraction Class, and Types of Methods

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder) ← *you are here*
> 3. Inheritance (single, multiple, multi-level, MRO)
> 4. Polymorphism, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

**Where we left off:** you saw that after an object is created, anyone can change its values (`obj.var2 = "something"`). That raises the question this part starts with: *how do you protect values that other code depends on?*

---

## 1. Encapsulation and access modifiers

### 1.1 What encapsulation really is

Encapsulation is a **generic concept**, not a feature you will find as a keyword in Python. Python achieves it using **access modifiers**, and it does so purely through a **naming convention**.

### 1.2 Why do we need it? (the "10 developers" story)

Suppose one object of your class is shared and used by **10 developers**. One of them changes a value on that object (say to `100`), and now **all the downstream functions break**. The other nine are shouting, "Everything was working fine, what just happened?"

Sometimes you need some variables to be **private** (seen and managed only by the class owner). Security matters because downstream methods and solutions depend on those values.

### 1.3 Python is different from Java / C++

Python has **no built-in hard mechanism** to make a variable truly private or protected. Python is designed assuming that **whoever works with it is a senior, responsible person**, so it only plays with **naming conventions**. (The technical name for how the private one works is *name mangling*, see the extra note at the end of 1.6.)

### 1.4 The three types of access modifiers

| Type | How you write it | Meaning |
|---|---|---|
| **Public** | `self.dyn1` (no underscore) | Anyone can read it and change it |
| **Protected** | `self._dyn3` (**one** underscore) | A *warning sign*: "please don't touch this"; still accessible |
| **Private** | `self.__dyn2` (**two** underscores) | Not accessible from outside the class (only inside it) |

### 1.5 Code: all three in one class (`3_encapsulation.py`)

```python
class MyClass:

    # Class variables
    var1 = "Alpha"
    var2 = "Beta"

    # Instance variables
    def __init__(self, dyn1, dyn2, dyn3):
        self.dyn1 = dyn1        # Public variable
        self.__dyn2 = dyn2      # Private variable
        self._dyn3 = dyn3       # Protected variable

    def func1(self):
        print(f"Hello World, {self.dyn1}")

    def func2(self):
        print(f"Hello Globe, {self.__dyn2}")

    def func3(self):
        print(f"Hello Globe, {self._dyn3}")


obj = MyClass("abc", "def", "xyz")
```

Remember to also change the **references inside the methods** when you rename a variable (for example `self.dyn2` becomes `self.__dyn2` in `func2`).

### 1.6 Seeing the difference in action

**Public: readable and changeable**

```python
print(obj.dyn1)          # abc
obj.dyn1 = "pqr"
print(obj.dyn1)          # pqr
obj.func1()              # Hello World, pqr   <- the change really took effect
```

**Private: not accessible from outside**

```python
print(obj.__dyn2)
# AttributeError: 'MyClass' object has no attribute '__dyn2'
```

Python is saying there's no such attribute, so you can't read it. You can only access it **inside the class**.

**The sneaky part: "changing" a private variable**

```python
obj.dyn2 = "stu"
print(obj.dyn2)          # stu
obj.func2()              # Hello Globe, def    <- still the ORIGINAL value!
```

What happened? Nothing was changed. `obj.dyn2 = "stu"` does **not** error, but it simply **creates a brand-new variable called `dyn2` on the object**. It is a *different variable* from the private `__dyn2`. The proof: `func2()` still prints `def` (the private value), not `stu`. Compare that with the public variable, where `func1()` printed the changed value `pqr`. **That is the difference between public and private.**

**Protected: just a signal**

```python
print(obj._dyn3)         # xyz   <- works fine
```

A protected variable (one underscore) is **accessible outside the class** and **can** be changed. It is only a **naming convention** telling other developers: *"this is protected, don't change it."* If a developer sees no underscore, they assume they can change it. If they see one, they are warned. With a double underscore, you *cannot* change it directly (there's a hack, but **don't play with it**: downstream functions in the organisation may depend on it).

> 🔎 **Extra note:** the "hack" is name mangling. Python renames `__dyn2` internally to `_MyClass__dyn2`, so `obj._MyClass__dyn2` returns `def`. Knowing this explains *why* `obj.__dyn2` fails, and also shows private in Python is "strongly discouraged", not "impossible".

---

## 2. A data-domain example: a reusable data-extraction class

Now that fundamentals are in place, let's build a class closer to real data-engineering work (`4_DataExt_Class.py`).

### 2.1 The idea

When you work with data you read from many **file formats**, and **each format has its own configuration**: CSV, TSV (tab-separated values), Parquet, JSON, and so on. We'll create **one class** with **one method per file format**, so that anyone can read any format **without writing different code each time**.

You might ask: *pandas already has `read_csv`, `read_json`, `read_parquet`. Why wrap them?* Because this class is a **simulation of what you can do**. In real projects your files don't always arrive in a clean standard format. Your CSV might have special characters, escaped characters, quoted values, or extra spaces. You'd write **custom cleaning logic once**, put it in your project's class, and everyone reuses it instead of rewriting it again and again.

### 2.2 Which DataFrame library?

Any DataFrame library works (pandas, PySpark, …). The focus here is **Python itself**, not the DataFrame library. pandas is used because it needs **no setup** (PySpark locally needs a dedicated effort: Docker Compose, a Spark notebook container, a client connection to the cluster). If you want PySpark, you can write the very same class with PySpark code (for example in Databricks, or with a local PySpark install).

> 💡 **Connect it to what you already know:** this is the "write the transformation once, let everyone call a method" idea. Think of it as a small internal library sitting on top of `spark.read.csv(...)`/`read.parquet(...)`, with your project's cleaning rules baked in.

### 2.3 Install pandas (inside the virtual environment!)

Make sure the **virtual environment is active**, then:

```bash
pip install pandas
```

Ignore the "upgrade pip" warning. You can confirm it installed by looking inside the virtual environment's library folder, where you should now see `pandas`. (Because we're also reading Parquet, you'll need a Parquet engine such as `pyarrow` installed.)

### 2.4 The sample files

A `Files/` folder holds the same orders data in four formats: `orders.csv`, `orders.tsv`, `orders.parquet`, `orders.json`.

- **TSV** = tab-separated values. Similar to CSV, but the separator is a **tab** instead of a comma.
- **Parquet** = a compressed, columnar file format used for big data; it stores the **schema in the file footer**.
- **JSON** = nested key/value format (sometimes harder to work with, but fine here).

### 2.5 The class

```python
import pandas as pd


class DataExt:

    def __init__(self, file_path: str):
        self.file_path = file_path

    def fetch_text(self, separator: str):
        # Write your custom logic
        df = pd.read_csv(self.file_path, sep=separator)
        print(df.head())

    def fetch_json(self):
        # Write your custom logic
        df = pd.read_json(self.file_path)
        print(df.head())

    def fetch_parquet(self):
        # Write your custom logic
        df = pd.read_parquet(self.file_path)
        print(df.head())
```

Walking through it:

1. **Constructor first (non-negotiable).** It takes the **file path** (the file can be saved anywhere) and stores it as `self.file_path`.
2. **Type hints.** `file_path: str` is a type hint. Python always encourages type hints on variables and arguments. They tell readers (and tools) what type you expect, so a wrong value gets flagged early. It's a good practice.
3. **`fetch_text(separator)`.** CSV, TSV, and similar are all **text-based formats**, so instead of `fetch_csv` we name it `fetch_text` and pass the **separator** as an argument:
   - CSV → separator is a comma `,`
   - TSV → separator is a tab `\t`
   - Others → maybe a backslash, a dollar sign, a pipe… it changes with every source.
   
   You write the logic once with `sep=separator` and just change the argument. This is a great example of "custom logic" being easy to put in one place.
4. **`fetch_json` and `fetch_parquet`.** Same idea. Parquet needs no separator.
5. **`print(df.head())`** because we're running a plain `.py` file, not a Jupyter notebook (in a notebook the last expression would display itself).
6. **"Write your custom logic" comments.** This is where real-world cleaning goes: remove extra spaces, strip characters wrapped in double quotes, handle escapes, and so on, before the data is processed.

### 2.6 Using the class

```python
obj = DataExt("Ch-1_OOP/Files/orders.json")
obj.fetch_json()
```

For CSV / TSV:

```python
obj = DataExt("Ch-1_OOP/Files/orders.csv")
obj.fetch_text(",")        # comma separator

obj = DataExt("Ch-1_OOP/Files/orders.tsv")
obj.fetch_text("\t")       # "\t" is the string form of a tab
```

### 2.7 Gotchas seen while running it

- **"No such file or directory".** The relative path depends on **where you run the script from** (the working directory), *not* where the Python file sits. Copying the full relative path from the editor gave a path that included the chapter folder, which the working directory didn't match. Quick fix: use the **full path** (nothing wrong with that). In production, build paths with the **OS module** (covered in the final part). Also double-check the **file name**: it was `orders.csv`, not `data.csv`.
- **Parquet error:** *"Could not open Parquet input source… Parquet magic bytes not found in footer. Either the file is corrupted or this is not a Parquet file."* The cause was simply **pointing `fetch_parquet` at the wrong file (`orders.tsv`)**. Parquet stores its schema in the footer; a TSV doesn't have one, so pandas thinks the file is corrupted. Always check the file you passed first.

### 2.8 Why this is powerful

Now you can **distribute this class** and anyone can call `fetch_text(...)`, `fetch_json()`, `fetch_parquet()`. They don't need to create pandas objects, write code, or even *know* the code. Whenever data work needs lots of transformation code (pandas, PySpark), instead of handing over all that code you give them a class and **your method handles all of the logic**. That's the duty of a developer.

This was just a drop in the ocean of what OOP can do. Extend it with as many methods as you want.

---

## 3. Types of methods

There are **three types** of methods, plus a special *naming* category (dunder methods).

### 3.1 Instance methods (the default)

Every method we've written so far is an **instance method**. When you don't define anything special, you're creating an instance method. You access and change things **through the instance** (the object), and `self` is how they reach it. Simple.

### 3.2 Class methods

**When do you need them?** When a method should interact with **class attributes (class variables)** rather than instance data.

**The scenario.** Say a class has a class variable `my_var = 100` (defined in the class body, not in `__init__`).

- Developer A creates an object and sets `obj1.my_var = 200`. That change applies **only to this object**.
- Developer B creates a **new** object and reads `obj2.my_var`. B still gets `100`, because only A's object changed.

That's expected. But sometimes you need a change to apply to **all objects** (for example a kind of **schema evolution**: everyone referring to this variable must see the updated value).

Somebody will say: *"Just edit the value directly in the class!"* That's valid, but we **never touch class variables like that**. Instead we create a special method called a **class method**: it is responsible for changing the values of the *class*, and that change is reflected across **all objects**.

**Code (`class_methods` demo, building up):**

```python
class MyClass:

    my_var = 100                      # class variable

    def __init__(self):
        pass


obj1 = MyClass()
print(obj1.my_var)    # 100
obj1.my_var = 200
print(obj1.my_var)    # 200

obj2 = MyClass()
print(obj2.my_var)    # 100  <- new object still sees 100
```

Result: `200` and `100`. Now we want a way to change it for everyone.

> A side note that came up here: you do **not** have to ask for parameters only in the constructor. A method can ask for its own parameters too (e.g. `new_value`). It's good practice to take most parameters in the constructor so you don't have to pass them repeatedly, but nothing prevents you from doing it in a method.

A plain **instance** method that uses `self` only affects that object's own data. To change the class variable for everyone, we use the **`@classmethod` decorator**:

```python
class MyClass:

    my_var = 100

    @classmethod
    def change_value(cls, new_value):
        cls.my_var = new_value


obj = MyClass()
print(obj.my_var)          # 100
obj.change_value(200)
print(obj.my_var)          # 200

obj2 = MyClass()
print(obj2.my_var)         # 200  <- a NEW object gets the updated value, not 100
```

Output: `100`, `200`, `200`.

Key points:

- **Decorator (preview):** a decorator is a special feature that **adds more capability** to a function or method. It isn't only for classes; it also works on normal functions. Decorators get their own full section in Part 4, so for now just treat it as "something special that adds features".
- **`cls` instead of `self`.** The first parameter is conventionally named **`cls`** (technically `self` would work, but the industry standard is `cls`). It signals "this is a class method and it interacts with the **class variables**, not instance variables".
- `cls.my_var` talks about the **class variable** directly.

> 🔎 **Extra note:** an instance method *can* also reach the class variable if it writes `MyClass.my_var = new_value`, but that hard-codes the class name. `@classmethod` with `cls` is the clean, standard way (and it keeps working properly when subclasses come into play, which you'll meet in the inheritance part).

**Make class methods protected (recommended habit).** Class methods can change values for everyone and can therefore create a mess if every developer calls them casually. So it is good practice to start the name with **one underscore**, signalling "protected, don't play with it":

```python
@classmethod
def _change_value(cls, new_value):
    cls.my_var = new_value
```

You don't *have* to add the underscore, but you should add it to **sensitive methods**, especially class methods, because they can change values globally. The same underscore advice applies to **any method** (not just class methods) that you don't want developers to tweak. They'll be immediately alert: "I shouldn't change anything here." It still runs (`100, 200, 200` as before).

### 3.3 Static methods

**What is it?** Most methods in a class relate to the class's data. But sometimes **one or two functions are relevant to the goal of the bundle but don't depend on anything in the class** (no `self` variables, no class attributes). They have their own independent logic, and you still want them **in the bundle**.

Example: a `dummy()` method that simply prints "This is a dummy method". It uses no instance or class data, but you want it packaged with the class.

Normally a method must have `self`. For a static method **you don't write `self`**, because it isn't used. But you must tell Python it's static with the **`@staticmethod` decorator**:

```python
class MyClass:

    @staticmethod
    def dummy():
        print("This is a dummy method")


obj3 = MyClass()
obj3.dummy()         # This is a dummy method
```

What if you forget the decorator? Python doesn't recognise it as intended. (In the demo, simply referencing `obj.dummy` without calling it printed a "bound method…" object instead of output; the moment you call `obj.dummy()` without the decorator, Python passes the object in automatically as `self`, but the method has no parameter for it, so you get a `TypeError: dummy() takes 0 positional arguments but 1 was given`.) With `@staticmethod` it works.

> You can use a static method whenever a function **belongs to the bundle's purpose** but is **not dependent** on the class's attributes.

### 3.4 Quick comparison of the three types

| Type | Decorator | First parameter | Works with | Use when |
|---|---|---|---|---|
| **Instance method** (default) | none | `self` | One object's data | Normal behaviour of an object |
| **Class method** | `@classmethod` | `cls` | Class variables (shared by all objects) | Change/read class-level values for everyone |
| **Static method** | `@staticmethod` | none | Nothing from the class | Independent helper that belongs in the bundle |

---

## 4. Dunder (magic) methods

### 4.1 What are they?

You've already seen one: `__init__`. What *type* of method is it? Answer: it is a **dunder method** (also called **magic method**).

Clarification: "dunder method" is **not a type of method** (the types are instance, class, static). It's only a **naming**: any method that **starts and ends with double underscores** (**d**ouble **under**score) is called a dunder or magic method.

### 4.2 What's special about them

- `__init__` is invoked **automatically** when you create an object.
- You can define other dunder methods too. You will **rarely create** them yourself, but you must **recognise** them because you'll see them in code bases. ("What is this? Is it even Python?" Yes, it's Python.)

### 4.3 Example: `__str__`

```python
class MyClass:

    my_var = 100

    # Dunder method or magic method
    def __init__(self):
        print("This is the constructor method")

    # Dunder method for str
    def __str__(self):
        return "This is the string representation of the object"


obj4 = MyClass()
print(obj4)
```

Output:

```
This is the constructor method
This is the string representation of the object
```

Notice we **printed the whole object** (not an attribute). `print(obj4)` automatically calls `__str__` and shows what it returns. That's how you get a readable view of what's inside an object. When a class has many dunder methods, you create the object and print it, and you see the output of the relevant ones (`__init__` messages, `__str__` text, and so on).

This closes **Chapter 1: OOP**.

---

## 5. Quick revision recap

- **Encapsulation** = protecting data inside a class. Python does it by **naming convention** (access modifiers):
  - `name` → **public** (anyone can read/change)
  - `_name` → **protected** (accessible but "please don't"; just a warning)
  - `__name` → **private** (not accessible from outside; assigning `obj.name = ...` just creates a *new* attribute and does not change the private one)
- **Reusable data-extraction class**: constructor takes `file_path` (with a type hint); one method per format; `fetch_text(separator)` handles CSV/TSV/any delimiter; custom cleaning logic lives in one place; users call methods without knowing pandas/PySpark.
- Relative-path errors depend on the **working directory**; the Parquet "magic bytes" error means you pointed at a **non-Parquet file**.
- **Instance method** (default, `self`) vs **class method** (`@classmethod`, `cls`, changes class variables for all objects, prefix with `_`) vs **static method** (`@staticmethod`, no `self`, independent helper in the bundle).
- **Dunder/magic methods** (`__init__`, `__str__`) are just a naming style: double underscores both sides. `__init__` runs automatically at creation; `print(obj)` triggers `__str__`.

### Self-check questions

1. Why does Python rely on naming conventions for encapsulation, and what are the three access modifiers?
2. Why does `obj.dyn2 = "stu"` not change a private `__dyn2`, and how do you prove it?
3. Why would you wrap `pd.read_csv` etc. inside your own class?
4. Why is the separator an *argument* of `fetch_text`?
5. One object changes a class variable. Will a brand-new object see it? What do you use to make *all* objects see the change?
6. When do you use a static method, and why does it not need `self`?
7. Is "dunder method" a type of method? What does `print(obj)` call?

---

**Next up (Part 3):** Chapter 2, Inheritance: single level, multiple inheritance, multi-level inheritance, and the Method Resolution Order.
