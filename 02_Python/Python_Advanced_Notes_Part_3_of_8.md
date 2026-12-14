# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 3 of 8: Inheritance (Single, Multiple, Multi-Level) and the Idea of Polymorphism

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism ← *you are here*
> 4. Polymorphism in code, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

---

## 1. What is inheritance, and why does it matter?

Inheritance technically belongs under OOP, but it is kept as its own chapter to keep the learning path structured.

> **Inheritance makes you a better developer. In the real world you will use it almost all the time when you create Python classes**, because you don't write everything from scratch; you build on what already exists.

### 1.1 The story

You wrote a Python class and did a great job. Other developers now want to use it, but they don't just want to rely on what you wrote. They want to **extend** it with **their own methods, attributes and more features**, **without touching your class**. So they create a **brand-new class** that uses all the methods and attributes you already created.

- Your class = **parent class / base class**
- Their new class = **child class**
- The child **inherits** from the parent and then adds more on top.

### 1.2 The two real-life situations

1. **Inside your organisation.** You join a company. Senior or earlier employees have already written Python classes. They've already spent many hours. You reuse those hours and extend the class with your own requirements (more methods, more attributes).
2. **From the public community.** Someone outside your organisation published a class/package in a public repository. Python is so popular partly because its **community is huge and very active**: they keep building classes, functions and utilities you can add to your code. You can **inherit** that class in your own codebase and build your organisation's solution on top.

Either way: a **parent** exists, you create a **child**, and you **extend**.

### 1.3 Three types you'll meet

1. **Single level**: one parent, one child (most common).
2. **Multiple** (several classes branching from one parent, plus the rarer "two parents" case; see section 3).
3. **Multi-level**: a chain, parent → child → grandchild.

> 🔎 **Terminology map (extra, useful for interviews).** Here "multiple" is used loosely. In textbook language:
>
> | Term used here | Textbook name |
> |---|---|
> | Single level | **Single inheritance** |
> | Several children of the same parent ("single level with many branches") | **Hierarchical inheritance** |
> | One class with **two parents** (the "rare case") | **Multiple inheritance** |
> | Parent → child → grandchild chain | **Multi-level inheritance** |

---

## 2. Single-level inheritance

Real-life analogy: a **company**. It lets you see a hierarchy clearly.

### 2.1 Step 1: the parent class `company`

```python
class company:

    title: str = "consultancy"

    def __init__(self, company_name: str):
        self.company_name: str = company_name

    def info(self):
        print(f"Company Name: {self.company_name}")
        return f"Company Name: {self.company_name}"
```

Nothing new here. A constructor that stores `company_name`, plus an `info` method that prints and returns a string. A class variable `title` is also added to show that class variables are inherited too.

**Type hints reminder:** `title: str = "consultancy"` and `self.company_name: str = company_name`. Add a colon and the data type you expect. Type hints don't enforce anything at runtime; they're for readability and tooling, but you should use them.

Quick test: `company("Tech Solutions").info()` prints `Company Name: Tech Solutions`.

### 2.2 Step 2: the child class `employee`

We want an `employee` class that uses everything from `company` without rewriting it. **How to inherit: put the parent's name in brackets after the child's name.**

```python
class employee(company):
    ...
```

Now the child has access to:

- the **`__init__`** logic,
- the **`info`** method,
- the **class variables** (like `title`),
- everything else defined in `company`.

### 2.3 The rule you must remember

> **Whenever you inherit a parent class, you must ask for all the attributes/variables defined in the parent too** (in the child's constructor).

Think of it as a formula. Doing this means you never break your code. The child's constructor asks for `employee_name` **and** `company_name`, then stores them as `self` variables:

```python
class employee(company):

    def __init__(self, employee_name: str, company_name: str):
        self.employee_name = employee_name
        self.company_name = company_name

    def employee_info(self):
        response = company.info(self)
        print(f"The employee : {self.employee_name}, {response} ")
```

### 2.4 Calling a parent's method from the child

We want `employee_info` to reuse `info` from the parent. You can't just write `info(...)` or `self.info()` the way we planned: you must say **from which class** you're calling. So:

```python
response = company.info(self)
```

It's **`ClassName.method(self)`**, the same "explicit form" you saw in Part 1 (`MyClass.func2(obj)`). We pass `self` explicitly.

**Using `super()`.** Python has a special keyword `super()` for calling something from the parent class. The suggestion here is **not** to rely on it while learning, and to use the **class-name** approach instead, since it stays explicit and easy to follow. Both routes work; pick one. (See the extra note below.)

> 🔎 **Extra note, balancing that advice:** `super()` does work in multi-level inheritance, and in professional code it's actually the common way to call a parent's method. It follows the **MRO** (Method Resolution Order), so it cooperates properly when there are several parents. The class-name style is simple and explicit while you learn. Just know both styles exist and that `super()` isn't "broken".
>
> ```python
> class manager(company):
>     def __init__(self, manager_name, company_name):
>         super().__init__(company_name)       # reuse parent's constructor
>         self.manager_name = manager_name
>     def info(self):
>         return f"The manager : {self.manager_name}, " + super().info()
> ```

### 2.5 Run it

```python
obj = employee("John Doe", "Tech Solutions")
obj.employee_info()
```

Output:

```
Company Name: Tech Solutions
The employee : John Doe, Company Name: Tech Solutions
```

Why do you see "Company Name: Tech Solutions" first? Because `company.info(self)` has its own `print`, which runs when `employee_info` calls it. Then the child's own print adds the employee line with the **returned** response.

Notice: you never wrote anything for "company info" inside `employee`. You simply used it because you **inherited** it.

### 2.6 What if you don't pass the parent's variable?

If you create `employee("John Doe")` without the company name, you get an error because the constructor asks for it. Someone might say "just remove it from the constructor then", but the rule above says to **ask for it**. Don't set a default value; just require it. (Marking it with a type like `str` is good practice even if technically not required in every spot.)

Here's the full single-level file (`1_single_level.py`):

```python
class company:

    title: str = "consultancy"

    def __init__(self, company_name: str):
        self.company_name: str = company_name

    def info(self):
        print(f"Company Name: {self.company_name}")
        return f"Company Name: {self.company_name}"


class employee(company):

    def __init__(self, employee_name: str, company_name: str):
        self.employee_name = employee_name
        self.company_name = company_name

    def employee_info(self):
        response = company.info(self)
        print(f"The employee : {self.employee_name}, {response} ")


obj = employee("John Doe", "Tech Solutions")
obj.employee_info()
```

> 💡 **Connect it to what you already know:** inheritance is like a base pipeline/notebook template (for example a common "ingest" skeleton with logging and config handling) that child pipelines reuse and extend with only the parts that differ.

A reassuring note: this section is a bit complex, and it's okay to rewatch or re-read it several times. Everyone makes mistakes and learns through iterations. That's how learning works, and easy skills aren't the ones in demand.

---

## 3. "Multiple" inheritance: many children from one parent

### 3.1 The concept

Imagine the original developer published the parent class. **Many different developers** inherit it, each creating their own child class. If you only look at *your own* class and its parent, it's single level. But looking at all the classes together, there are **many branches**: that's the "multiple" idea. Also, if *you* create several classes from the same base, that's equally several single-level inheritances.

> **Multiple (in this sense) = multiple single-level inheritances.** If you've understood single level, you've understood this.

### 3.2 Code: `employee` **and** `contractor` from the same `company`

Real-life reasoning: some people are **official employees** of the organisation. Others are **contractors** who actually belong to a consultancy company, but they work in this organisation for a project. Both relate to the same company, so both can inherit `company`.

(`2.1_multiple.py`)

```python
class company:

    title: str = "consultancy"

    def __init__(self, company_name: str):
        self.company_name: str = company_name

    def info(self):
        print(f"Company Name: {self.company_name}")
        return f"Company Name: {self.company_name}"


class employee(company):

    def __init__(self, employee_name: str, company_name: str):
        self.employee_name = employee_name
        self.company_name = company_name

    def info(self):
        response = company.info(self)
        print(f"The employee : {self.employee_name}, {response} ")


class contractor(company):

    def __init__(self, contractor_name: str, company_name: str):
        self.contractor_name = contractor_name
        self.company_name = company_name

    def info(self):
        response = company.info(self)
        print(f"The contractor : {self.contractor_name}, {response} ")


obj = employee("John Doe", "Tech Solutions")
obj.info()

obj2 = contractor("Jane Smith", "Tech Solutions")
obj2.info()
```

Output:

```
Company Name: Tech Solutions
The employee : John Doe, Company Name: Tech Solutions
Company Name: Tech Solutions
The contractor : Jane Smith, Company Name: Tech Solutions
```

Same parent, two different children, and the structure is identical (a copy-paste with `contractor` in place of `employee`).

### 3.3 Same method name in parent and child, which one runs?

In this version, **both** `company` and `employee` have a method named `info` (previously the child's was `employee_info`). That's allowed. So when you do `obj.info()` where `obj` is an `employee`, which `info` runs?

> **Golden rule: Python always picks the closest member.**

- The object belongs to `employee`, so Python looks for `info` in **`employee` first** (the closest class).
- If it's not found there, Python moves to the **parent**.
- That's why the employee's `info` ran, and `company.info(self)` ran only because the child's method explicitly called it.

Remember this, because it leads directly to Python's "method resolution" concept and polymorphism-style behaviour.

---

## 4. Multi-level inheritance (a chain)

### 4.1 The concept

You created a class from a parent. Now a **new teammate** says, "I want to use your class and all its utilities and extend them." So the person inherits **your** class. Your class now acts as **their base**, and theirs is the extended version.

```
company   →   manager   →   employee
(grand-    (parent)        (child)
 parent)
```

First there's a parent, then your single-level child, then your child becomes the base for another class. That's **multi-level**.

### 4.2 Code (`3_multi_level.py`)

Start fresh with just the parent `company`, then add `manager` (single level, as before), then `employee` that inherits **only `manager`**:

```python
class company:

    title: str = "consultancy"

    def __init__(self, company_name: str):
        self.company_name: str = company_name

    def info(self):
        print(f"Company Name: {self.company_name}")
        return f"Company Name: {self.company_name}"


class manager(company):

    def __init__(self, manager_name: str, company_name: str):
        self.manager_name = manager_name
        self.company_name = company_name

    def info(self):
        response = company.info(self)
        print(f"The manager : {self.manager_name}, {response} ")
        return f"The manager : {self.manager_name}, {response} "


class employee(manager):

    def __init__(self, employee_name: str, manager_name: str, company_name: str):
        self.employee_name = employee_name
        self.manager_name = manager_name
        self.company_name = company_name

    def info(self):
        response = manager.info(self)
        print(f"The employee : {self.employee_name}, {response} ")
        return f"The employee : {self.employee_name}, {response} "


obj = employee("John Doe", "Alice Johnson", "Tech Solutions")
obj.info()
```

Points to notice:

- `employee` inherits **only `manager`**, but automatically gets `company` too, because `manager` already inherits `company`. You **don't** have to list `company` explicitly.
- Remember the rule: ask for **all attributes of all parents**. There are two parents here (`manager` and `company`), so the constructor asks for `employee_name`, `manager_name` **and** `company_name`.
- Each level calls the one above it: `employee.info → manager.info → company.info`. Method lookup goes from the **bottom to the top** (closest member first, then the next parent, then the one above). *(If `employee` had no `info`, Python would look in `manager`; if `manager` doesn't have it, then `company`.)*

Output:

```
Company Name: Tech Solutions
The manager : Alice Johnson, Company Name: Tech Solutions
The employee : John Doe, The manager : Alice Johnson, Company Name: Tech Solutions
```

All three levels show up in the last line.

### 4.3 A bug worth remembering

While running this, the final output initially showed **`None`** where the manager's response should be. Reason: the `manager.info` method **printed** the string but **did not `return` it**, so the child got `None` as the response. Fix: add `return`. **If a parent method's result is going to be used by the child, make sure it returns it.**

### 4.4 The moral of the story

You create `employee`; you have access to its parent `manager` (single level), and **through the parent you also have access to the grandparent `company`**. That's multi-level inheritance.

> 🔎 **Extra note:** you can *see* the lookup order with `employee.__mro__`, which gives `(employee, manager, company, object)`. That tuple is the **Method Resolution Order**. Python walks it left to right until it finds the method.

---

## 5. The rare case: one class inheriting from **two** independent classes

### 5.1 The concept

Very rare, but you should know it. You have **two separate base classes** (not related to each other), and you create a new class that inherits **both together**, because you want methods/attributes/features from both. It depends on requirements; if the scenario occurs, you can handle it.

### 5.2 Scenario

You work for a **consultancy company** (the one paying your salary), but you're currently working on a **project for a client company**. So you belong to both. We create:

- `company` (the consultancy), a standalone base class.
- `client_company`, another standalone base class (similar structure).
- `employee(company, client_company)`: inherits **both**.

(`2.2_multiple.py`)

```python
class company:

    title: str = "consultancy"

    def __init__(self, company_name: str):
        self.company_name: str = company_name

    def info(self):
        print(f"Company Name: {self.company_name}")
        return f"Company Name: {self.company_name}"


class client_company:

    title: str = "client company"

    def __init__(self, client_company_name: str):
        self.client_company_name: str = client_company_name

    def info(self):
        print(f"Client Company Name: {self.client_company_name}")
        return f"Client Company Name: {self.client_company_name}"


class employee(company, client_company):

    def __init__(self, employee_name: str, company_name: str, client_company_name: str):
        self.employee_name = employee_name
        self.company_name = company_name
        self.client_company_name = client_company_name

    def info(self):
        response1 = company.info(self)
        response2 = client_company.info(self)
        print(f"The employee : {self.employee_name}, {response1}, {response2} ")
        return f"The employee : {self.employee_name}, {response1}, {response2} "


obj = employee("John Doe", "Tech Solutions", "Client Corp")
obj.info()
```

Output:

```
Company Name: Tech Solutions
Client Company Name: Client Corp
The employee : John Doe, Company Name: Tech Solutions, Client Company Name: Client Corp
```

How it works:

- Put **both parent names in the brackets**, separated by a comma.
- The constructor asks for **all** variables: `employee_name`, `company_name`, `client_company_name`.
- `info` makes **two function calls**, one for each parent (`company.info(self)` and `client_company.info(self)`). The two classes are independent, so each call must name its class.
- `obj.info()` runs the employee's `info` because it's the **closest member**.

You'll rarely do this, but you now know it's possible.

> 🔎 **Extra note: what if both parents have `info` and the child has none?** Python follows the MRO order, so it picks the **left-most parent** first. With `class C(A, B)`, `C().info()` runs `A.info`. `C.__mro__` shows `(C, A, B, object)`. This is also where the famous "diamond problem" lives: when both parents share a common grandparent, MRO decides the order consistently.

---

## 6. Quick comparison of the three styles

| Style | Shape | Constructor must ask for | Parent method call |
|---|---|---|---|
| **Single level** | `child(parent)` | child's + parent's attributes | `Parent.method(self)` |
| **Multiple (several children)** | `childA(parent)`, `childB(parent)` | each child's + parent's attributes | same |
| **Multi-level** | `grandchild(child)` where `child(parent)` | attributes of **every** ancestor | each level calls the one above |
| **Two parents (rare)** | `child(p1, p2)` | child's + both parents' attributes | one call per parent |

**Method lookup rule (all styles):** *closest member first*, then upward through the parents.

---

## 7. The *concept* of polymorphism (code comes next)

Polymorphism is a very popular word. Whenever you enter programming, you'll hear, "Do you know polymorphism?" It's a fancy name (a buzzword) but the concept is simple.

### 7.1 The name

It's a combination of two **Greek** words:

- **poly** = many
- **morph** = forms

So **polymorphism = many forms**: one *kind of thing* that can take many forms.

### 7.2 Analogy: many data sources

You can fetch data from multiple sources:

- an **API**,
- a **SQL database**,
- an **S3 bucket / data lake**.

You create **three classes, one per source**:

```python
class API_fetch:
    def fetch(self): ...

class DB_fetch:
    def fetch(self): ...

class S3_fetch:
    def fetch(self): ...
```

Each class has a method with the **same name, `fetch`**, but a **different implementation**.

Now, in your code:

```python
obj = API_fetch()
obj.fetch()
```

To switch the source, you only change **which class** you create the object from:

```python
obj = DB_fetch()
obj.fetch()      # same call, unchanged

obj = S3_fetch()
obj.fetch()      # same call, unchanged
```

You **don't have to change anything** in the code that calls `obj.fetch()`. Only the class changes.

> **Action is the same (`fetch`), implementation is different (API vs DB vs S3).** That is polymorphism.

A parallel from AI engineering: when you create a client object for various LLM providers and call `invoke`, that's the same pattern: any class can be swapped in, and you keep using the same method.

### 7.3 Why is it useful?

- **Scalability.** Need one more source? Add one more class with a `fetch` method. Nothing else changes.
- **Easy upgrades.** In real projects, the code that *uses* an object is repeated in many places (you define the object once or twice, but call its methods all over). If you want to upgrade or rewire the implementation, you only change the **class name** where the object is created. Everything else stays untouched.

There are multiple forms of polymorphism; this is the standard one you need to know. You'll keep seeing more as you read real code; the intent stays the same: **many forms of a single object, same action, different implementation.**

*(The next part moves into code for this, as the first topic of Chapter 3.)*

---

## 8. Quick revision recap

- **Inheritance** = building a new class (child) on top of an existing class (parent) so you reuse its methods and attributes and add your own. Syntax: `class child(parent):`.
- **Real-world sources of parents:** your organisation's older code, and the public Python community's packages.
- **Rule:** in the child's constructor, **ask for all variables the parents need** (and set them with `self`).
- **Calling the parent's method:** `Parent.method(self)` (the explicit style used in these notes). `super()` also exists (and is widely used professionally).
- **Closest member wins:** Python looks in the child first, then goes up to the parent(s).
- **Single level** → one parent. **Multiple (several branches)** → many children of the same parent; same idea as single level repeated. **Multi-level** → chain (grandparent → parent → child); you only name the immediate parent. **Two parents (rare)** → `class C(A, B)`; call each parent separately.
- **Return** values you want to reuse (a missing `return` gave `None`).
- **Polymorphism** = many forms: same method name (`fetch`), different implementation per class; callers only change the class they instantiate.

### Self-check questions

1. What's the benefit of inheriting a class instead of copying its code?
2. Why must the child constructor ask for the parent's attributes?
3. How do you call a parent's `info` from the child, using the class-name style?
4. Python finds `info` in both child and parent; which runs and why?
5. In multi-level `employee → manager → company`, which classes do you name in `class employee(...)`? Why?
6. Why did the output show `None` in the multi-level demo, and how was it fixed?
7. Explain polymorphism using the API / DB / S3 fetch example, and name two benefits.

---

**Next up (Part 4):** Chapter 3, polymorphism in code, then **decorators** (including a pandas example), and Chapter 4, **multi-threading**.
