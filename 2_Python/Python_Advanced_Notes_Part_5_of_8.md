# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 5 of 8: Pydantic (Data Validation and Parsing)

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism
> 4. Polymorphism in code, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization) ← *you are here*
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (requests, query params, tokens)
> 8. PyTest (basics, classes, errors, parametrize, mocks) and the OS module

This part is **Chapter 5**. It's a very popular library right now: it is booming across data engineering and AI engineering, and many solutions depend on it. It also puts your OOP knowledge (inheritance!) to work.

---

## 1. What is Pydantic and why do we need it?

### 1.1 The gap in Python

Python has **no built-in data validation and data parsing capability**. Still, there are ways to achieve it. The options:

| Option | What it gives you | Verdict |
|---|---|---|
| **`TypedDict`** | Lightweight typing for dictionaries. It only gives **warnings while writing code**; it **won't break your code** if the schema is wrong at runtime | Good, but no hard validation |
| **`dataclass`** | The **older** way of defining structured classes | Was used before Pydantic |
| **Pydantic** | **Strict rules.** If the schema is wrong, it **breaks** deliberately so it can't create a disaster for downstream solutions | **The way to go** in modern solutions |

Pydantic acts as a strong **guard rail at the very beginning**: whoever uses your solution has to use the **exact schema**.

> Note: `TypedDict` isn't really a full alternative, because it does not provide hard data validation. `dataclass` is good and is what people used *before* Pydantic, but after Pydantic, Pydantic is the answer.

### 1.2 Two things it's used for

> **Data validation** and **data parsing**. Just these two.

### 1.3 Key features (from the official documentation)

- **Type validation** and **automatic parsing**.
- **Error reporting**: if something is wrong it throws clear errors.
- **Nested models**: you'd use your OOP knowledge (inheritance, hierarchy) for this.
- **Performance**: the core is written in a fast systems language, so it's very quick; you can rely on it.
- **Serialization**: convert models to JSON and dictionaries and back, and generate JSON schema.
- **Strict mode vs lenient mode**: you can choose how strictly you want to fail. In lenient mode it can be "just a warning this time"-style behaviour (type coercion).
- It's very widely adopted: huge GitHub popularity and used by some of the largest and most recognisable organisations in the world.

### 1.4 A clarification

This chapter is about **Pydantic** (data validation/parsing). **Pydantic AI** is a separate product built for AI engineering / GenAI (creating agents; something like an alternative to LangChain). It is **not** what we use here.

---

## 2. Setup

Because we want to run several code cells one after another, use a **Jupyter notebook (`.ipynb`)** instead of a plain `.py` file.

1. Create the folder `Ch-5_Pydantic` and a notebook `1_basics.ipynb`.
2. **Select the kernel**: pick your **virtual environment** (the `venv`/`.venv` you created in Part 1), **not** the global Python. If you don't see it, click refresh.
3. Install the package **inside the virtual environment** (the terminal must show the environment is active):

```bash
pip install pydantic
pip install ipykernel          # the notebook will prompt for it if missing
pip install email-validator    # needed later for EmailStr (see Fields section)
```

(Ignore the "upgrade pip" notice. On a Mac, use `pip`/`python3` from within the activated environment.)

---

## 3. Basics (`1_basics.ipynb`)

### 3.1 `BaseModel`: the class that does everything

```python
from pydantic import BaseModel
```

`BaseModel` is a **class**. You define your schema as **your own class that inherits from `BaseModel`**. `BaseModel` then converts your schema class into a **Pydantic model**. (This is why the inheritance chapter came first.)

### 3.2 Define a schema

```python
class employee_schema(BaseModel):
    name: str
    id: int
    department: str
```

Notice:

- **No methods, no constructor.** You only declare **class variables with their data types**.
- **You can't skip the data type**: the type *is* the schema. Name must be a string, `id` an integer (or string, depending on your schema), `department` a string.

Run the cell: you now have a Pydantic model.

### 3.3 Create an object

```python
obj = employee_schema(name="John Doe", id=123, department="HR")
obj
```

Output:

```
employee_schema(name='John Doe', id=123, department='HR')
```

You don't get a plain class object; you get a **Pydantic object** showing its fields. (Pass values with their names, `name=...`, as good practice, so it's clear which value goes to which variable.)

**Second way: a dictionary.** Some people prefer to pass the values as a dictionary and **unpack** it with `**`:

```python
obj2 = employee_schema(**{"name": "John Doe", "id": 123, "department": "HR"})
obj2
```

Output: the same. This (packing/unpacking a dictionary) is equivalent to the keyword version. The dictionary form is very handy when your data arrives as a dict/JSON, which is typical in pipelines.

### 3.4 Where is the validation? Passing the wrong type

```python
employee_schema(name="John Doe", id=123, department=101)
```

Result:

```
ValidationError: 1 validation error for employee_schema
department
  Input should be a valid string
```

You declared `department` as `str` but passed an integer, so you get **one validation error**. Fix it (use `"HR"`) and it works.

> **This is data validation.** It will not let your code run if the schema is broken. This kind of hard data validation isn't available natively in Python.

### 3.5 Coercion vs strict types

A surprise: the schema says `id: int`. What if we pass the **string** `"101"`?

```python
obj3 = employee_schema(**{"name": "John Doe", "id": "101", "department": "HR"})
obj3
# employee_schema(name='John Doe', id=101, department='HR')
```

It **worked**, and `id` became the integer `101` (no quotes). Why?

> **Coercion (lenient behaviour).** Pydantic tries its best to **convert** your value into the declared type. `"101"` can easily be turned into `101`, so it does it and doesn't break anything.

**But there's a limit.** Pass something that can't be converted, like `"abc"` for an integer, and you get an error:

```
ValidationError: ... Input should be a valid integer, unable to parse string as an integer
```

So coercion means Pydantic **helps you**, but only as far as it can. You still need to pass the right schema.

### 3.6 Strict types: no coercion at all

In the data domain you often want a **well-defined schema**: not even a string `"101"` where an integer is expected. For that, Pydantic has **strict types**.

```python
from pydantic import StrictInt

class employee_schema(BaseModel):
    name: str
    id: StrictInt          # strict integer: no conversion allowed
    department: str

obj4 = employee_schema(**{"name": "John Doe", "id": 101, "department": "HR"})
obj4
# employee_schema(name='John Doe', id=101, department='HR')
```

- With `id=101` (a real integer) it works.
- With `id="101"` (a string) it now **fails**: `Input should be a valid integer`, because `StrictInt` refuses to convert.

That's **hard / strict validation**: you don't even want Pydantic to coerce. There are similar strict types for other types (for example `StrictStr`).

> **A practical note from running notebooks:** if the import suddenly shows as undefined (e.g. `BaseModel is not defined`) after you refresh or restart the kernel, simply **re-run the earlier cells**. The notebook forgets everything on a restart.

| Mode | Example | Result |
|---|---|---|
| Lenient (default) | `id: int`, pass `"101"` | Converted to `101` |
| Lenient, impossible | `id: int`, pass `"abc"` | Validation error |
| Strict | `id: StrictInt`, pass `"101"` | Validation error |
| Strict | `id: StrictInt`, pass `101` | OK |

> 🔎 **Extra notes:**
> - **Missing field:** leaving out a required field gives `Field required`.
> - **Unknown extra keys** (e.g. passing `extra=1`) are **silently ignored** by default.
> - You can read errors programmatically with `except ValidationError as e: e.errors()` (returns a list of dicts with the field, message and type), which is great for logging bad records in a pipeline.

> 💡 **Connect it to what you already know:** a Pydantic model is a schema contract, like defining an explicit `StructType` instead of letting Spark infer the schema. Lenient mode is similar to implicit casting; strict mode is like failing the run if the incoming column type isn't exactly what you declared (think schema-enforcement vs schema-on-read).

---

## 4. Fields (`2_Fields.ipynb`)

Create a new notebook (pick the same virtual environment kernel). Here we add **rules** to the schema.

### 4.1 `Field`: more features per attribute

```python
from pydantic import BaseModel, Field, EmailStr
from typing import Optional, Literal
```

`Field` adds extra capabilities and rules to a variable. You can set the **minimum length**, **maximum length**, make something **required** or **optional**, and more. This is "next level" validation that wasn't available in Python natively.

### 4.2 The full schema

```python
class employee_schema(BaseModel):

    name: str = Field(..., min_length=3, max_length=50)
    age: int = Field(..., gt=18, lt=65)
    email: EmailStr = Field(..., description="Employee's email address")
    department: Optional[str] = None
    gender: Literal['Male', 'Female', 'Other'] = Field(..., description="Employee's gender")
```

Go through each line:

| Line | Meaning |
|---|---|
| `Field(...)` | The three dots **`...`** mean **this field is required** (no default) |
| `name: str = Field(..., min_length=3, max_length=50)` | Required string; length must be **3 to 50** characters |
| `age: int = Field(..., gt=18, lt=65)` | Required integer; **greater than 18** and **less than 65**. (`gt`/`lt` are strict; use **`ge`/`le`** for "greater/less than or equal to") |
| `email: EmailStr = ...` | A special **email type**. You don't need to write a regex any more; Pydantic gives you a ready-made type. `description=` documents the field |
| `department: Optional[str] = None` | **Optional** string with **default `None`**. If someone doesn't give it, it's `None` (you could set a default like `"HR"` instead) |
| `gender: Literal['Male','Female','Other'] = Field(...)` | The value **must be one of the listed values**. Required |

**Where do `Optional` and `Literal` come from?** Not from Pydantic; they come from Python's **`typing`** module, which provides more data types. You import them (`from typing import Optional, Literal`).

### 4.3 `EmailStr` needs one more package

Running the schema above gives an error: *email-validator is not installed*. Fix:

```bash
pip install email-validator
```

(Or `pip install "pydantic[email]"`.) Then re-run.

### 4.4 Create an object

```python
obj = employee_schema(
    name="John Doe",
    age=30,
    email="john.doe@example.com",
    department="IT",
    gender="Male",
)
obj
```

Output:

```
employee_schema(name='John Doe', age=30, email='john.doe@example.com', department='IT', gender='Male')
```

### 4.5 Try to break the rules

- **Email without `@`** → validation error. Everyone knows an email needs an `@`, and Pydantic enforces that format. (You can put almost any rule you want using Pydantic.)
- **Skip `department`** → still works, because it is optional.
- **Skip `name`** (or any other required field) → error, because it's required (`Field required`).
- **Name shorter than 3 characters**, **age ≤ 18 or ≥ 65**, **gender not in the list** → each fails with a clear message (for example *String should have at least 3 characters*, *Input should be greater than 18*, *Input should be 'Male', 'Female' or 'Other'*).

> This is far more than simple type validation: it's **rule-based validation** built right into the schema.

---

## 5. Serialization (`3_Serialization.ipynb`)

### 5.1 The question

You've created a validated object. **How do you actually use its values** in your code or pipeline? That's what serialization answers. Pydantic has built-in serialization with two main methods.

(Notebook setup: same schema and same `obj` as in the Fields notebook.)

### 5.2 `model_dump()`: object → dictionary

```python
obj.model_dump()
```

Output:

```python
{'name': 'John Doe',
 'age': 30,
 'email': 'john.doe@example.com',
 'department': 'IT',
 'gender': 'Male'}
```

Now it's a **plain dictionary**, so anything you know about dictionaries applies. Use keys, `.keys()`, `.values()`, `.items()`, for example:

```python
d = obj.model_dump()
d["name"]
d.keys()
d.values()
d.items()
```

### 5.3 `model_dump_json()`: object → JSON string

```python
obj.model_dump_json()
```

Output:

```
'{"name":"John Doe","age":30,"email":"john.doe@example.com","department":"IT","gender":"Male"}'
```

JSON here is basically a **string** version of your dictionary. Some people prefer working with a JSON string, some with a dictionary. The choice is yours. To turn a JSON string back into a dictionary, use `json.loads(...)` from any JSON library. In practice, `model_dump()` is the one most commonly used.

> 💡 **Connect it to what you already know:** `model_dump()` gives you the dict you'd feed to a DataFrame constructor (`pd.DataFrame([obj.model_dump(), ...])` or `spark.createDataFrame`), while `model_dump_json()` is what you'd write to a JSON/landing file or send in an API request body.

---

## 6. How much of Pydantic will you use in real work?

> **Base model + fields + rules + serialization = roughly 80–90% of your day-to-day Pydantic work.**

The remaining ~10–20% is higher-level configuration, advanced models, advanced rules, and **inheritance within Pydantic**, also called **nested models**. Explore those later; these three notebooks (basics, fields, serialization) cover most of what you'll use.

*(That closes Chapter 5. Next comes asynchronous Python, which starts the next part.)*

---

## 7. Quick revision recap

- **Why Pydantic?** Python has no hard built-in validation/parsing. `TypedDict` only hints; dataclasses are the older way; **Pydantic enforces the schema** and fails loudly (a guard rail for downstream systems).
- **Used for:** data **validation** and data **parsing**.
- **Setup:** use the **virtual environment** as the notebook kernel; `pip install pydantic` (plus `email-validator` for `EmailStr`).
- **Schema:** `class X(BaseModel):` with **typed attributes only** (no `__init__`, no methods).
- **Create objects:** `X(name="…", id=1)` or `X(**some_dict)`. Wrong type → `ValidationError`.
- **Coercion:** by default `"101"` → `101`; `"abc"` → error. **Strict types** (`StrictInt`) disable coercion.
- **`Field(...)`:** `...` = required; `min_length`, `max_length`, `gt/lt` (`ge/le`), `description`. **`EmailStr`** for emails. **`Optional[str] = None`** for optional fields. **`Literal[...]`** for a fixed list of allowed values. (`Optional`/`Literal` come from `typing`.)
- **Serialization:** `model_dump()` → dict; `model_dump_json()` → JSON string.
- **Pydantic ≠ Pydantic AI** (a different, AI-agent-oriented product).

### Self-check questions

1. Why does Python need something like Pydantic? How is it different from `TypedDict` and dataclasses?
2. What does `class Emp(BaseModel): ...` do, and why are there no constructors or methods in it?
3. Two ways to create an object from the same data?
4. What is coercion? Give one example where it succeeds and one where it fails.
5. How do you stop coercion for an integer field?
6. What do `Field(...)`, `Optional[str] = None`, and `Literal[...]` each mean?
7. What extra package does `EmailStr` need, and what happens if the email lacks an `@`?
8. Difference between `model_dump()` and `model_dump_json()`?

---

**Next up (Part 6):** Chapter 6, **Asynchronous Python**: why async matters, `asyncio` basics, awaiting an API, running multiple APIs together, and coordinating multiple tasks (`gather`).
