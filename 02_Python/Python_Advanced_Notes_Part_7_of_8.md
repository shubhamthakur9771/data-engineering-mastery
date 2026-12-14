# Python Beyond Fundamentals for the Data Domain — Revision Notes

## Part 7 of 8: APIs (How They Work, and Using Python as an API Client)

> **Map of all 8 parts**
> 1. Course overview, why OOP, setup, classes, objects, constructors
> 2. Encapsulation, reusable data-extraction class, methods (instance / class / static / dunder)
> 3. Inheritance (single, multiple, multi-level) + the *concept* of polymorphism
> 4. Polymorphism in code, decorators, multi-threading
> 5. Pydantic (basics, fields, serialization)
> 6. Asynchronous Python (`asyncio`)
> 7. APIs (fundamentals, requests, query params, tokens) ← *you are here*
> 8. PyTest (concept, basics, classes, errors, parametrize, mocks) and the OS module

This part is **Chapter 7**. First, an important scope note: **we are not learning how to *build* APIs.** We're learning how to **fetch data from APIs**: how to use Python as a **client**.

---

## 1. What is an API? (the fundamentals)

### 1.1 The problem: you can't talk to the database directly

Say some data sits in a **database** (for example an Oracle SQL database). In most organisations, a lot of the data (HR data, for instance) comes from systems like this, often from third-party providers.

You're a developer who needs that data to build pipelines or do analysis. You'd love to talk to the database and have it reply to you. **But that is not allowed**, for several reasons: **security, confidentiality**, and the security of other organisations' data. (If you could talk directly to the database, you might also be able to reach other organisations' data, which must never happen.)

### 1.2 The solution: a middleman, the **API**

So a middleman/connector is introduced: the **API**.

> **API = Application Programming Interface.** A middleman between the **client** (you) and the **data** you're asking for.

**The four steps:**

1. **You (client) → API:** "I want orders data." You send the request to the API, not to the database.
2. **API → database:** the API asks the database for it. But the database asks, *"Who are you? Which organisation?"* Just like proving you work at a company by showing an **ID card**, you must send a **credential** with your request. Usually that's a **token**, very commonly a **JWT** (**JSON Web Token**), sent along with the request.
3. **Database → API:** if the credential is right ("you are the right person"), the database returns the data **to the API**, not directly to you.
4. **API → you:** the API hands you the orders data.

### 1.3 What is behind an API: **endpoints**

The database is connected to a **backend server** where **endpoints** are created. An API is basically a **collection of endpoints**. Example endpoints for an orders database:

- `/orders`
- `/categories` (or `/products`)
- `/cancellations`

> **An endpoint = a URL.** Whenever you hit a URL that's linked to this API, the request is routed to the corresponding data.

- **Open / public endpoint:** you get the data immediately.
- **Restricted / private endpoint:** you must send a **token** (or other credentials) to prove who you are.

### 1.4 Who does what

- **Backend developers (software engineers)** create the endpoints and build the API.
- **You, the data engineer,** use the endpoints to fetch data. You are the **API consumer**, and you create a **client**.

Software engineering is your **upstream**. Everyone focuses on downstream (analytics, data science), but **upstream knowledge is even more important**. You don't need to learn front end/back end development, but **API is a non-negotiable topic**: data engineers make a *lot* of API calls. You need to know how to send requests (GET, POST, PUT, DELETE), how to work with REST APIs, and so on.

### 1.5 Front end vs back end (a nice way to see it)

Type a URL like `https://www.google.com/` in your browser. That URL is, in a sense, an endpoint that routes you to a web page; the **browser is your client** and the API returns a **web page** (front end). If you search for something, the new URL (with the search in it) also returns a page.

So you've made API calls before, via the browser. But in data work we use **Python as the client**, and we almost always call the **back end** (the real data), not the front end (icons, layout, pages). 99.99% of the time, programmatic API requests go to the back end.

> 💡 **Connect it to what you already know:** this is exactly what an ADF REST linked service / Web activity or a Databricks notebook calling a REST source does. The client sends a request (with auth in the header) to an endpoint and parses the JSON response. Here we do the same thing in plain Python.

---

## 2. Setup

We'll use a free practice API:

> **JSONPlaceholder**: a free fake REST API for learning/testing, serving billions of requests a month. It supports GET, POST, PUT, PATCH and DELETE, and you can use your own data with it.

1. Create folder `Ch-7_APIs` and a **notebook** `1_apis.ipynb` (a notebook works better here: you'll try lots of small blocks instead of creating many `.py` files).
2. **Pick your kernel**: the virtual environment (`venv`).
3. Install the library:

```bash
pip install requests
```

4. Import:

```python
import requests
import json
```

> A small correction worth knowing: `requests` is a **third-party** library (that's why you `pip install` it), not a built-in one. It's the standard Python library for creating an HTTP client.

---

## 3. The HTTP methods ↔ CRUD

There are four major ways to call an API. If you know **CRUD** operations in data, they map directly (just with different names):

| CRUD | HTTP method | Meaning |
|---|---|---|
| **R**ead | **GET** | Fetch data |
| **C**reate (broadly: send data to be processed) | **POST** | Send input; server creates/processes something |
| **U**pdate | **PUT** | Update existing data |
| **D**elete | **DELETE** | Delete data |

There's also **PATCH** (partial update) and others, but these four are the major ones.

> **In practice:** **GET and POST are your bread and butter.** You'll hardly use PUT, because few APIs allow you to change data in their database, and DELETE is rarer still. No one will let you delete data.

---

## 4. GET

### 4.1 The basic call

```python
url = "https://jsonplaceholder.typicode.com/posts/2"

response = requests.get(url)
```

The `response` object holds several things. We don't traverse the whole thing; in the data domain we look at specific parts:

```python
# Status code
print(response.status_code)     # 200

# URL
print(response.url)             # https://jsonplaceholder.typicode.com/posts/2

# Headers
print(response.headers)         # Content-Type: application/json; charset=utf-8, ...

# Response body
print(response.json())
```

What each means:

- **Status code `200`** = success: the connection to the endpoint worked **and** the data was returned.
- **`response.url`** = the exact URL that was hit.
- **`response.headers`** = information the server sent back (like `Content-Type: application/json`). You didn't set it; `get` sends and receives default headers. (Headers are covered in detail below.)
- **Body:** the actual data.

### 4.2 `.text` vs `.json()`

- `response.text` gives the **entire response as text**. Good for **debugging/testing**.
- **`response.json()`** is what you should normally use: it parses the JSON body into Python objects (dictionaries/lists).

### 4.3 Pretty-printing with `json.dumps`

```python
data = response.json()
print(json.dumps(data, indent=2))
```

`json.dumps(..., indent=2)` formats the JSON nicely with indentation (2 is a common choice; 4 also works). Whether to print `response.json()` directly or the `dumps` version depends on what you need; many people name the parsed variable `data`.

Output looks like:

```json
{
  "userId": 1,
  "id": 2,
  "title": "qui est esse",
  "body": "est rerum tempore vitae ..."
}
```

(Which record you get depends on the URL: `/posts/2` returns post 2.)

### 4.4 Path parameter and pagination (a first look)

The `2` at the end of `/posts/2` is a **path parameter**. You can change it dynamically (loop through 1, 2, 3, …). In real APIs you often combine this with **pagination** (page by page). That's the very first step; we grow step by step.

If you work with **open/public APIs** you'll use GET a lot, and GET is also used heavily with password-protected ones.

---

## 5. POST

### 5.1 What POST means

You send some **data (input)** to the API and it **does something** with it: creates a record, processes it, anything. So whenever you want the server to process *your input*, you use POST.

### 5.2 You must know the expected schema

First, see what's already there: `https://jsonplaceholder.typicode.com/posts` lists all posts (each has `userId`, `id`, `title`, `body`). To create one, you send `title`, `body` and `userId`. You **don't** send `id`, because it's auto-incrementing.

But here's the real-world point: **you can't guess what data to send.** You must **talk to the API owner/creator** and ask:

- what **data/payload** are you expecting,
- what **headers**,
- what **schema**.

(For this practice URL, everyone uses the same schema, so it's known.)

### 5.3 Method 1: the `json=` parameter

```python
url = "https://jsonplaceholder.typicode.com/posts"

data = {
    "title": "foo",
    "body": "bar",
    "userId": 1
}

response = requests.post(url, json=data)
print(response.status_code)                       # 201
print(json.dumps(response.json(), indent=2))
```

Output:

```
201
{
  "title": "foo",
  "body": "bar",
  "userId": 1,
  "id": 101
}
```

- Using `json=data`, the library **automatically sets the header** `Content-Type: application/json` for you.
- **`201` = Created.** It's commonly returned for POST.
- The server added an `id` of **101** (it had 100 posts).

### 5.4 Method 2: form data (`data=`)

```python
form_data = {
    "title": "xyz",
    "body": "abc",
    "userId": 1
}

response = requests.post(url, data=form_data)
print(response.status_code)      # 201
print(json.dumps(response.json(), indent=2))
```

Output:

```
201
{
  "title": "xyz",
  "body": "abc",
  "userId": "1",
  "id": 101
}
```

Same idea, but **`data=`** sends the payload as **form data** instead of JSON. Notice the id is again **101**: the server doesn't actually keep your data permanently; it only simulates the creation for your call.

> 🔎 **Extra note:** look closely at the second output: `"userId": "1"` is now a **string**, while with `json=` it stayed the integer `1`. Form data sends everything as text, so types aren't preserved. That's one reason `json=` is usually the better choice for JSON APIs. (You can see the difference locally: `json=` sends `Content-Type: application/json` and a JSON body; `data=` sends `application/x-www-form-urlencoded` with `title=xyz&body=abc&userId=1`.)

**PUT and DELETE:** work the same way (`requests.put(...)`, `requests.delete(...)`), but you'll rarely use them. Get and post are the main two.

---

## 6. Query parameters

### 6.1 What they are

Have you seen URLs like `...?userId=1` in your browser bar? Those are **query parameters**. When you hit a URL, the API developer may have written logic that accepts certain **parameters** with it. The request goes to the URL and **the variables are sent along and processed at that endpoint**.

### 6.2 Important rule

**You can't pick parameter names yourself.** If you pass `username` but the API only has logic for `userId`, it won't work. That's why data engineers **always ask for the API documentation**: it lists the endpoints, the parameters, and the rules. This isn't a "learning" document; it's the actual contract of the API you're consuming. You're the **API consumer** creating the client.

(For JSONPlaceholder, you can read the available query parameters on its site. Pagination parameters like `page` and `limit` are also typical.)

### 6.3 Code

```python
url = "https://jsonplaceholder.typicode.com/posts"

params = {
    "userId": 1,
    "id": 1
}

response = requests.get(url, params=params)
print(response.status_code)                    # 200
print(json.dumps(response.json(), indent=2))
```

- With just `userId: 1` you get **all posts of user 1** (it works like a **filter**; what it actually does depends on the API developer).
- With `userId: 1` **and** `id: 1` you get exactly **one** record.

The real URL that is sent looks like:

```
https://jsonplaceholder.typicode.com/posts?userId=1&id=1
```

- `?` starts the query string.
- `&` separates multiple parameters.

You *could* paste this whole URL into `requests.get(...)` and it would work. But **in industry we don't write query parameters into the URL by hand**; that's what the browser does. From Python, pass them with **`params=`** as a dictionary. It's the more professional, cleaner approach (and the library builds and encodes the URL for you). Now you also know what happens behind the scenes.

---

## 7. Headers and authentication

Authentication is **non-negotiable** in the real world. There are multiple ways, and nearly all of them work through **headers**.

> Some API providers ask for the username/token in the URL, but if you're building a professional API you ask for credentials in the **header**, not the URL. (Who puts credentials in a URL?)

### 7.1 Custom headers

```python
url = "https://jsonplaceholder.typicode.com/posts"

headers = {
    "User-Agent": "Python",                 # which client is calling
    "Accept": "application/json",           # what format we want back
    "Custom-Header": "CustomValue"          # any custom value
}

response = requests.get(url, headers=headers)
print(response.status_code)     # 200
print(response.headers)
```

- **`User-Agent`**: identifies your client (here, Python).
- **`Content-Type: application/json`**: the format of what you send.
- **`Accept: application/json`**: the format you want to receive.
- **Custom header**: any custom value. Some third-party APIs say, "we don't support tokens in the URL or the query parameter; just pass it in a custom header." That's common.

When you print the headers now, you'll see the values you set rather than only the defaults.

### 7.2 Bearer token (JWT): the most recommended approach today

```python
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}
```

- **`Authorization: Bearer <token>`** is how you send a **JSON Web Token (JWT)** in the header.
- Set the `Content-Type` to `application/json` as well.
- (In the notebook, `token` is a placeholder variable standing in for your real access token.)

### 7.3 API key authentication

```python
headers = {
    "X-API-Key": "your_api_key_here",
}
```

In the AI engineering era, everything is "API, API, API". To use any LLM or similar service, you typically send the **API key in the header** rather than a JWT. This and the bearer token are the **two most common** approaches.

### 7.4 Basic authentication (username and password)

```python
from requests.auth import HTTPBasicAuth

response = requests.get(url, auth=HTTPBasicAuth('username', 'password'))
```

- Sends a **username and password**.
- It's also common. You'll see "Basic" authentication as an option in **Azure Data Factory** REST connections, and in **Postman** (a tool that creates a client for your APIs, where you can also choose Basic).

| Method | How it's sent | Typical use |
|---|---|---|
| Bearer token / JWT | `Authorization: Bearer <token>` header | Most recommended nowadays |
| API key | `X-API-Key: <key>` header | LLM and many modern services |
| Basic auth | `auth=HTTPBasicAuth(user, pass)` | Older/internal APIs; username + password |
| Custom header | Any header the provider defines | Some third-party APIs |

> 🔎 **Extra note (good practice):** never hard-code real tokens, keys or passwords in your notebook/script. Read them from **environment variables** or a secrets store (for example Databricks secret scopes or Azure Key Vault in your day-to-day tools) and only reference them in the header.

---

## 8. Parsing, retries and status codes

- **Parsing** the response is what you did above (`response.json()`, `json.dumps`).
- **Retries** are handled with plain Python **`try/except`** (and loops); it's not specific to APIs.
- **Status codes** you should know at least at a basic level (search "API error codes" to see the full list):

| Range | Meaning |
|---|---|
| **1xx** | Informational / communication-transfer level |
| **2xx** | **Success** |
| **3xx** | **Redirection** (rare) |
| **4xx** | **Client error** (your request has a problem) |
| **5xx** | **Server error** (database/server issue) |

Common individual codes:

| Code | Meaning | What to think |
|---|---|---|
| **200** | OK | Success; connection good and data returned |
| **201** | Created | Something was created/processed (typical for POST) |
| **204** | No Content | Success but nothing to return (typical for PUT/update) |
| **400** | Bad Request | Your syntax/request isn't right |
| **401** | Unauthorized | Not authorised, or wrong credentials/ID/password |
| **403** | Forbidden | You're not allowed |
| **404** | Not Found | Can't find the requested resource |
| **500** | Internal Server Error | The server/database has a problem |
| **502 / 503** | Bad Gateway / Service Unavailable | Server-side problems |

**The practical takeaway:** when you get a response, check the status code to see whether the connection is right and what the issue is. **401** is very common when working with APIs (check your token/credentials). If you see **500**, nothing is wrong on your end: the server isn't working, so you don't need to change your code. It's not your fault.

> 🔎 **Extra note:** in real code, add `timeout=` to requests (for example `requests.get(url, timeout=10)`) so a hung server doesn't block you forever, and call `response.raise_for_status()` to turn 4xx/5xx codes into exceptions you can catch with `try/except`.

*(That closes Chapter 7. Next comes PyTest, which begins with the concept of testing, covered at the start of Part 8.)*

---

## 9. Quick revision recap

- **API** = middleman between you (client) and sensitive data. Flow: you → API (with credential) → database → API → you.
- **Endpoint** = a URL; an API is a collection of endpoints. **Open** endpoints need nothing; **private** ones need a **token**.
- Backend developers build APIs; data engineers **consume** them with Python as the **client**, hitting the **back end**.
- Library: `requests` (`pip install requests`).
- **GET** = read, **POST** = send data to create/process, **PUT** = update, **DELETE** = delete. GET and POST do most of the work.
- Response parts: `status_code`, `url`, `headers`, body via `.json()` (use `.text` to debug); pretty print with `json.dumps(data, indent=2)`.
- **POST** with `json=` (sets JSON header automatically) or `data=` (form data). **201** means created. Ask the API owner what schema is expected.
- **Query parameters**: `?userId=1&id=1`; in Python use `params={...}`. Names come from the **API documentation**.
- **Headers**: `User-Agent`, `Accept`, `Content-Type`, custom headers. **Auth:** Bearer/JWT (`Authorization`), API key (`X-API-Key`), Basic (`HTTPBasicAuth`). Credentials go in the **header**, not the URL.
- **Status codes:** 2xx success, 3xx redirect, 4xx your problem (401 = unauthorised), 5xx server problem.

### Self-check questions

1. Why can't you talk directly to a database, and how does an API solve that?
2. Walk through the four steps of a request with a token. What is a JWT?
3. What is an endpoint? What's the difference between an open and a private one?
4. Map GET/POST/PUT/DELETE to CRUD. Which two do you use the most?
5. What's the difference between `response.text` and `response.json()`? What does `json.dumps(..., indent=2)` do?
6. Show the two ways to send a POST body and one practical difference between them.
7. What is a query parameter, how do you pass it from Python, and why must you read the API documentation?
8. Write the headers for a bearer token and for an API key. Where should credentials go, header or URL?
9. You get a 401, then a 404, then a 500. What does each tell you?

---

**Next up (Part 8, the final part):** Chapter 8, **PyTest** (what unit testing is, basics, testing classes, checking errors, parametrized tests, and mocks) and Chapter 9, the **OS module** (current working directory, listing and joining paths, and loading data folders).
