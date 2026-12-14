# Databricks Asset Bundles (DABs) – Revision Notes

## Part 1 of 3: Introduction, Setup, Databricks CLI & Authentication

> **Roadmap of all parts**
> - **Part 1** – Why DABs matter, free edition setup, prerequisites, installing the Databricks CLI, authentication (profiles), basic CLI commands
> - **Part 2** – CI/CD concept, what asset bundles are, `bundle init`, folder structure, `databricks.yml`, deploying notebooks and jobs, relative paths, presets, `.databricks` folder (sync snapshots), deploying to prod, validate/summary
> - **Part 3** – Databricks Git folders, web terminal, environment variables, Lakeflow/DLT pipelines in a bundle, overriding variables at deploy time, destroying a bundle, pushing to GitHub, merging via pull request

---

## 1. What this course covers

By the end of the full course you will be able to:

- Deploy **notebooks and source code files** using bundles
- Add **Databricks workflow jobs** into bundles
- Integrate modern **Delta Live Tables (Lakeflow declarative pipelines)** in bundles
- Use **environment variables** for multiple environments (dev / QA / prod)
- Use **Databricks profiles** for authentication
- Understand **`databricks.yml`** configuration
- Work with **Databricks Git folders** and the **Databricks CLI**

---

## 2. Why learn Databricks Asset Bundles?

- It is one of the **most asked topics in Databricks interviews**. Even if an interviewer asks nine questions on other topics, the last one is very often: *"Have you worked with asset bundles? Have you deployed bundles?"* Answering that confidently can seal your selection.
- It is not only for interviews. Once you are on the job, as a data engineer you **must** work with bundles, because they are how you ship your work to higher environments.
- It is **not just about bundles**. It brings together:
  - DevOps
  - CI/CD
  - Local development
  - Git inside Databricks
  - CLI
- Prerequisite level: only a **very basic understanding of Databricks**. Bundles are a separate domain, linked to CI/CD and deployment, so you do not need deep Databricks knowledge.
- If you want a Databricks foundation first, the recommendation was a "modern Databricks with Unity Catalog" course (covers Unity Catalog, metastore, external locations, etc.).

---

## 3. Approach of the course

1. First, do everything with the **Databricks CLI** (command line interface). This is the **backbone** of asset bundles.
2. Then, do the same thing using **Databricks Git folders** (these were formerly called *Repos*; very popular now).
3. Also see how to **develop locally** with VS Code or any IDE.

Tip from the video: **take notes**. There is a lot of ground to cover, but it is manageable.

---

## 4. Creating a Databricks Free Edition account

Bundles are usually used with cloud providers (Azure / AWS / GCP), but you **don't need any cloud account**. The whole course is done on the **Free Edition**, including deployment.

**Steps**

1. Search "Databricks free edition" in your browser and click **Try for free**.
2. You will land on a page that offers the express setup, **Databricks for work** (14-day free trial with up to $400 credits). **Don't pick this one** – we want something that stays free for longer.
3. Look for the link that says something like *"Do you want Databricks for personal use? Get the core features free forever with Free Edition."* Click it.
4. Click **Get started for free** and sign up with Google / Microsoft / email. **No business email needed.**
5. After signing up, log in (click "already using Databricks? Login") and choose your cloud (e.g., AWS) to enter the workspace.

**About the Free Edition**

- It is almost identical to the paid/cloud version.
- It has some restrictions, e.g., on the **metastore** (you will see this limitation later when creating catalogs through the CLI).
- For learning Databricks, it is enough.

---

## 5. Prerequisites on your machine

Before starting, have these ready:

| Requirement | Why |
|---|---|
| **VS Code** (or any IDE) | Local development of the bundle |
| **Python** installed | Needed for tooling and Python-based bundle templates |
| **UV** (optional but recommended) | Modern, very fast Python package manager |

### About UV
- UV is a newer Python package/project manager from Astral.
- Claimed to be **10–100x faster than pip** (it is built with Rust).
- Many organizations are moving from pip to UV.
- Install it with:
  ```bash
  pip install uv
  ```
  (There is also a PowerShell installer, and options like pipx / Homebrew – pip is the simplest.)

---

## 6. What is the Databricks CLI?

- **CLI = Command Line Interface.** It lets you interact with the Databricks platform from your **local terminal** or **automation scripts**.
- You can also run CLI commands **inside a Databricks workspace using the web terminal** (we use this later in the Git folders part).
- **How it works:** the CLI is **not magic** – it is a **wrapper built on top of REST APIs**. When you run a command such as listing catalogs, the CLI is making the REST API call for you behind the scenes. So you don't have to build API calls and parse the responses yourself.
- **Important:** asset bundle commands (`databricks bundle ...`) are built **entirely on top of the CLI**. You need the CLI even to initialize a bundle.

### Installing the CLI (Windows)

- On Windows, use **winget** (Chocolatey and WSL are alternatives). On Mac/Linux, use the `curl`-based install (Homebrew on Mac also works).
- The CLI is installed with winget rather than pip because it is a **proper piece of software**, not just a Python library.

```bash
winget search databricks
winget install Databricks.DatabricksCLI
```

- If it is already installed, winget says *"Found an existing package already installed"* and tries to **upgrade** it. That's fine.
- It downloads from the official Databricks GitHub repo.

**Verify the installation**

```bash
databricks -v
```

You should see something like `Databricks CLI v0.268.0` (your version may differ).

**Troubleshooting**

- If the version doesn't show, **close all terminals** and reopen.
- Allow 5–10 minutes; winget installs take time to be recognized.
- If still not working, **restart your laptop**.
- Same applies inside VS Code's terminal: restart the IDE/terminal or the machine if `databricks -v` isn't recognized.
- Since it is software (not a library), it works from **any virtual environment**.

---

## 7. Setting up the working folder in VS Code

- Create an **empty folder** (in the video: `asset-bundles-tutorial`) and open it via **File → Open Folder**.
- Open the terminal: **three dots → Terminal → New Terminal**, or use the shortcut (Ctrl + `).
- Confirm `databricks -v` works in this terminal.

---

## 8. Authentication: connecting the CLI to your workspace

For the CLI to talk to Databricks, Databricks must know that the requests coming from your local machine are **authentic**.

### Two types of authentication

| Type | Meaning | Typical use |
|---|---|---|
| **U2M** | User-to-Machine | Easy to set up; what we use in this course; also very popular in organizations |
| **M2M** | Machine-to-Machine | Needs **service principals** and a cloud provider; ideal for organizational automation |

We use **U2M**.

### Logging in

```bash
databricks auth login
```

1. Provide the **host**: your workspace URL.
   - Find it via **Compute → SQL warehouse → Serverless → Connection details** (the host), or simply copy it from the browser address bar.
   - **Always include `https://`** in the full URL. If you copy only the hostname without `https://`, you may get errors later while deploying a bundle.
2. It asks for a **profile name**. Type `dev` (we're creating a development profile).
3. The browser opens, you authorize, and you see **Authenticated**.
4. Result: *"Profile dev was successfully saved"*.

### Where is the profile stored? `.databrickscfg`

- The profile is saved in a **configuration file called `.databrickscfg`**.
- Location: on Windows, in `C:\Users\<your-user-name>\`.
- It contains all your **profiles** (host, auth type, etc.).
- It may contain a **`[DEFAULT]`** section: this profile is a **fallback** used when you don't specify any profile.
  - You can remove the default section if you want (it's not a big deal).
  - If you remove it, you must **always specify the profile name** with commands.
- Example content: a `[dev]` section with the `host` and `auth_type = databricks-cli`.

### Listing profiles

```bash
databricks auth profiles
```

- Shows all profiles, their host (the full URL), and whether they are **valid**.
- Useful help trick: `databricks -h` lists all commands, and you can drill down hierarchically, e.g. `databricks auth -h`.

---

## 9. Exploring CLI commands

You don't need to memorize commands – **use help** or the official **CLI commands documentation** (organized by area, e.g., Unity Catalog → catalogs, metastores, grants, functions, etc.).

### General pattern

```bash
databricks <command> <subcommand> [arguments] [flags]
databricks <command> -h        # get help on that command
```

Always specify **`--profile <name>`** (or `-p`). If you only have one profile it will use that, but with multiple profiles it gets confused – so always specify it.

### 9.1 Catalogs

Get help:
```bash
databricks catalogs -h
```
Available subcommands: `get`, `list`, `update`, `delete`, `create`.

**List catalogs**
```bash
databricks catalogs list --profile dev
```
- Shows all catalogs in the workspace (in a fresh free workspace you'll typically see `system` and a default managed catalog).

**Create a catalog (CLI) – limitation in the Free Edition**
```bash
databricks catalogs create asset_bundles --profile dev
```
- You'll get an error like: *"Metastore storage root URL does not exist. Default storage is enabled in your account. You can use UI to create a new catalog using default storage."*
- Reason: in Free Edition you **don't have full control at the metastore level**, so catalog creation by CLI doesn't work.
- **Workaround:** create the catalog via the **UI**:
  - Catalog → Create catalog → name it **`asset_bundles`** → default grants → save.

**Inspect a catalog**
```bash
databricks catalogs get asset_bundles --profile dev
```
- Shows name, type (managed), owner, metastore ID, storage location, etc.

### 9.2 Schemas

You *do* have full control of objects **inside** the catalog, so schema creation works.

```bash
databricks schemas -h
databricks schemas create -h
databricks schemas create bronze asset_bundles --profile dev
```
- Syntax: `databricks schemas create <schema_name> <catalog_name>`
- Refresh the catalog in the UI and you'll see the **`bronze`** schema.
- Behind the scenes, the CLI made a **REST API call** (create), and you didn't have to build it yourself.

---

## 10. Why all this CLI work matters

> **Databricks Asset Bundle commands are purely built on top of the Databricks CLI.**
> You need the CLI to even **create/initialize** the bundle, which is what we do next (Part 2).

### Quick recap of Part 1

- DABs are a must-know for interviews and real projects.
- Use the **Free Edition**; no cloud account needed.
- Install **VS Code**, **Python**, **UV**, and the **Databricks CLI** (via winget).
- The CLI is a **wrapper over REST APIs**.
- Authenticate via **U2M**: `databricks auth login` → creates a profile (`dev`) saved in **`.databrickscfg`**.
- Use `databricks auth profiles` to list profiles; use `-h` to explore commands.
- Always include `https://` in the host; always pass `--profile`.
- Free Edition can't create catalogs via CLI (do it from UI), but can create schemas.

**➡️ Say "next" to get Part 2** (CI/CD concept, bundle init, folder structure, YAML, deploy, jobs, presets, `.databricks` snapshots, prod deployment).
