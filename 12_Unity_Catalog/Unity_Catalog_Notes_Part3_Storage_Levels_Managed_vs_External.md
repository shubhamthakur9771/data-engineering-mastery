# Unity Catalog Masterclass: Revision Notes

## Part 3 of 4: Storage Levels and Managed vs External Tables

> **Where we are:** Parts 1 and 2 gave you the theory plus a fully built environment: storage account, workspace, metastore, access connector, credential, and external locations (`raw`, `enriched`, and the metastore root one).
> **In this part:** *where does your data actually get stored?* We walk through the storage hierarchy (metastore → catalog → schema → object) with live demos, then settle **managed tables vs external tables.**
> **Part 4 next:** volumes, catalog explorer (lineage, discovery), data masking with functions, and next steps.

---

## 1. Why this part matters

You now understand the setup. Next you need to understand **three layers of storage** (metastore-level, catalog-level, schema-level) and then the **object level** (managed vs external tables). Once this is clear you'll have a very clear picture of Unity Catalog. The recipe: first learn how these levels work, then talk about managed and external tables.

---

## 2. Setting up the notebook

1. In the **Workspace**, click **Create → Folder** and name it, e.g., `databricks unity catalog`.
2. Inside it, **Create → Notebook.** (Click the three-bar icon if you want more screen space. Ignore the trial banner about 14 days.)
3. Name it something like **`storage levels`.**

**About notebook files:** the notebooks shared alongside the video are `.dbc` files, which are **Databricks-only archives**. They won't open on your computer or in a Git viewer (they show up empty). To use one: **Workspace → three dots → Import**, upload the `.dbc`, and everything appears.

**Connecting compute:** the notebook is like a Jupyter notebook, except it has a **Connect** button to attach compute.
- You haven't created any compute and you **don't need to.** Attach **serverless compute**, which already exists.
- You don't manage the cluster, scale it, pick VM sizes, number of cores, number of nodes, or driver size. **Nothing.** Just serverless.

To write notes inside the notebook, add a **Markdown/Text** cell.

---

## 3. Scenario 1: Metastore-level storage

> **Storage is defined only at the metastore level.** Not for the catalog, not for the schema, not for the table.

**What happens?** The data for your tables is saved in the **metastore's managed storage location.**

Picture it: only the metastore is attached to the storage account (the **managed storage location**). The catalog is managed, the schema is managed, the objects are managed, i.e., none of them are attached to any external data lake.

### Step 1: Create a catalog with no storage location
You can use the UI (shown in Part 2) or code:

```sql
CREATE CATALOG IF NOT EXISTS managed_catalog;
```
- `IF NOT EXISTS` is a good habit to avoid errors.
- We **leave out** `MANAGED LOCATION`. Without it you get the normal catalog with **no storage account attached.**

### Step 2: Create a schema
For a schema you must say which catalog it belongs to:

```sql
CREATE SCHEMA IF NOT EXISTS managed_catalog.managed_schema;
```
(No location here either.)

### Step 3: Create a table (three-level namespace, no location)
```sql
CREATE TABLE IF NOT EXISTS managed_catalog.managed_schema.managed_table (
  id INT,
  name STRING
);

INSERT INTO managed_catalog.managed_schema.managed_table VALUES
  (1, '...'), (2, '...'), (3, '...');

SELECT * FROM managed_catalog.managed_schema.managed_table;
```

### Where is the data?
Databricks doesn't hold data, so it must be somewhere. Open the **metastore container** in the storage account and navigate: **tables → (a folder with an identifier ID) → your table's files.**

- Every new table you create in this setup lands inside that same metastore container, in its own ID folder.
- So with only metastore-level storage, **all data goes into the metastore's storage account.**

---

## 4. Scenario 2: Catalog-level storage

> **The metastore is attached to the data lake AND the catalog is attached to a data lake.** What happens? I'll show you instead of telling you.

### Create an external-location-backed catalog
Instead of creating a new external location, we use a **dedicated folder inside the metastore container** (e.g., a folder named `catalog`). Use `MANAGED LOCATION` in the catalog definition:

```sql
CREATE CATALOG IF NOT EXISTS external_catalog
MANAGED LOCATION 'abfss://<metastore-container>@<storage-account>.dfs.core.windows.net/catalog';
```

### Errors you may hit (real ones from the demo)
1. **A typo in the path** (a missing letter in the container/storage name) → "does not exist"-type error. Fix the spelling.
2. **Permission denied:** *"User does not have CREATE MANAGED STORAGE on external location / metastore root location."*

**Why the permission error, even though you're the admin?**
- The **metastore root location** (the external location that was **automatically created by the account console** when you made the metastore) is **owned by the Entra ID account**, not by your normal account.
- Being metastore admin isn't enough; you aren't the **owner of that external location.**

**What was tried (and what finally worked):**
- Checked that the metastore admin is the `admins` group and that you're in it. ✔ (not the cause)
- Granted `CREATE CATALOG` / all privileges on the **metastore** to `admins` (Metastore settings → Permissions → Grant). Fine, but **not the actual fix.**
- **The fix:** go to **Catalog → External data → External locations →** open the **metastore root location** → **Permissions → Grant** your own user (`ALL PRIVILEGES`, which includes the managed storage privilege) → **Confirm.**
- Alternatives that also work: **create a new external location** with the same address, or use a **dedicated container** for the catalog.

After granting, the catalog creates successfully.

### Then create a schema (no storage) and a table
```sql
CREATE SCHEMA IF NOT EXISTS external_catalog.external_schema;
```
This schema is not attached to any data lake itself; it's a **managed schema inside an external-location catalog.**

Create the same table in this catalog (this time you can name it `external_catalog.external_schema.managed_table`), then insert and select. (Gotcha from the demo: after creating the new table, a `SELECT` returned nothing at first, because the earlier insert had gone into the *other* table. Run the insert for this table too.)

### Where is the data now?
Not in the metastore's general `tables` area. It's **inside the `catalog` folder** you pointed the catalog to.

> **Rule:** if the storage account is attached at both the **metastore** and the **catalog**, **the catalog's location gets priority**, because it is **closer to the object.**

---

## 5. Scenario 3: Schema-level storage

> **The schema is also attached to a data lake.** You should already know the answer: the data goes **inside the schema's location**, because the schema is **even closer to the object.**

Create a new schema with its own folder (e.g., create a folder named `schema` in the metastore container):

```sql
CREATE SCHEMA IF NOT EXISTS external_catalog.external_schema_2
MANAGED LOCATION 'abfss://<metastore-container>@<storage-account>.dfs.core.windows.net/schema';
```

### A keyword gotcha
In the demo the first attempt used `LOCATION` and failed. The lesson:
- **`LOCATION` is only for tables.**
- **Catalogs and schemas use `MANAGED LOCATION`.**

Create the table in that schema, insert, select, and check storage. The data lives **inside the schema's folder.**

### The golden rule of storage levels
> **The level closest to the object takes precedence. The data is stored at that level's location, and all upper-level storage locations are ignored.**

**Order of precedence (closest wins):**
**Table (object level) → Schema → Catalog → Metastore**

---

## 6. Managed tables vs external tables

So far none of our tables had a location. In the real world you also create tables stored in a **totally different location**, sometimes even a **different storage account.** So let's understand both, including pros and cons. (Which is better? **It depends.** Understand the logic first and the rest is easy.)

### 6.1 Managed tables: how they work
Two things are involved: the **metastore** and the **data**.

- You create a table with catalog name, schema name, table name.
- **Metadata** (catalog, schema, table name) → saved in the **metastore.**
- **Real data** (Parquet/Delta files) → saved in the **managed data lake** (Databricks-managed location).

**What if you `DROP` it?**
- The metadata is removed **and** the underlying data is removed too. Why? Because it lives in the managed data lake that **Databricks manages**, so Databricks is allowed to delete it.

### 6.2 External tables: how they work
- **Metadata** (catalog, schema, table) → still in the **metastore.**
- **Data** → in **your own external data lake.**

**What's the advantage?** **You own the data.** Databricks **cannot drop or remove** this data.

**What if you `DROP` it?**
- The table definition (catalog, schema, table name) is removed from the metastore.
- **The files remain** in your data lake. You're the only owner.

### 6.3 So which is better? Both are amazing, but...
Managed tables are becoming **more and more popular.** Earlier the argument was only about **owning the data**; now it's about **performance.**

**Managed tables, advantages:**
1. **`UNDROP`:** if you drop a managed table, you can **undrop it within 7 days.** The only real concern (deleting data) is mostly gone.
2. **Automatic optimization:** you don't need to manage **partitions, liquid clustering**, and the like. Just create the table and Databricks gives the best performance, because **they own the data**, they know how to store and optimize it, and how to retrieve it quickly.

**External tables, advantages:**
- The data is **always under your control.**
- Trade-off: **you** must manage the optimization and the housekeeping for performance.

> It all depends on your requirements and what you're trying to do.

### 6.4 Demo: DROP and UNDROP on a managed table
```sql
DROP TABLE external_catalog.external_schema.managed_table;
```
- In the catalog explorer, the table definition is **gone** from the metastore.
- But look at storage: the data is **still there.** That's because of the 7-day `UNDROP` window; it will be **automatically deleted within 7 days.**

Bring it back:
```sql
UNDROP TABLE external_catalog.external_schema.managed_table;
```
Within a few seconds, the table is back. **This is the power of managed tables now that `UNDROP` exists.**

### 6.5 Demo: creating an external table
Add the `EXTERNAL` keyword and a `LOCATION`. Say we want the data to live **outside the metastore container**, in the **`raw`** container:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS external_catalog.external_schema.external_table (
  id INT,
  name STRING
)
LOCATION 'abfss://raw@<storage-account>.dfs.core.windows.net/external_table';

INSERT INTO external_catalog.external_schema.external_table VALUES (...);   -- no "IF NOT EXISTS" on INSERT!

SELECT * FROM external_catalog.external_schema.external_table;
```
(Gotcha from the demo: adding `IF NOT EXISTS` to the `INSERT` statement caused a syntax error. It doesn't belong there.)

**Result:** the data shows up in the **`raw`** container, in a folder called `external_table`.

### The key observation
> **An external table doesn't respect anything above it.** You provided storage at the metastore level, at the catalog level, at the schema level. It doesn't care. It's "the cool guy in the classroom." It **always saves data at the table's own location**, because the table (the object) is the closest layer to the data.

This is **object-level storage.**

### Final precedence picture
| Level | Defined with | Result |
|---|---|---|
| Metastore only | Metastore storage path | Everything saved in the metastore location |
| Catalog | `CREATE CATALOG ... MANAGED LOCATION` | Catalog location beats metastore |
| Schema | `CREATE SCHEMA ... MANAGED LOCATION` | Schema location beats catalog and metastore |
| Table (external) | `LOCATION` on the table | Table location beats everything |

---

## 7. Practice message

You've now understood the Unity Catalog concept, but **understanding isn't practicing.** Make a promise to **redo all these steps from scratch.** You might wonder whether you really need all this, but sit in interviews and you'll realize how helpful it is.

What's left in the video: **volumes** (managed and external), the five powerful capabilities we discussed at the start (lineage, discoverability, and so on) in the UI, and finally **data masking and row-level security.**

---

## 8. Quick revision box for Part 3

| Topic | Remember this |
|---|---|
| Notebook | Attach **serverless compute**: no cores, nodes, or driver choices; `.dbc` files must be **imported** into Databricks |
| Metastore-level storage | Only metastore has a path → all tables land in the metastore location |
| Catalog-level storage | `CREATE CATALOG ... MANAGED LOCATION '<path>'` → beats metastore |
| Schema-level storage | `CREATE SCHEMA ... MANAGED LOCATION '<path>'` → beats catalog |
| Keyword rule | **`LOCATION` = tables only; `MANAGED LOCATION` = catalogs & schemas** |
| Precedence | **Closest to the object wins**; all upper locations are ignored |
| Permission gotcha | Metastore root external location is owned by the Entra ID account → grant yourself privileges on it (or use a new external location / dedicated container) |
| Managed table | Metadata in metastore, data in Databricks-managed storage; `DROP` removes both |
| External table | Metadata in metastore, data in **your** lake; `DROP` removes only metadata |
| `UNDROP` | Restores a dropped **managed** table within **7 days** |
| Managed advantage | `UNDROP` + automatic optimization (partitions, liquid clustering handled for you) |
| External advantage | You keep control of the data, but you do the optimizing |

### Self-check questions
1. If storage is defined at metastore, catalog, and schema level, where does a managed table's data go?
2. Why did creating the catalog fail even though you were the metastore admin, and how was it fixed?
3. What's the difference between `LOCATION` and `MANAGED LOCATION`?
4. What happens to the files when you drop an external table? A managed table?
5. How long is the `UNDROP` window?
6. Why are managed tables becoming more popular than external ones?

---

*Next up in Part 4 (final):* **volumes** (external and managed), exploring the **catalog explorer** (details, permissions, lineage, insights, quality monitoring), **data masking** using Unity Catalog **functions**, and the suggested next steps after this masterclass.
