# Data Engineering Mastery

<div align="center">

**A structured, hands-on knowledge base for learning and revising modern data engineering.**

[![SQL](https://img.shields.io/badge/SQL-Notes-blue?logo=postgresql)](./01_SQL/) 
[![Python](https://img.shields.io/badge/Python-Advanced-yellow?logo=python)](./02_Python/) 
[![PySpark](https://img.shields.io/badge/PySpark-Hands--on-orange?logo=apachespark)](./03_Pyspark/) 
[![Azure](https://img.shields.io/badge/Azure-ADF-0078D4?logo=microsoftazure)](./04_ADF/) 
[![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-red?logo=databricks)](./05_Databricks/)

**14 learning areas · 151 Markdown notes · 12 Jupyter notebooks · 10 Databricks/Python practice scripts**

</div>

> This repository brings together structured notes, revision material and practical exercises across the data engineering stack. Use the roadmap to move from core programming and data querying into distributed processing, cloud data integration, lakehouse engineering, orchestration, governance and architecture.

---

## Contents

- [Learning roadmap](#-learning-roadmap)
- [Repository at a glance](#-repository-at-a-glance)
- [Explore all topics and files](#-explore-all-topics-and-files)
- [Suggested study sequence](#-suggested-study-sequence)
- [How to use this repository](#-how-to-use-this-repository)
- [Contributing](#-contributing)

## 🧭 Learning roadmap

```text
SQL → Advanced Python → PySpark
                         │
                         ├── Azure Data Factory (ADF)
                         │
                         └── Databricks / Delta Lake
                                  │
                                  ├── Declarative Pipelines
                                  ├── Lakeflow Jobs
                                  ├── Structured Streaming
                                  ├── Unity Catalog
                                  └── Asset Bundles

dbt ───────────────────────────────┘
Airflow ── workflow orchestration
Data Architecture & Modeling ── design principles across the stack
```

The roadmap is a navigation aid, not a strict prerequisite graph. Several areas can be studied in parallel once the relevant fundamentals are comfortable.

## 📊 Repository at a glance

| Area | What you'll find | Files |
|---|---|---:|
| [SQL](./01_SQL/) | SQL foundations through practical querying and advanced analytical patterns: database concepts, DDL, constraints, keys, SELECT, filtering, joins, UNION, DML, transformations, CASE, window functions, subqueries, CTEs, scenarios, views, procedures and functions. | 4 |
| [Advanced Python](./02_Python/) | Eight-part advanced Python series for data-domain work, covering OOP, classes and constructors, encapsulation, reusable extraction classes, inheritance, polymorphism, decorators, multithreading, Pydantic, asyncio, APIs, PyTest and OS utilities. | 8 |
| [PySpark](./03_Pyspark/) | Progressive PySpark learning path from DataFrames and transformations to joins, Spark SQL, windows, nested data, partitions, shuffle, caching, execution plans, performance, advanced I/O, UDFs and production ETL, with hands-on notebooks. | 31 |
| [Azure Data Factory (ADF)](./04_ADF/) | Azure Data Factory fundamentals and advanced implementation: architecture, linked services, Integration Runtime, datasets, pipelines, activities, control flow, Copy Activity, parameters, triggers, Mapping Data Flows, file formats, metadata-driven pipelines, incremental loads/CDC, medallion orchestration, Synapse/Fabric integration, resilience, monitoring, security, CI/CD and cost tuning. | 42 |
| [Databricks](./05_Databricks/) | Databricks platform and compute, Delta Lake, ingestion, Auto Loader, Lakeflow Connect, Unity Catalog governance, medallion and declarative pipelines, CDC/SCD, Lakeflow Jobs, Git and Asset Bundles, CI/CD, monitoring, troubleshooting, streaming, modeling, sharing and federation, plus practice scripts. | 45 |
| [Apache Airflow](./06_Airflow/) | Eight-part Apache Airflow revision series covering foundations, components and architecture, installation/UI, DAGs, versioning, operators, XComs, parallelism and branching, scheduling, incremental loads, templating, special dates, assets and DAG orchestration. | 8 |
| [dbt](./07_DBT/) | Five-part dbt series covering ELT concepts, setup, Databricks connectivity, project structure, Bronze models, configs and schemas, tests, seeds, analysis, ref(), Jinja, macros, Silver models, snapshots/SCD Type 2, dbt build and deployment. | 5 |
| [Delta Lake & Delta Live Tables](./08_Delta_table/) | Four-part Delta Lake and Delta Live Tables series: lakehouse foundations, Delta transaction log, table creation, schema and constraints, time travel, maintenance, optimization, schema evolution, MERGE, Change Data Feed, streaming and DLT pipelines. | 4 |
| [Spark Declarative Pipelines](./09_Spark_Declarative_pipeline/) | Six-part Spark Declarative Pipelines / DLT series: declarative foundations, workspace and project setup, materialized views, views and streaming tables, append flows, Auto CDC, expectations, parameters, a Bronze/Silver/Gold sales warehouse capstone, operations and cheat sheet. | 6 |
| [Lakeflow Jobs](./10_Lakeflow_Jobs/) | Four-part Databricks Lakeflow Jobs series covering orchestration, DAGs, Jobs vs Pipelines, setup, task configuration and dependencies, conditional execution, For Each loops, dynamic values, task values, widgets, repair runs, SQL task values, ingestion scenarios, alerts, scheduling, triggers, parameters, compute and notifications. | 4 |
| [Spark Structured Streaming](./11_Spark_Streaming/) | Five-part PySpark Structured Streaming series: streaming foundations, bounded vs unbounded data, stateless/stateful processing, setup and JSON, batch-to-stream conversion, checkpoints, idempotency, triggers, archiving, output modes, foreachBatch, event time, windows and watermarking. | 5 |
| [Unity Catalog](./12_Unity_Catalog/) | Unity Catalog concepts and governance, Azure workspace and metastore setup, credentials and external locations, and managed vs external storage/table behavior across storage levels. | 3 |
| [Databricks Asset Bundles](./13_Asset_Bundles/) | Three-part Databricks Asset Bundles series covering concepts, CLI and authentication, CI/CD and DevOps, bundle initialization and structure, YAML configuration, deployment, presets, snapshots, production, Git folders, variables, pipeline overrides and GitHub workflows. | 3 |
| [Data Architecture & Data Modeling](./14_Data_Architecture/) | Five-part data architecture and modeling series: architecture foundations and maturity, architecture design and evolution, data marts/fabric/mesh/medallion, batch and streaming patterns including Lambda/Kappa, OLTP vs OLAP, Inmon/Kimball/hybrid approaches, dimensional modeling, facts/dimensions and star/snowflake schemas. | 5 |

| **Total learning materials** | **Markdown notes, notebooks and practice scripts** | **173** |

> Counts are based on the uploaded ZIP archive. The archive also contains `.gitignore` and `.DS_Store`, which are repository housekeeping files and are not counted as learning materials.

## 📚 Explore all topics and files

Every file discovered in the uploaded archive is linked below. Folder links open the corresponding directory in GitHub; file links use repository-relative paths so they continue to work when this README is viewed from the repository root.

### SQL

SQL foundations through practical querying and advanced analytical patterns: database concepts, DDL, constraints, keys, SELECT, filtering, joins, UNION, DML, transformations, CASE, window functions, subqueries, CTEs, scenarios, views, procedures and functions.

**[📂 Open SQL folder](./01_SQL/)**

- [SQL_Notes_Part1_Foundations_DDL_Keys.md](./01_SQL/SQL_Notes_Part1_Foundations_DDL_Keys.md) — SQL Bootcamp – Revision Notes
- [SQL_Notes_Part2_Querying_Joins_DML.md](./01_SQL/SQL_Notes_Part2_Querying_Joins_DML.md) — SQL Bootcamp – Revision Notes
- [SQL_Notes_Part3_Transformations_CASE_Window.md](./01_SQL/SQL_Notes_Part3_Transformations_CASE_Window.md) — SQL Bootcamp – Revision Notes
- [SQL_Notes_Part4_Subqueries_CTE_Scenarios_Programmability.md](./01_SQL/SQL_Notes_Part4_Subqueries_CTE_Scenarios_Programmability.md) — SQL Bootcamp – Revision Notes

### Advanced Python

Eight-part advanced Python series for data-domain work, covering OOP, classes and constructors, encapsulation, reusable extraction classes, inheritance, polymorphism, decorators, multithreading, Pydantic, asyncio, APIs, PyTest and OS utilities.

**[📂 Open Advanced Python folder](./02_Python/)**

- [Python_Advanced_Notes_Part_1_of_8.md](./02_Python/Python_Advanced_Notes_Part_1_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_2_of_8.md](./02_Python/Python_Advanced_Notes_Part_2_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_3_of_8.md](./02_Python/Python_Advanced_Notes_Part_3_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_4_of_8.md](./02_Python/Python_Advanced_Notes_Part_4_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_5_of_8.md](./02_Python/Python_Advanced_Notes_Part_5_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_6_of_8.md](./02_Python/Python_Advanced_Notes_Part_6_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_7_of_8.md](./02_Python/Python_Advanced_Notes_Part_7_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes
- [Python_Advanced_Notes_Part_8_of_8.md](./02_Python/Python_Advanced_Notes_Part_8_of_8.md) — Python Beyond Fundamentals for the Data Domain — Revision Notes

### PySpark

Progressive PySpark learning path from DataFrames and transformations to joins, Spark SQL, windows, nested data, partitions, shuffle, caching, execution plans, performance, advanced I/O, UDFs and production ETL, with hands-on notebooks.

**[📂 Open PySpark folder](./03_Pyspark/)**

#### Basic

- [B1_pyspark_dataframes_guide.md](./03_Pyspark/Basic/B1_pyspark_dataframes_guide.md) — PySpark DataFrames — Complete Study Guide
- [B2_pyspark_dataframe_transformations_guide.md](./03_Pyspark/Basic/B2_pyspark_dataframe_transformations_guide.md) — PySpark DataFrame Transformations — Complete Beginner Guide
- [B3_pyspark_column_expressions_guide.md](./03_Pyspark/Basic/B3_pyspark_column_expressions_guide.md) — PySpark Column Expressions — A Complete Beginner's Guide
- [B4_pyspark_string_datetime_functions_guide.md](./03_Pyspark/Basic/B4_pyspark_string_datetime_functions_guide.md) — PySpark String & Date/Time Functions — A Complete Beginner's Guide
- [B5_pyspark_nulls_duplicates_dataquality_guide.md](./03_Pyspark/Basic/B5_pyspark_nulls_duplicates_dataquality_guide.md) — PySpark: NULLs, Duplicates & Data Quality — A Complete Beginner's Guide
- [B6_pyspark_aggregation_guide.md](./03_Pyspark/Basic/B6_pyspark_aggregation_guide.md) — PySpark Aggregation — A Complete Beginner's Guide
- [B7_pyspark_joins_guide.md](./03_Pyspark/Basic/B7_pyspark_joins_guide.md) — PySpark: Joins — A Complete Beginner's Guide
- [B8_pyspark_batch_io_guide.md](./03_Pyspark/Basic/B8_pyspark_batch_io_guide.md) — PySpark: Building Reliable Batch I/O Pipelines — A Complete Beginner's Guide
- [B9_pyspark_spark_sql_guide.md](./03_Pyspark/Basic/B9_pyspark_spark_sql_guide.md) — PySpark: Spark SQL — A Complete Beginner's Guide

#### Intermediate

- [I10_production_pyspark_etl_guide.md](./03_Pyspark/Intermediate/I10_production_pyspark_etl_guide.md) — Production PySpark ETL — Complete Beginner-to-Interview Guide
- [I1_pyspark_window_functions_guide.md](./03_Pyspark/Intermediate/I1_pyspark_window_functions_guide.md) — PySpark Window Functions — Complete Beginner-to-Interview Guide
- [I2_pyspark_nested_complex_data_guide.md](./03_Pyspark/Intermediate/I2_pyspark_nested_complex_data_guide.md) — PySpark: Nested & Complex Data — Complete Beginner-to-Advanced Guide
- [I3_Partitions_and_Repartitioning.md](./03_Pyspark/Intermediate/I3_Partitions_and_Repartitioning.md) — Topic I3: Partitions & Repartitioning
- [I4_spark_shuffle_data_movement_guide.md](./03_Pyspark/Intermediate/I4_spark_shuffle_data_movement_guide.md) — Spark Shuffle & Data Movement — Complete Beginner-to-Interview Guide
- [I5_pyspark_caching_persistence_guide.md](./03_Pyspark/Intermediate/I5_pyspark_caching_persistence_guide.md) — PySpark: Caching & Persistence — Complete Beginner-to-Advanced Guide
- [I6_Spark_Execution_and_Query_Plans.md](./03_Pyspark/Intermediate/I6_Spark_Execution_and_Query_Plans.md) — Topic I6: Spark Execution & Query Plans
- [I7_spark_performance_optimization_guide.md](./03_Pyspark/Intermediate/I7_spark_performance_optimization_guide.md) — Spark Performance Optimization — Complete Beginner-to-Interview Guide
- [I8_pyspark_advanced_io_guide.md](./03_Pyspark/Intermediate/I8_pyspark_advanced_io_guide.md) — PySpark: Advanced Data I/O — Complete Beginner-to-Advanced Guide
- [I9_UDFs_and_Advanced_Functions.md](./03_Pyspark/Intermediate/I9_UDFs_and_Advanced_Functions.md) — Topic I9: UDFs & Advanced Functions

#### Practice

- [I10_production_pyspark_etl_practice.ipynb](./03_Pyspark/Practice/I10_production_pyspark_etl_practice.ipynb) — 🏗️ Production PySpark ETL — Practice Notebook
- [I1_B10_SparkSQL_WindowFunctions_Practice.ipynb](./03_Pyspark/Practice/I1_B10_SparkSQL_WindowFunctions_Practice.ipynb) — Topic B10 + I1 — Spark SQL Interchangeability & Window Functions
- [I2_PySpark_Nested_Data_Practice.ipynb](./03_Pyspark/Practice/I2_PySpark_Nested_Data_Practice.ipynb) — I2. Nested & Complex Data in PySpark — Practice Notebook
- [I3_Partitions_Repartitioning_Practice.ipynb](./03_Pyspark/Practice/I3_Partitions_Repartitioning_Practice.ipynb) — I3. Partitions & Repartitioning — Practice Notebook
- [I4_pyspark_shuffle_practice.ipynb](./03_Pyspark/Practice/I4_pyspark_shuffle_practice.ipynb) — I4. Shuffle & Data Movement — PySpark Practice Notebook
- [I5_Caching_Persistence_Practice.ipynb](./03_Pyspark/Practice/I5_Caching_Persistence_Practice.ipynb) — I5. Caching & Persistence — Practice Notebook
- [I6_Execution_QueryPlans_Practice.ipynb](./03_Pyspark/Practice/I6_Execution_QueryPlans_Practice.ipynb) — I6. Spark Execution & Query Plans — Practice Notebook
- [I7_spark_performance_optimization_practice.ipynb](./03_Pyspark/Practice/I7_spark_performance_optimization_practice.ipynb) — ⚡ Spark Performance Optimization — Practice Notebook
- [I8_Advanced_Data_IO_Practice.ipynb](./03_Pyspark/Practice/I8_Advanced_Data_IO_Practice.ipynb) — I8. Advanced Data I/O — Practice Notebook
- [I9_UDFs_Advanced_Functions_Practice.ipynb](./03_Pyspark/Practice/I9_UDFs_Advanced_Functions_Practice.ipynb) — I9. UDFs & Advanced Functions — Practice Notebook
- [P_B10_SparkSQL_Practice.ipynb](./03_Pyspark/Practice/P_B10_SparkSQL_Practice.ipynb) — Spark SQL & PySpark Practice Notebook
- [P_B8_pyspark_joins_practice.ipynb](./03_Pyspark/Practice/P_B8_pyspark_joins_practice.ipynb) — B8. Joins — PySpark Practice Notebook

### Azure Data Factory (ADF)

Azure Data Factory fundamentals and advanced implementation: architecture, linked services, Integration Runtime, datasets, pipelines, activities, control flow, Copy Activity, parameters, triggers, Mapping Data Flows, file formats, metadata-driven pipelines, incremental loads/CDC, medallion orchestration, Synapse/Fabric integration, resilience, monitoring, security, CI/CD and cost tuning.

**[📂 Open Azure Data Factory (ADF) folder](./04_ADF/)**

#### Basic

- [A1-Part1-ADF-Fundamentals.md](./04_ADF/Basic/A1-Part1-ADF-Fundamentals.md) — Module A1 — ADF Fundamentals & Architecture (Part 1 of 2)
- [A1-Part2-ADF-Fundamentals.md](./04_ADF/Basic/A1-Part2-ADF-Fundamentals.md) — Module A1 — ADF Fundamentals & Architecture (Part 2 of 2)
- [A2_linked_services_ir_datasets_Part2.md](./04_ADF/Basic/A2_linked_services_ir_datasets_Part2.md) — Module A2 — Linked Services, Integration Runtime & Datasets
- [A2_linked_services_ir_datasets_Part3.md](./04_ADF/Basic/A2_linked_services_ir_datasets_Part3.md) — Module A2 — Linked Services, Integration Runtime & Datasets
- [A2_linked_services_ir_datasets_part1.md](./04_ADF/Basic/A2_linked_services_ir_datasets_part1.md) — Module A2 — Linked Services, Integration Runtime & Datasets
- [A3_Pipelines_Activities_ControlFlow_Part1.md](./04_ADF/Basic/A3_Pipelines_Activities_ControlFlow_Part1.md) — Module A3 — Pipelines, Activities & Control Flow Basics
- [A3_Pipelines_Activities_ControlFlow_Part2.md](./04_ADF/Basic/A3_Pipelines_Activities_ControlFlow_Part2.md) — Module A3 — Pipelines, Activities & Control Flow Basics
- [A3_Pipelines_Activities_ControlFlow_Part3.md](./04_ADF/Basic/A3_Pipelines_Activities_ControlFlow_Part3.md) — Module A3 — Pipelines, Activities & Control Flow Basics
- [A4_Copy_Activity_Deep_Dive_Part1.md](./04_ADF/Basic/A4_Copy_Activity_Deep_Dive_Part1.md) — Module A4: Copy Activity Deep Dive — Part 1 of 3
- [A4_Copy_Activity_Deep_Dive_Part2.md](./04_ADF/Basic/A4_Copy_Activity_Deep_Dive_Part2.md) — Module A4: Copy Activity Deep Dive — Part 2 of 3
- [A4_Copy_Activity_Deep_Dive_Part3.md](./04_ADF/Basic/A4_Copy_Activity_Deep_Dive_Part3.md) — Module A4: Copy Activity Deep Dive — Part 3 of 3 (Final Part)
- [A5_Parameters_Variables_Expressions_SystemVariables.md](./04_ADF/Basic/A5_Parameters_Variables_Expressions_SystemVariables.md) — Module A5: Parameters, Variables, Expressions & System Variables
- [A6_Triggers_and_Scheduling.md](./04_ADF/Basic/A6_Triggers_and_Scheduling.md) — Module A6 — Triggers & Scheduling
- [A7_Mapping_Data_Flows_Basics_Part1.md](./04_ADF/Basic/A7_Mapping_Data_Flows_Basics_Part1.md) — Module A7 — Mapping Data Flows Basics (Part 1 of 3)
- [A7_Mapping_Data_Flows_Basics_Part2.md](./04_ADF/Basic/A7_Mapping_Data_Flows_Basics_Part2.md) — Module A7 — Mapping Data Flows Basics (Part 2 of 3)
- [A7_Mapping_Data_Flows_Basics_Part3.md](./04_ADF/Basic/A7_Mapping_Data_Flows_Basics_Part3.md) — Module A7 — Mapping Data Flows Basics (Part 3 of 3)
- [A8_Part1_Reading_Writing_FileFormats.md](./04_ADF/Basic/A8_Part1_Reading_Writing_FileFormats.md) — Module A8 — Reading, Writing & File Format Handling
- [A8_Part2_Reading_Writing_FileFormats.md](./04_ADF/Basic/A8_Part2_Reading_Writing_FileFormats.md) — Module A8 — Reading, Writing & File Format Handling

#### Intermediate

- [I1 — Mapping Data Flows_Part1.md](./04_ADF/Intermediate/I1%20%E2%80%94%20Mapping%20Data%20Flows_Part1.md) — Module I1 — Mapping Data Flows: Advanced Transformations
- [I1 — Mapping Data Flows_Part2.md](./04_ADF/Intermediate/I1%20%E2%80%94%20Mapping%20Data%20Flows_Part2.md) — Module I1 — Mapping Data Flows: Advanced Transformations
- [I1 — Mapping Data Flows_Part3.md](./04_ADF/Intermediate/I1%20%E2%80%94%20Mapping%20Data%20Flows_Part3.md) — Module I1 — Mapping Data Flows: Advanced Transformations
- [I10_Performance_Tuning_Cost_Optimization_Part1.md](./04_ADF/Intermediate/I10_Performance_Tuning_Cost_Optimization_Part1.md) — Module I10 — Performance Tuning & Cost Optimization (Part 1 of 2)
- [I10_Performance_Tuning_Cost_Optimization_Part2.md](./04_ADF/Intermediate/I10_Performance_Tuning_Cost_Optimization_Part2.md) — Module I10 — Performance Tuning & Cost Optimization (Part 2 of 2)
- [I2_Metadata_Driven_Dynamic_Pipelines_Part1.md](./04_ADF/Intermediate/I2_Metadata_Driven_Dynamic_Pipelines_Part1.md) — Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 1 of 3)
- [I2_Metadata_Driven_Dynamic_Pipelines_Part2.md](./04_ADF/Intermediate/I2_Metadata_Driven_Dynamic_Pipelines_Part2.md) — Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 2 of 3)
- [I2_Metadata_Driven_Dynamic_Pipelines_Part3.md](./04_ADF/Intermediate/I2_Metadata_Driven_Dynamic_Pipelines_Part3.md) — Module I2 — Metadata-Driven & Dynamic Pipeline Frameworks (Part 3 of 3 — Final)
- [I3_Incremental_Load_CDC_Part1.md](./04_ADF/Intermediate/I3_Incremental_Load_CDC_Part1.md) — Module I3 — Incremental Load & Change Data Capture Patterns (Part 1 of 2)
- [I3_Incremental_Load_CDC_Part2.md](./04_ADF/Intermediate/I3_Incremental_Load_CDC_Part2.md) — Module I3 — Incremental Load & Change Data Capture Patterns (Part 2 of 2)
- [I4_Part1_Setup_And_Subtopics_1to3.md](./04_ADF/Intermediate/I4_Part1_Setup_And_Subtopics_1to3.md) — Module I4 — Medallion Architecture Orchestration with ADF & Databricks
- [I4_Part2_Subtopics_4to6.md](./04_ADF/Intermediate/I4_Part2_Subtopics_4to6.md) — Module I4 — Medallion Architecture Orchestration with ADF & Databricks
- [I4_Part3_Subtopics_7to9.md](./04_ADF/Intermediate/I4_Part3_Subtopics_7to9.md) — Module I4 — Medallion Architecture Orchestration with ADF & Databricks
- [I4_Part4_Subtopics_10to12_Cleanup_MasteryCheck.md](./04_ADF/Intermediate/I4_Part4_Subtopics_10to12_Cleanup_MasteryCheck.md) — Module I4 — Medallion Architecture Orchestration with ADF & Databricks
- [I5_Synapse_Fabric_Integration_Part1.md](./04_ADF/Intermediate/I5_Synapse_Fabric_Integration_Part1.md) — Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 1 of 3)
- [I5_Synapse_Fabric_Integration_Part2.md](./04_ADF/Intermediate/I5_Synapse_Fabric_Integration_Part2.md) — Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 2 of 3)
- [I5_Synapse_Fabric_Integration_Part3.md](./04_ADF/Intermediate/I5_Synapse_Fabric_Integration_Part3.md) — Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 3 of 3 — Final)
- [I6_Error_Handling_Retry_Alerting_Part1.md](./04_ADF/Intermediate/I6_Error_Handling_Retry_Alerting_Part1.md) — Module I6 — Error Handling, Retry, Alerting & Pipeline Resilience
- [I6_Error_Handling_Retry_Alerting_Part2.md](./04_ADF/Intermediate/I6_Error_Handling_Retry_Alerting_Part2.md) — Module I6 — Error Handling, Retry, Alerting & Pipeline Resilience
- [I7_Monitoring_Logging_Diagnostics_Part1.md](./04_ADF/Intermediate/I7_Monitoring_Logging_Diagnostics_Part1.md) — Module I7 — Monitoring, Logging & Diagnostics (Part 1 of 2)
- [I7_Monitoring_Logging_Diagnostics_Part2.md](./04_ADF/Intermediate/I7_Monitoring_Logging_Diagnostics_Part2.md) — Module I7 — Monitoring, Logging & Diagnostics (Part 2 of 2)
- [I8_Security_ManagedIdentity_KeyVault_Networking.md](./04_ADF/Intermediate/I8_Security_ManagedIdentity_KeyVault_Networking.md) — Module I8 — Security: Managed Identity, Key Vault & Networking
- [I9_CICD_Git_Integration_Part1.md](./04_ADF/Intermediate/I9_CICD_Git_Integration_Part1.md) — Module I9 — CI/CD & Git Integration for ADF (Part 1 of 2)
- [I9_CICD_Git_Integration_Part2.md](./04_ADF/Intermediate/I9_CICD_Git_Integration_Part2.md) — Module I9 — CI/CD & Git Integration for ADF (Part 2 of 2)

### Databricks

Databricks platform and compute, Delta Lake, ingestion, Auto Loader, Lakeflow Connect, Unity Catalog governance, medallion and declarative pipelines, CDC/SCD, Lakeflow Jobs, Git and Asset Bundles, CI/CD, monitoring, troubleshooting, streaming, modeling, sharing and federation, plus practice scripts.

**[📂 Open Databricks folder](./05_Databricks/)**

#### Notes

- [D10-1-dimensional-modeling-scd-medallion.md](./05_Databricks/Notes/D10-1-dimensional-modeling-scd-medallion.md) — D10.1 — Dimensional Modeling, SCD, and Medallion Modeling Patterns
- [D10-2-delta-sharing.md](./05_Databricks/Notes/D10-2-delta-sharing.md) — D10.2 — Delta Sharing
- [D10-3-lakehouse-federation-external-tables-marketplace.md](./05_Databricks/Notes/D10-3-lakehouse-federation-external-tables-marketplace.md) — D10.3 — Lakehouse Federation, External Tables, and Data Marketplace
- [D11_Debugging_and_Deployment.md](./05_Databricks/Notes/D11_Debugging_and_Deployment.md) — D11. Debugging & Deployment (Advanced)
- [D1_Databricks_Platform_Fundamentals_and_Compute.md](./05_Databricks/Notes/D1_Databricks_Platform_Fundamentals_and_Compute.md) — D1. Databricks Platform Fundamentals & Compute
- [D2_01_Delta_Lake_Fundamentals_TransactionLog.md](./05_Databricks/Notes/D2_01_Delta_Lake_Fundamentals_TransactionLog.md) — D2.1 — Delta Lake Fundamentals & the Transaction Log
- [D2_02_Schema_Management.md](./05_Databricks/Notes/D2_02_Schema_Management.md) — D2.2 — Schema Enforcement, Evolution, Generated Columns, Constraints & Table Properties
- [D2_03_TimeTravel_MERGE_DML.md](./05_Databricks/Notes/D2_03_TimeTravel_MERGE_DML.md) — D2.3 — Time Travel, MERGE / Upsert, UPDATE, DELETE
- [D2_04_Optimization_Maintenance.md](./05_Databricks/Notes/D2_04_Optimization_Maintenance.md) — D2.4 — OPTIMIZE, ZORDER, Liquid Clustering, Deletion Vectors, VACUUM
- [D2_05_ChangeDataFeed.md](./05_Databricks/Notes/D2_05_ChangeDataFeed.md) — D2.5 — Change Data Feed (CDF)
- [D3-01-batch-vs-incremental-copy-into.md](./05_Databricks/Notes/D3-01-batch-vs-incremental-copy-into.md) — D3.1 — Batch vs Incremental Ingestion & `COPY INTO`
- [D3-02-autoloader-schema-evolution.md](./05_Databricks/Notes/D3-02-autoloader-schema-evolution.md) — D3.2 — Auto Loader (`cloudFiles`) Deep Dive
- [D3-03-lakeflow-connect-storage-volumes.md](./05_Databricks/Notes/D3-03-lakeflow-connect-storage-volumes.md) — D3.3 — Lakeflow Connect, External Locations, Storage Credentials & Volumes
- [D3-04-bronze-patterns-landing-zone-decision-guide.md](./05_Databricks/Notes/D3-04-bronze-patterns-landing-zone-decision-guide.md) — D3.4 — Multiplexed Bronze Ingestion, Landing Zone Design & Master Decision Guide
- [D4-01-unity-catalog-fundamentals.md](./05_Databricks/Notes/D4-01-unity-catalog-fundamentals.md) — D4.1 — Unity Catalog Fundamentals
- [D4-02-privileges-access-control.md](./05_Databricks/Notes/D4-02-privileges-access-control.md) — D4.2 — Privilege Model, GRANT/REVOKE, Ownership, Identities
- [D4-03-row-column-security.md](./05_Databricks/Notes/D4-03-row-column-security.md) — D4.3 — Row/Column-Level Security & PII Handling
- [D4-04-lineage-audit-system-tables.md](./05_Databricks/Notes/D4-04-lineage-audit-system-tables.md) — D4.4 — Lineage, Audit Logs, Tags/Comments, Information Schema & System Tables
- [D4-05-scenarios-exam-practice.md](./05_Databricks/Notes/D4-05-scenarios-exam-practice.md) — D4.5 — Worked Scenarios (Exam-Style Practice)
- [D5-01-medallion-architecture.md](./05_Databricks/Notes/D5-01-medallion-architecture.md) — D5 · Part 0 — Medallion Architecture (Bronze / Silver / Gold)
- [D5-02-lakeflow-concepts-and-syntax.md](./05_Databricks/Notes/D5-02-lakeflow-concepts-and-syntax.md) — D5 · Part 1 — Lakeflow Declarative Pipelines: Concepts, Materialized Views vs Streaming Tables, Syntax
- [D5-03-expectations-data-quality.md](./05_Databricks/Notes/D5-03-expectations-data-quality.md) — D5 · Part 2 — Expectations & Data Quality
- [D5-04-pipeline-modes-dev-vs-prod.md](./05_Databricks/Notes/D5-04-pipeline-modes-dev-vs-prod.md) — D5 · Part 3 — Pipeline Modes (Triggered vs Continuous) & Development vs Production Settings
- [D5-05-apply-changes-cdc-scd.md](./05_Databricks/Notes/D5-05-apply-changes-cdc-scd.md) — D5 · Part 4 — APPLY CHANGES INTO: CDC, SCD Type 1, SCD Type 2
- [D5-06-dag-lineage-testing-eventlog.md](./05_Databricks/Notes/D5-06-dag-lineage-testing-eventlog.md) — D5 · Part 5 — Pipeline DAG & Lineage, Testing Pipelines, Monitoring, Pipeline Event Log
- [D6_Lakeflow_Jobs_Workflows.md](./05_Databricks/Notes/D6_Lakeflow_Jobs_Workflows.md) — D6 — Lakeflow Jobs / Workflows Orchestration
- [D7-1-databricks-repos-git-integration.md](./05_Databricks/Notes/D7-1-databricks-repos-git-integration.md) — D7.1 — Databricks Repos and Git Integration
- [D7-2-databricks-asset-bundles.md](./05_Databricks/Notes/D7-2-databricks-asset-bundles.md) — D7.2 — Databricks Asset Bundles (DABs)
- [D7-3-cicd-pipelines-testing-secrets.md](./05_Databricks/Notes/D7-3-cicd-pipelines-testing-secrets.md) — D7.3 — CI/CD Pipelines, Testing, Promotion, and Secrets
- [D8_01_Spark_UI_and_Query_History.md](./05_Databricks/Notes/D8_01_Spark_UI_and_Query_History.md) — D8 — Monitoring, Troubleshooting & Cost/Performance Optimization on Databricks
- [D8_02_System_Tables_Monitoring_Alerting.md](./05_Databricks/Notes/D8_02_System_Tables_Monitoring_Alerting.md) — D8 — Part 2 of 5: System Tables, Job Run Monitoring & Alerting
- [D8_03_Cluster_Metrics_Logs_Skew_Spill_Photon.md](./05_Databricks/Notes/D8_03_Cluster_Metrics_Logs_Skew_Spill_Photon.md) — D8 — Part 3 of 5: Cluster Metrics, Driver/Executor Logs, Skew/Spill Diagnosis, Photon
- [D8_04_Cluster_Sizing_Autoscaling_Spot_Cost_Tagging.md](./05_Databricks/Notes/D8_04_Cluster_Sizing_Autoscaling_Spot_Cost_Tagging.md) — D8 — Part 4 of 5: Cluster Sizing, Autoscaling, Spot vs On-Demand, DBU Cost & Tagging
- [D8_05_Troubleshooting_Playbook_Lakehouse_Monitoring_Scenarios.md](./05_Databricks/Notes/D8_05_Troubleshooting_Playbook_Lakehouse_Monitoring_Scenarios.md) — D8 — Part 5 of 5: Troubleshooting Playbook, Lakehouse Monitoring & Worked Scenarios
- [D9_Structured_Streaming_on_Databricks.md](./05_Databricks/Notes/D9_Structured_Streaming_on_Databricks.md) — D9. Structured Streaming on Databricks

#### Practice

- [D10_Modeling_Sharing_Federation_Exercises_and_ExamPrep.py](./05_Databricks/Practice/D10_Modeling_Sharing_Federation_Exercises_and_ExamPrep.py) — Databricks notebook source
- [D1_Practice_Notebook.py](./05_Databricks/Practice/D1_Practice_Notebook.py) — Databricks notebook source
- [D2_Delta_Lake_Practice_Notebook.py](./05_Databricks/Practice/D2_Delta_Lake_Practice_Notebook.py) — Databricks notebook source
- [D3_Ingestion_Practice.py](./05_Databricks/Practice/D3_Ingestion_Practice.py) — Databricks notebook source
- [D4_Unity_Catalog_Practice_Notebook.py](./05_Databricks/Practice/D4_Unity_Catalog_Practice_Notebook.py) — Databricks notebook source
- [D5-medallion-practice.py](./05_Databricks/Practice/D5-medallion-practice.py) — Databricks notebook source
- [D6_Lakeflow_Jobs_Practice.py](./05_Databricks/Practice/D6_Lakeflow_Jobs_Practice.py) — Databricks notebook source
- [D7_CICD_MiniProject_and_ExamPrep.py](./05_Databricks/Practice/D7_CICD_MiniProject_and_ExamPrep.py) — Databricks notebook source
- [D8_Practice_Notebook.py](./05_Databricks/Practice/D8_Practice_Notebook.py) — Databricks notebook source
- [D9_Structured_Streaming_Practice.py](./05_Databricks/Practice/D9_Structured_Streaming_Practice.py) — Databricks notebook source

### Apache Airflow

Eight-part Apache Airflow revision series covering foundations, components and architecture, installation/UI, DAGs, versioning, operators, XComs, parallelism and branching, scheduling, incremental loads, templating, special dates, assets and DAG orchestration.

**[📂 Open Apache Airflow folder](./06_Airflow/)**

- [Airflow_Notes_Part_1_of_8_Foundations.md](./06_Airflow/Airflow_Notes_Part_1_of_8_Foundations.md) — Apache Airflow Revision Notes — Part 1 of 8
- [Airflow_Notes_Part_2_of_8_Components_and_Architecture.md](./06_Airflow/Airflow_Notes_Part_2_of_8_Components_and_Architecture.md) — Apache Airflow Revision Notes — Part 2 of 8
- [Airflow_Notes_Part_3_of_8_Concepts_Installation_UI.md](./06_Airflow/Airflow_Notes_Part_3_of_8_Concepts_Installation_UI.md) — Apache Airflow Revision Notes — Part 3 of 8
- [Airflow_Notes_Part_4_of_8_First_DAG_Versioning_Operators.md](./06_Airflow/Airflow_Notes_Part_4_of_8_First_DAG_Versioning_Operators.md) — Apache Airflow Revision Notes — Part 4 of 8
- [Airflow_Notes_Part_5_of_8_XComs_Parallel_Branching.md](./06_Airflow/Airflow_Notes_Part_5_of_8_XComs_Parallel_Branching.md) — Apache Airflow Revision Notes — Part 5 of 8
- [Airflow_Notes_Part_6_of_8_Scheduling.md](./06_Airflow/Airflow_Notes_Part_6_of_8_Scheduling.md) — Apache Airflow Revision Notes — Part 6 of 8
- [Airflow_Notes_Part_7_of_8_Incremental_Load_Templating_Special_Dates.md](./06_Airflow/Airflow_Notes_Part_7_of_8_Incremental_Load_Templating_Special_Dates.md) — Apache Airflow Revision Notes — Part 7 of 8
- [Airflow_Notes_Part_8_of_8_Assets_and_DAG_Orchestration.md](./06_Airflow/Airflow_Notes_Part_8_of_8_Assets_and_DAG_Orchestration.md) — Apache Airflow Revision Notes — Part 8 of 8

### dbt

Five-part dbt series covering ELT concepts, setup, Databricks connectivity, project structure, Bronze models, configs and schemas, tests, seeds, analysis, ref(), Jinja, macros, Silver models, snapshots/SCD Type 2, dbt build and deployment.

**[📂 Open dbt folder](./07_DBT/)**

- [DBT_Notes_Part1_Intro_and_Setup.md](./07_DBT/DBT_Notes_Part1_Intro_and_Setup.md) — DBT Masterclass Notes: Part 1 of 5
- [DBT_Notes_Part2_Project_Setup_and_Bronze_Layer.md](./07_DBT/DBT_Notes_Part2_Project_Setup_and_Bronze_Layer.md) — DBT Masterclass Notes: Part 2 of 5
- [DBT_Notes_Part3_Tests_Seeds_Analysis.md](./07_DBT/DBT_Notes_Part3_Tests_Seeds_Analysis.md) — DBT Masterclass Notes: Part 3 of 5
- [DBT_Notes_Part4_Jinja_Macros_Silver_Layer.md](./07_DBT/DBT_Notes_Part4_Jinja_Macros_Silver_Layer.md) — DBT Masterclass Notes: Part 4 of 5
- [DBT_Notes_Part5_Snapshots_Build_Deployment_GitHub.md](./07_DBT/DBT_Notes_Part5_Snapshots_Build_Deployment_GitHub.md) — DBT Masterclass Notes: Part 5 of 5

### Delta Lake & Delta Live Tables

Four-part Delta Lake and Delta Live Tables series: lakehouse foundations, Delta transaction log, table creation, schema and constraints, time travel, maintenance, optimization, schema evolution, MERGE, Change Data Feed, streaming and DLT pipelines.

**[📂 Open Delta Lake & Delta Live Tables folder](./08_Delta_table/)**

- [Delta_Lake_and_DLT_Notes_Part1_Foundations_and_Setup.md](./08_Delta_table/Delta_Lake_and_DLT_Notes_Part1_Foundations_and_Setup.md) — Delta Lake & Delta Live Tables: Revision Notes
- [Delta_Lake_and_DLT_Notes_Part2_Tables_DeltaLog_TimeTravel.md](./08_Delta_table/Delta_Lake_and_DLT_Notes_Part2_Tables_DeltaLog_TimeTravel.md) — Delta Lake & Delta Live Tables: Revision Notes
- [Delta_Lake_and_DLT_Notes_Part3_Optimization_Schema_Merge_CDF_Streaming.md](./08_Delta_table/Delta_Lake_and_DLT_Notes_Part3_Optimization_Schema_Merge_CDF_Streaming.md) — Delta Lake & Delta Live Tables: Revision Notes
- [Delta_Lake_and_DLT_Notes_Part4_Delta_Live_Tables.md](./08_Delta_table/Delta_Lake_and_DLT_Notes_Part4_Delta_Live_Tables.md) — Delta Lake & Delta Live Tables: Revision Notes

### Spark Declarative Pipelines

Six-part Spark Declarative Pipelines / DLT series: declarative foundations, workspace and project setup, materialized views, views and streaming tables, append flows, Auto CDC, expectations, parameters, a Bronze/Silver/Gold sales warehouse capstone, operations and cheat sheet.

**[📂 Open Spark Declarative Pipelines folder](./09_Spark_Declarative_pipeline/)**

- [SDP_Notes_Part1_Foundations.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part1_Foundations.md) — Declarative Pipelines (SDP / DLT): Revision Notes
- [SDP_Notes_Part2_Workspace_and_Project_Structure.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part2_Workspace_and_Project_Structure.md) — Declarative Pipelines (SDP / DLT): Revision Notes
- [SDP_Notes_Part3_Datasets_Hands_On.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part3_Datasets_Hands_On.md) — Declarative Pipelines (SDP / DLT): Revision Notes
- [SDP_Notes_Part4_Flows_CDC_Expectations_Parameters.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part4_Flows_CDC_Expectations_Parameters.md) — Declarative Pipelines (SDP / DLT): Revision Notes
- [SDP_Notes_Part5_Capstone_Sales_Data_Warehouse.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part5_Capstone_Sales_Data_Warehouse.md) — Declarative Pipelines (SDP / DLT): Revision Notes
- [SDP_Notes_Part6_Operations_and_Final_Cheat_Sheet.md](./09_Spark_Declarative_pipeline/SDP_Notes_Part6_Operations_and_Final_Cheat_Sheet.md) — Declarative Pipelines (SDP / DLT): Revision Notes

### Lakeflow Jobs

Four-part Databricks Lakeflow Jobs series covering orchestration, DAGs, Jobs vs Pipelines, setup, task configuration and dependencies, conditional execution, For Each loops, dynamic values, task values, widgets, repair runs, SQL task values, ingestion scenarios, alerts, scheduling, triggers, parameters, compute and notifications.

**[📂 Open Lakeflow Jobs folder](./10_Lakeflow_Jobs/)**

- [Lakeflow_Jobs_Notes_Part1_of_4.md](./10_Lakeflow_Jobs/Lakeflow_Jobs_Notes_Part1_of_4.md) — Databricks Lakeflow Jobs – Revision Notes
- [Lakeflow_Jobs_Notes_Part2_of_4.md](./10_Lakeflow_Jobs/Lakeflow_Jobs_Notes_Part2_of_4.md) — Databricks Lakeflow Jobs – Revision Notes
- [Lakeflow_Jobs_Notes_Part3_of_4.md](./10_Lakeflow_Jobs/Lakeflow_Jobs_Notes_Part3_of_4.md) — Databricks Lakeflow Jobs – Revision Notes
- [Lakeflow_Jobs_Notes_Part4_of_4.md](./10_Lakeflow_Jobs/Lakeflow_Jobs_Notes_Part4_of_4.md) — Databricks Lakeflow Jobs – Revision Notes

### Spark Structured Streaming

Five-part PySpark Structured Streaming series: streaming foundations, bounded vs unbounded data, stateless/stateful processing, setup and JSON, batch-to-stream conversion, checkpoints, idempotency, triggers, archiving, output modes, foreachBatch, event time, windows and watermarking.

**[📂 Open Spark Structured Streaming folder](./11_Spark_Streaming/)**

- [PySpark_Streaming_Notes_Part_1_of_5.md](./11_Spark_Streaming/PySpark_Streaming_Notes_Part_1_of_5.md) — PySpark Structured Streaming — Revision Notes
- [PySpark_Streaming_Notes_Part_2_of_5.md](./11_Spark_Streaming/PySpark_Streaming_Notes_Part_2_of_5.md) — PySpark Structured Streaming — Revision Notes
- [PySpark_Streaming_Notes_Part_3_of_5.md](./11_Spark_Streaming/PySpark_Streaming_Notes_Part_3_of_5.md) — PySpark Structured Streaming — Revision Notes
- [PySpark_Streaming_Notes_Part_4_of_5.md](./11_Spark_Streaming/PySpark_Streaming_Notes_Part_4_of_5.md) — PySpark Structured Streaming — Revision Notes
- [PySpark_Streaming_Notes_Part_5_of_5.md](./11_Spark_Streaming/PySpark_Streaming_Notes_Part_5_of_5.md) — PySpark Structured Streaming — Revision Notes

### Unity Catalog

Unity Catalog concepts and governance, Azure workspace and metastore setup, credentials and external locations, and managed vs external storage/table behavior across storage levels.

**[📂 Open Unity Catalog folder](./12_Unity_Catalog/)**

- [Unity_Catalog_Notes_Part1_Concepts_and_Why.md](./12_Unity_Catalog/Unity_Catalog_Notes_Part1_Concepts_and_Why.md) — Unity Catalog Masterclass: Revision Notes
- [Unity_Catalog_Notes_Part2_Azure_Setup_Metastore_Credentials.md](./12_Unity_Catalog/Unity_Catalog_Notes_Part2_Azure_Setup_Metastore_Credentials.md) — Unity Catalog Masterclass: Revision Notes
- [Unity_Catalog_Notes_Part3_Storage_Levels_Managed_vs_External.md](./12_Unity_Catalog/Unity_Catalog_Notes_Part3_Storage_Levels_Managed_vs_External.md) — Unity Catalog Masterclass: Revision Notes

### Databricks Asset Bundles

Three-part Databricks Asset Bundles series covering concepts, CLI and authentication, CI/CD and DevOps, bundle initialization and structure, YAML configuration, deployment, presets, snapshots, production, Git folders, variables, pipeline overrides and GitHub workflows.

**[📂 Open Databricks Asset Bundles folder](./13_Asset_Bundles/)**

- [Databricks_Asset_Bundles_Notes_Part1.md](./13_Asset_Bundles/Databricks_Asset_Bundles_Notes_Part1.md) — Databricks Asset Bundles (DABs) – Revision Notes
- [Databricks_Asset_Bundles_Notes_Part2.md](./13_Asset_Bundles/Databricks_Asset_Bundles_Notes_Part2.md) — Databricks Asset Bundles (DABs) – Revision Notes
- [Databricks_Asset_Bundles_Notes_Part3.md](./13_Asset_Bundles/Databricks_Asset_Bundles_Notes_Part3.md) — Databricks Asset Bundles (DABs) – Revision Notes

### Data Architecture & Data Modeling

Five-part data architecture and modeling series: architecture foundations and maturity, architecture design and evolution, data marts/fabric/mesh/medallion, batch and streaming patterns including Lambda/Kappa, OLTP vs OLAP, Inmon/Kimball/hybrid approaches, dimensional modeling, facts/dimensions and star/snowflake schemas.

**[📂 Open Data Architecture & Data Modeling folder](./14_Data_Architecture/)**

- [Data Architecture and Modeling Notes Part 1.md](./14_Data_Architecture/Data%20Architecture%20and%20Modeling%20Notes%20Part%201.md) — Data Architecture and Data Modeling: Revision Notes
- [Data Architecture and Modeling Notes Part 2.md](./14_Data_Architecture/Data%20Architecture%20and%20Modeling%20Notes%20Part%202.md) — Data Architecture and Data Modeling: Revision Notes
- [Data Architecture and Modeling Notes Part 3.md](./14_Data_Architecture/Data%20Architecture%20and%20Modeling%20Notes%20Part%203.md) — Data Architecture and Modeling Notes: Part 3 of 5
- [Data Architecture and Modeling Notes Part 4.md](./14_Data_Architecture/Data%20Architecture%20and%20Modeling%20Notes%20Part%204.md) — Data Architecture and Modeling Notes: Part 4 of 5
- [Data Architecture and Modeling Notes Part 5.md](./14_Data_Architecture/Data%20Architecture%20and%20Modeling%20Notes%20Part%205.md) — Data Architecture and Modeling Notes: Part 5 of 5

## 🗺️ Suggested study sequence

This sequence groups the material into a practical progression while preserving the repository's actual topic boundaries:

1. **Query and program:** work through [SQL](./01_SQL/) and [Advanced Python](./02_Python/).
2. **Distributed data processing:** complete [PySpark basics](./03_Pyspark/Basic/) before the [intermediate guides](./03_Pyspark/Intermediate/) and their [practice notebooks](./03_Pyspark/Practice/).
3. **Cloud data integration:** study [ADF fundamentals](./04_ADF/Basic/) and then its [intermediate modules](./04_ADF/Intermediate/).
4. **Lakehouse engineering:** explore [Databricks notes and practice scripts](./05_Databricks/), then the focused [Delta Lake](./08_Delta_table/) and [Spark Declarative Pipelines](./09_Spark_Declarative_pipeline/) material.
5. **Orchestration and transformation:** study [Airflow](./06_Airflow/), [dbt](./07_DBT/) and [Lakeflow Jobs](./10_Lakeflow_Jobs/).
6. **Streaming and governance:** continue with [Structured Streaming](./11_Spark_Streaming/) and [Unity Catalog](./12_Unity_Catalog/).
7. **Deployment and design:** finish with [Asset Bundles](./13_Asset_Bundles/) and [Data Architecture & Modeling](./14_Data_Architecture/).

## 🧑‍💻 How to use this repository

- **Read in sequence:** parts labelled Part 1, Part 2, etc. are intended to be followed in order within that series.
- **Practice actively:** run the PySpark notebooks and Databricks practice scripts alongside the corresponding notes.
- **Revise by topic:** use the folder index above to jump directly to a concept during interview preparation or project work.
- **Keep your own progress:** mark completed modules in your preferred task tracker or fork the repository and maintain a personal checklist.
- **Validate platform-specific steps:** cloud interfaces and product features evolve; check current official documentation when reproducing setup instructions.

## 🤝 Contributing

Found an issue, broken link or opportunity to improve a note?

1. Open an issue describing the correction or missing detail.
2. Create a branch and make focused changes.
3. Keep filenames and the existing topic organization consistent.
4. Submit a pull request with a short explanation of the update.

## ⭐ Support

If this knowledge base helps your learning or interview preparation, consider giving the repository a **star** and sharing it with other aspiring data engineers.

---

<div align="center">

**Learn the fundamentals. Practice the implementation. Understand the architecture.**

</div>
