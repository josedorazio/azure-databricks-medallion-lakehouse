# End-to-End Retail Data Lakehouse on Azure Databricks (Medallion Architecture)

## Project Goal
The objective of this project is to design and operationalize a scalable, production-grade **Data Lakehouse** that transforms raw, fragmented retail data (customers, orders, products, and regions) into an analytics-ready **Star Schema** for Business Intelligence and reporting.

Originally architected and validated on **Azure Databricks** with **Azure Data Lake Storage Gen2 (ADLS)** and **Unity Catalog**, the project is structured for portability—allowing seamless migration to **Databricks Free Edition** (using Unity Catalog managed tables and `.dbc` workspace archives) for zero-cost continuous development and reproducibility.

---

## Architecture & Data Flow

```text
Azure Data Lake Storage Gen2 (Raw Source Files)
       │
       ▼  [Spark Structured Streaming / Auto Loader]
┌──────────────────────────────────────────────────────────┐
│  BRONZE LAYER (databricks_catalog.bronze)                │
│  • Parameterized incremental ingestion                   │
│  • Raw data preservation with rescued data handling      │
└──────────────────────────┬───────────────────────────────┘
                           │
                           ▼  [PySpark Transformations]
┌──────────────────────────────────────────────────────────┐
│  SILVER LAYER (databricks_catalog.silver)                │
│  • Schema enforcement, deduplication & null handling     │
│  • Standardized business entities & custom UDFs          │
└──────┬───────────────────┼───────────────────┬───────────┘
       │                   │                   │
       ▼                   ▼                   ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│DimCustomers │     │ DimProducts │     │ FactOrders  │
│ (SCD Type 1)│     │ (SCD Type 2)│     │(Star Schema)│
│ Delta MERGE │     │ DLT Pipeline│     │ Delta MERGE │
└─────────────┘     └─────────────┘     └─────────────┘
  GOLD LAYER (databricks_catalog.gold) — BI-Ready Star Schema

```

---

## Key Engineering Highlights

* **Medallion Architecture & Governance:** Organized data across `bronze`, `silver`, and `gold` schemas under **Unity Catalog** (`databricks_catalog`), enforcing clean separation between raw ingestion, cleansed entities, and business-level dimensional models.
* **Hybrid Batch & Declarative Streaming:**
* **Auto Loader & PySpark:** Handled parameterized ingestion into Bronze and modular cleansing/transformation notebooks in Silver.
* **Delta Live Tables (DLT / Lakeflow):** Built a declarative streaming pipeline for `DimProducts` incorporating automated data quality expectations (`@dlt.expect_all_or_drop`) and **Slowly Changing Dimension (SCD) Type 2** history tracking (`dlt.apply_changes`).


* **Incremental Upserts & Star Schema Modeling:** Implemented idempotent `DeltaTable.merge()` pipelines for `DimCustomers` (SCD Type 1) and `FactOrders`, mapping natural keys to surrogate keys (`DimCustomersKey`, `DimProductKey`).
* **End-to-End Orchestration & Cost Optimization:** Orchestrated dependencies as an automated DAG using **Databricks Workflows (Jobs & Pipelines)** on **Serverless Compute**, tuned interactive session timeouts to control DBU spend, and packaged the workspace for portability to **Databricks Free Edition**.

---

## Tech Stack

* **Platform & Compute:** Azure Databricks (Serverless Compute)
* **Storage & Governance:** Azure Data Lake Storage Gen2 (ADLS), Delta Lake, Unity Catalog
* **Languages & Frameworks:** PySpark, Spark SQL, Spark Structured Streaming (Auto Loader), Delta Live Tables (DLT)
* **Orchestration:** Databricks Workflows (Jobs & Declarative Pipelines)

---

## Repository Structure

```text
TBD
```
