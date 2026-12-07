# End-to-End Retail Data Lakehouse on Azure Databricks (Medallion Architecture)

![Azure](https://img.shields.io/badge/Azure-ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-00ADD4)
![PySpark](https://img.shields.io/badge/PySpark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)

> **In one sentence:** I built an automated data pipeline in the cloud that takes raw, messy retail files (customers, orders, products) and turns them into clean, reliable tables that analysts and BI dashboards can query directly.

---

## TL;DR for Recruiters

| | |
|---|---|
| **Problem** | Retail data arrives as separate raw files, in new batches over time. It is not ready for reporting: there are no history tracking, no data quality checks and no single model to query. |
| **Solution** | A **Medallion Lakehouse** (Bronze → Silver → Gold) on **Azure Databricks**. Each layer improves the data a bit more. The result is a **Star Schema** (one fact table and two dimensions) ready for BI. |
| **What it shows** | Cloud data engineering end to end: incremental ingestion, data cleaning, dimensional modeling, slowly changing dimensions (SCD Type 1 & 2), data quality rules, governance and orchestration. |
| **Tech** | Azure Data Lake Storage Gen2 · Azure Databricks · PySpark · Spark SQL · Auto Loader · Delta Lake · Delta Live Tables (Lakeflow) · Unity Catalog · Databricks Workflows · Serverless compute |
| **Scale of sample data** | ~12,500 rows over 4 entities, delivered in **two batches** to prove that the pipeline handles new and changed records incrementally. |

---

## Business Context

A retail company wants to answer questions such as:

- Which customers and products bring in the most revenue each year?
- How did a product's price or category change over time, and what was it when an order was placed?
- Which email domains or regions do customers come from?

The raw data cannot answer these questions reliably. It is spread across files, contains technical columns and gets updated over time. This project builds the platform that makes the data **trustworthy, historical and easy to query**.

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["ADLS Gen2 · 00-source"]
        A1[orders/*.parquet]
        A2[customers/*.parquet]
        A3[products/*.parquet]
    end

    subgraph BRZ["🥉 Bronze · 01-bronze"]
        B[Auto Loader<br/>incremental ingestion<br/>schema tracking + checkpoints]
    end

    subgraph SLV["🥈 Silver · 02-silver"]
        S1[customers_silver]
        S2[orders_silver]
        S3[products_silver]
    end

    subgraph GLD["🥇 Gold · 03-gold (Star Schema)"]
        G1[DimCustomers<br/>SCD Type 1 · Delta MERGE]
        G2[DimProducts<br/>SCD Type 2 · DLT]
        G3[FactOrders<br/>Delta MERGE]
    end

    A1 & A2 & A3 --> B
    B --> S1 & S2 & S3
    S1 --> G1
    S3 --> G2
    S2 --> G3
    G1 --> G3
    G2 --> G3
    G3 --> BI[(BI / SQL Analytics)]
```

| Layer | Purpose | Storage | Unity Catalog schema |
|---|---|---|---|
| **Bronze** | Raw copy of the source. Loaded incrementally: only new files are processed. | `abfss://01-bronze@…` | `databricks_catalog.bronze` |
| **Silver** | Clean, typed and enriched business entities. | Delta · `abfss://02-silver@…` | `databricks_catalog.silver` |
| **Gold** | Business-ready Star Schema with surrogate keys and history. | Delta · `abfss://03-gold@…` | `databricks_catalog.gold` |

---

## Pipeline Walkthrough

### 0. Orchestration: Databricks Workflows

The whole pipeline runs as **one Databricks Job (DAG)** on **serverless compute**:

![Databricks Workflow DAG](docs/images/workflow_dag.png)

1. **`Parameters`** publishes the list of datasets to ingest (`orders`, `customers`, `products`) through `dbutils.jobs.taskValues`.
2. **`Bronze_Autoloader_iteration`** is a **For-Each task**: it runs the same parameterized Bronze notebook once for each dataset. Adding a new source only takes one more entry in the list. No new code is needed.
3. Three **Silver** tasks run in parallel, one per entity.
4. **Gold** dimensions are built: `gold-customers` (notebook) and `gold-products` (DLT pipeline).
5. **`FactOrders`** runs last, because it depends on both dimensions.

### 1. Bronze: Incremental ingestion with Auto Loader

[`notebooks/01_bronze/Bronze-Layer.py`](notebooks/01_bronze/Bronze-Layer.py)

- **Spark Structured Streaming + Auto Loader (`cloudFiles`)** detects and loads only the **new** files in the source container, and stores them in an append-only **Delta** table.
- **Checkpoints and schema location** make each run **idempotent**: if you run it twice, nothing is loaded twice.
- `trigger(availableNow=True)` runs streaming as a **cost-efficient batch job**: it processes what is new and then stops.
- **Validated widgets** check the parameters (`file_name`, `container_source`, …) and fail fast on bad input.
- Unexpected columns go to `_rescued_data` instead of breaking the pipeline.

### 2. Silver: Cleaning and enrichment

[`notebooks/02_silver/`](notebooks/02_silver/)

| Notebook | Transformations |
|---|---|
| `silver_customers` | Removes technical columns, extracts the **email domain**, builds `full_name`, profiles customers by domain. |
| `silver_orders` | Casts `order_date` to timestamp and derives `year`. An analysis step uses **window functions** (`rank`, `dense_rank`, `row_number`), wrapped in a reusable **class (OOP)**, to find the top orders per year. |
| `silver_products` | Creates **Unity Catalog functions (UDFs)** in **SQL** (`discount_func`) and **Python** (`upper_func`) and uses them to compute `discounted_price`. |
| `silver_regions` | Cleans the small regions reference table (full reload). |

Customers, orders and products are processed **incrementally**: each run streams only the new Bronze records and **appends** them to a Delta table registered in Unity Catalog. Every record gets a `processed_at` timestamp, which Gold uses to pick the latest version of a record and to order SCD Type 2 changes. Append-only tables can also be read as streams by the DLT pipeline.

### 3. Gold: Star Schema

[`notebooks/03_gold/`](notebooks/03_gold/)

**`DimCustomers`: SCD Type 1 (overwrite changes)** · [`gold_customers.py`](notebooks/03_gold/gold_customers.py)
- Takes the latest version of each customer and splits the records into **new** and **existing** ones by comparing them with the current dimension.
- Existing customers **keep their surrogate key** and original `create_date`. New customers get consecutive keys that continue after the current maximum.
- Upserts with **`DeltaTable.merge()`** on `customer_id`, and only updates rows whose attributes actually changed (refreshing `update_date`).
- An `init_load_flag` parameter switches between a full rebuild and incremental runs.

**`DimProducts`: SCD Type 2 (keep full history) with Delta Live Tables** · [`gold_products.py`](notebooks/03_gold/gold_products.py)

![DLT pipeline](docs/images/dlt_pipeline.png)

- **Declarative pipeline** (Lakeflow / DLT): staging streaming table → view → target streaming table.
- **Data quality expectations** (`@dlt.expect_all_or_drop`): rows without `product_id` or `product_name` are dropped and the pipeline UI tracks them.
- **`dlt.apply_changes(... stored_as_scd_type=2)`** keeps every version of a product with validity columns (`__START_AT` / `__END_AT`). Versions are ordered by `processed_at`, and re-ingesting an unchanged product does not create a new version.

**`FactOrders`** · [`gold_orders.py`](notebooks/03_gold/gold_orders.py)
- Joins orders to both dimensions and replaces natural keys with **dimension keys**. For the SCD2 product dimension, it joins only the **current version** (`__END_AT IS NULL`), so facts are never duplicated by product history.
- Uses an **idempotent Delta MERGE** on `order_id`: rerunning the job does not create duplicate facts.

### Data Model

```mermaid
erDiagram
    DimCustomers ||--o{ FactOrders : places
    DimProducts  ||--o{ FactOrders : "is ordered in"

    DimCustomers {
        bigint DimCustomersKey PK
        string customer_id
        string email
        string domains
        string full_name
        string city
        string state
        timestamp create_date
        timestamp update_date
    }
    DimProducts {
        string product_id PK
        string product_name
        string category
        string brand
        double price
        double discounted_price
        timestamp processed_at
        timestamp __START_AT
        timestamp __END_AT
    }
    FactOrders {
        string order_id
        bigint DimCustomersKey FK
        string DimProductKey FK
        timestamp order_date
        int year
        int quantity
        double total_amount
    }
```

### Governance: Unity Catalog

<img src="docs/images/unity_catalog.png" alt="Unity Catalog structure" width="260" align="right"/>

All tables and functions are registered under one catalog, `databricks_catalog`, with one **schema per layer**. This gives:

- A single place to find and **control access** to every dataset.
- Clear separation between raw, cleaned and business-ready data.
- Lineage from source files to the final fact table.
- Reusable **SQL/Python functions** registered as governed objects.

<br clear="right"/>

---

## Incremental Loading Demo

The sample data in [`data/source/`](data/source/) comes in **three batches** to simulate a real daily feed:

| Entity | Batch 1 (`*_first`) | Batch 2 (`*_second`): new records | Batch 3 (`*_third`): changed records |
|---|---:|---:|---:|
| Customers | 1,990 rows | 10 rows | 3 rows (new email and city) |
| Orders | 9,990 rows | 10 rows | – |
| Products | 490 rows | 10 rows | 3 rows (price +15%) |
| Regions | 4 rows (reference data) | – | – |

**How to test it:**
1. Upload batch 1 and run the job with `init_load_flag = 1`.
2. Upload batch 2 and run it with `init_load_flag = 0`. Auto Loader picks up **only the new files**, and new customers, products and orders are added.
3. Upload batch 3 and run it again. Customers `C00001`–`C00003` are **overwritten in place** in `DimCustomers` (SCD 1, same key). Products `P0001`–`P0003` get a **second version** in `DimProducts` (SCD 2), and the old price is kept in history.

---

## Engineering Highlights

- **Metadata-driven ingestion:** one Bronze notebook handles every source, driven by job parameters and a For-Each loop.
- **Incremental and idempotent by design:** Auto Loader checkpoints, Delta MERGE and DLT `apply_changes`.
- **Both SCD patterns:** Type 1 built by hand with PySpark + MERGE, and Type 2 built declaratively with DLT. Each approach has its own trade-offs.
- **Built-in data quality:** DLT expectations drop invalid records, and the drop counts show in the pipeline UI.
- **Cost awareness:** serverless compute, `availableNow` streaming triggers and short interactive session timeouts keep DBU spend low.
- **Portability:** the full workspace is exported as a `.dbc` archive. It can be imported into **Databricks Free Edition** and run on Unity Catalog managed tables at no cost.

---

## Repository Structure

```text
.
├── README.md
├── notebooks/                      # Databricks notebooks (source format, .py)
│   ├── 00_orchestration/
│   │   └── parameters.py           # Publishes the dataset list for the For-Each task
│   ├── 01_bronze/
│   │   └── Bronze-Layer.py         # Parameterized Auto Loader ingestion
│   ├── 02_silver/
│   │   ├── silver_customers.py
│   │   ├── silver_orders.py
│   │   ├── silver_products.py      # Includes Unity Catalog SQL/Python UDFs
│   │   └── silver_regions.py
│   └── 03_gold/
│       ├── gold_customers.py       # DimCustomers: SCD Type 1 (Delta MERGE)
│       ├── gold_products.py        # DimProducts: SCD Type 2 (Delta Live Tables)
│       └── gold_orders.py          # FactOrders (Delta MERGE)
├── data/
│   └── source/                     # Sample raw files, laid out like the ADLS landing zone
│       ├── customers/  
│       ├── orders/     
│       ├── products/   
│       └── regions/
├── docs/
│   └── images/                     # Workflow DAG, DLT pipeline, Unity Catalog screenshots
└── backup/
    └── databricks_e2e_project.dbc  # Workspace export of the first version (notebooks/ holds the latest code)
```

---

## How to Reproduce

### Option A: Databricks Free Edition (no cost)

1. Create a free account at [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Import the notebooks: **Workspace → Import** the `.py` files from `notebooks/` (or connect this repo with **Git folders**). The `.dbc` archive holds the first version only.
3. Create a catalog with the `bronze`, `silver` and `gold` schemas, and a **Volume** for the source files.
4. Upload the files from `data/source/` into the Volume, keeping the folders per entity.
5. Replace the `abfss://…` paths with your Volume paths (for example `/Volumes/<catalog>/<schema>/<volume>/…`) or switch to managed tables.
6. Create the DLT pipeline from `gold_products.py`, then create the Job as shown in the DAG above.

### Option B: Azure Databricks

1. Create an **ADLS Gen2** storage account with the containers `00-source`, `01-bronze`, `02-silver` and `03-gold`.
2. Set up a **Unity Catalog** storage credential and external locations for the containers.
3. Update `STORAGE_ACCOUNT` in the notebooks, upload `data/source/` to `00-source`, then build the Job and DLT pipeline as above.

---

## What I Learned

- When to choose **imperative** pipelines (PySpark + MERGE: full control) and when to choose **declarative** ones (DLT: built-in quality, lineage and SCD handling).
- How **checkpoints and MERGE semantics** make pipelines safe to rerun.
- How to design **surrogate keys** and **slowly changing dimensions** for a Star Schema.
- How to keep cloud costs under control with serverless compute and run-once streaming triggers.
