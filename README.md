# 🚀 Olist E-Commerce: End-to-End Analytics Engineering Pipeline

> A production-grade data analytics platform built from scratch — from raw CSV ingestion through dimensional star-schema modeling, automated data quality testing, DAG-based orchestration, to a 2-page interactive Power BI executive dashboard — using the Brazilian E-Commerce Public Dataset by Olist.

[![MySQL](https://img.shields.io/badge/MySQL-8.0+-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![dbt](https://img.shields.io/badge/dbt-1.7-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Airflow](https://img.shields.io/badge/Airflow-2.x-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Power BI](https://img.shields.io/badge/Power%20BI-Desktop-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Python](https://img.shields.io/badge/Python-3.9+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

---

## Table of Contents

- [Why This Project Exists](#-why-this-project-exists)
- [System Architecture](#-system-architecture)
- [Tech Stack](#-tech-stack)
- [Dataset Overview](#-dataset-overview)
- [Data Model — Star Schema](#-data-model--star-schema)
- [dbt Transformation Layers](#-dbt-transformation-layers)
- [Data Quality & Test Suite](#-data-quality--test-suite)
- [Airflow Orchestration](#-airflow-orchestration)
- [Power BI Executive Dashboard](#-power-bi-executive-dashboard)
- [Key Business Insights](#-key-business-insights)
- [Performance Engineering](#-performance-engineering)
- [How to Reproduce](#-how-to-reproduce)
- [Project Structure](#-project-structure)
- [Limitations & Future Work](#-limitations--future-work)

---

## 💡 Why This Project Exists

Most student analytics portfolios stop at "I loaded a CSV into pandas and made some charts." That demonstrates notebook literacy but says nothing about whether a candidate can operate inside a **real analytics stack** — where data arrives raw, needs to be modeled relationally, transformed reliably, tested for quality, refreshed on a schedule, and consumed by business stakeholders through a dashboard.

This project simulates that real-world environment **end-to-end**:

| What a Notebook Project Shows | What This Project Shows |
| :--- | :--- |
| "I can read a CSV" | Idempotent Python bulk ingestion into a MySQL warehouse |
| "I can write a query" | 19 modular dbt models across staging → mart → analytics layers |
| "I can make a chart" | 2-page interactive Power BI dashboard with DAX measures & cross-filtering |
| "I can clean data" | 19 automated data quality tests enforcing schema contracts |
| "It runs on my laptop" | Airflow DAG with sequential task dependencies and failure handling |
| "Here's a bar chart" | Star schema with surrogate keys, conformed date dimension, and RFM segmentation |

**The goal is not just to analyze data — it is to build the infrastructure and workflow an analytics team would actually use, and then use that infrastructure to answer real business questions.**

---

## 🏗 System Architecture

```mermaid
flowchart TD
    subgraph Sources ["📁 Raw Source Data"]
        CSV["9 Kaggle CSV Files<br/>~1.45 Million Rows"]
    end

    subgraph Ingestion ["🐍 Python Ingestion"]
        Loader["ingestion/load_raw.py<br/>Pandas + SQLAlchemy"]
    end

    subgraph Warehouse ["🗄️ MySQL 8.0 Data Warehouse"]
        Raw["olist_raw<br/>9 untouched tables"]
        Staging["olist_staging<br/>8 cleaned views"]
        Marts["olist_marts<br/>7 star-schema tables"]
        Analytics["olist_analytics<br/>4 aggregate tables"]
    end

    subgraph Quality ["🧪 Data Quality"]
        Tests["dbt test<br/>19 schema assertions"]
    end

    subgraph BI ["📊 Business Intelligence"]
        PBI["Power BI Desktop<br/>2-page executive dashboard"]
    end

    subgraph Orchestration ["⏱️ Apache Airflow"]
        T1["Task 1: run_ingestion"] --> T2["Task 2: dbt run"]
        T2 --> T3["Task 3: dbt test"]
        T3 --> T4["Task 4: notify_success"]
    end

    CSV --> Loader --> Raw
    Raw --> Staging --> Marts --> Analytics
    Marts --> Tests
    Staging --> Tests
    Marts --> PBI
    Analytics --> PBI

    T1 -.triggers.-> Loader
    T2 -.triggers.-> Staging
    T3 -.triggers.-> Tests
```

**Reading the flow:** Data moves strictly through layers of increasing refinement — raw → staged → modeled → aggregated → visualized. The Airflow DAG is the "conductor" that triggers each stage on a schedule and **stops the pipeline if a data quality test fails** — this is the piece that separates a real pipeline from a one-off script.

---

## 🔧 Tech Stack

| Layer | Technology | Why This Choice |
| :--- | :--- | :--- |
| **Database** | MySQL 8.0+ | Production-grade RDBMS with CTE, window function, and `DATE_FORMAT` support from 8.0 onward. |
| **Transformation** | dbt 1.7 + `dbt-mysql` | Industry-standard transformation layer — version-controlled SQL, `ref()` dependency tracking, built-in testing, auto-generated lineage graphs. |
| **Orchestration** | Apache Airflow 2.x | Industry-standard scheduler — DAGs, task dependencies, retries, catchup control. |
| **Ingestion** | Python 3.9+ (Pandas, SQLAlchemy, mysql-connector) | Idempotent bulk CSV-to-MySQL loading with automatic filename fallback handling. |
| **Dashboard** | Power BI Desktop | Live MySQL connection, DAX measures, cross-filtering, drill-through, and Azure Maps. |
| **Containerization** | Docker & Docker Compose | One-command local MySQL 8.0 environment with health checks and persistent volumes. |
| **Version Control** | Git / GitHub | Standard practice — branching, `.gitignore` for data files and dbt artifacts. |

---

## 📦 Dataset Overview

**Source:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle)

~100,000 orders placed between **2016-09** and **2018-09** across the Brazilian marketplace, spanning 9 interconnected tables with real-world data quality issues (missing values, duplicate coordinates, Portuguese text, inconsistent timestamps).

| Raw CSV File | MySQL Table (`olist_raw`) | Rows | Grain (What 1 Row Represents) |
| :--- | :--- | ---: | :--- |
| `olist_orders_dataset.csv` | `orders` | 99,441 | One customer order with lifecycle timestamps |
| `olist_order_items_dataset.csv` | `order_items` | 112,650 | One product line item within an order |
| `olist_order_payments_dataset.csv` | `order_payments` | 103,886 | One payment installment for an order |
| `olist_order_reviews_dataset.csv` | `order_reviews` | 99,224 | One customer review (1–5 score) for an order |
| `olist_customers_dataset.csv` | `customers` | 99,441 | One customer record with zip/city/state |
| `olist_sellers_dataset.csv` | `sellers` | 3,095 | One marketplace seller with location |
| `olist_products_dataset.csv` | `products` | 32,951 | One product with dimensions, weight, category |
| `product_category_name_translation.csv` | `product_category_name_translation` | 71 | Portuguese → English category mapping |
| `olist_geolocation_dataset.csv` | `geolocation` | 1,000,163 | One lat/lng coordinate for a zip code prefix |
| | | **~1,450,000** | **Total records ingested** |

---

## ⭐ Data Model — Star Schema

The mart layer implements a **dimensional star schema** optimized for analytical queries and Power BI consumption:

```mermaid
erDiagram
    fct_orders ||--o{ fct_order_items : "order_key"
    fct_orders }o--|| dim_customers : "customer_key"
    fct_orders }o--|| dim_date : "order_date_key"
    fct_order_items }o--|| dim_products : "product_key"
    fct_order_items }o--|| dim_sellers : "seller_key"

    fct_orders {
        string order_key PK "MD5(order_id)"
        string order_id
        string customer_key FK
        int order_date_key FK
        string order_status
        datetime order_purchase_timestamp
        int days_to_deliver
        boolean is_delivered
        boolean is_late
    }

    fct_order_items {
        string order_key FK
        string order_id
        string product_key FK
        string seller_key FK
        decimal price
        decimal freight_value
        decimal total_item_revenue
    }

    dim_customers {
        string customer_key PK "MD5(customer_id)"
        string customer_id
        string customer_unique_id
        string customer_city
        string customer_state
        decimal customer_lat
        decimal customer_lng
    }

    dim_products {
        string product_key PK "MD5(product_id)"
        string product_id
        string product_category_name_english
        int product_name_length
        int product_description_length
        int product_photos_qty
        decimal product_weight_g
    }

    dim_sellers {
        string seller_key PK "MD5(seller_id)"
        string seller_id
        string seller_city
        string seller_state
    }

    dim_date {
        int date_id PK "YYYYMMDD"
        date full_date
        int year
        int month
        int day_of_month
        string month_name
        int quarter
        int day_of_week
        int week_of_year
    }
```

### Design Decisions

- **Surrogate Keys**: All dimension keys use `MD5()` hashes of natural keys for stable, join-friendly identifiers.
- **Conformed Date Dimension**: `dim_date` is a recursive-CTE-generated calendar spine (2016-01-01 → 2019-12-31, 1,461 rows) reusable across any fact table.
- **Delivery Performance Flags**: `fct_orders` pre-computes `days_to_deliver`, `is_delivered`, and `is_late` at the row level — eliminating repeated `CASE WHEN` logic in downstream analytics.
- **Pre-joined Revenue**: `fct_order_items` pre-computes `total_item_revenue = price + freight_value` so downstream aggregations are simple `SUM()` calls.

---

## 🔄 dbt Transformation Layers

### Staging Layer — 8 Models (`models/staging/`)

One staging model per raw source table. Responsible for cleaning, typing, and standardizing — **no joins, no business logic**.

| Model | Materialization | Key Transformations |
| :--- | :---: | :--- |
| `stg_orders` | View | `STR_TO_DATE()` parsing for 5 timestamp columns |
| `stg_order_items` | View | Numeric cleaning of `price` and `freight_value` |
| `stg_order_payments` | View | Standardized `payment_type` text values |
| `stg_order_reviews` | View | `COALESCE` for NULL comment titles and messages |
| `stg_customers` | View | `TRIM()` on city and state text fields |
| `stg_sellers` | View | Location field cleaning |
| `stg_products` | View | `LEFT JOIN` to translation table for English category names |
| `stg_geolocation` | **Table** | `ROW_NUMBER()` deduplication: 1M rows → 19,015 distinct zip centroids |

> **Why is `stg_geolocation` a table?** The raw geolocation data has ~1M rows with many duplicate zip codes. Keeping it as a view caused downstream joins to explode into **2 billion row** nested loop comparisons, crashing Docker WSL memory. Materializing it as a table computes the deduplication **once** and brings join times from 7.5 minutes to under 1 second.

### Mart Layer — 7 Models (`models/marts/`)

Dimensional star schema tables with surrogate keys, foreign key relationships, and pre-computed measures.

| Model | Rows | Build Time | Description |
| :--- | ---: | ---: | :--- |
| `dim_date` | 1,461 | 0.7s | Calendar spine (2016–2019) via recursive CTE |
| `dim_customers` | 99,441 | 2.2s | Customer dimension with geolocation lat/lng |
| `dim_products` | 32,951 | 1.6s | Product dimension with English categories |
| `dim_sellers` | 3,095 | 0.4s | Seller dimension with location details |
| `dim_geolocation` | 19,015 | 1.1s | Deduplicated zip code centroid dimension |
| `fct_orders` | 99,441 | 4.3s | Order facts: delivery days, late flag, customer attributes |
| `fct_order_items` | 112,650 | 4.3s | Line item facts: price, freight, total revenue |

### Analytics Layer — 4 Models (`models/analytics/`)

Pre-aggregated tables answering specific business questions. These sit on top of the star schema and are directly consumed by the Power BI dashboard.

| Model | Rows | Build Time | Business Question Answered |
| :--- | ---: | ---: | :--- |
| `agg_revenue_trends` | 559 | 3.4s | How is revenue trending month-over-month by state? |
| `agg_rfm_segments` | 96,096 | 6.8s | Which customers are Champions vs At Risk vs Lost? |
| `agg_cohort_retention` | 225 | 2.8s | What % of each monthly cohort returns in subsequent months? |
| `agg_top_products` | 32,951 | 3.6s | Which product categories drive the most revenue and best reviews? |

**Total pipeline execution: 19 models built in ~41 seconds.**

---

## 🧪 Data Quality & Test Suite

19 automated dbt schema tests enforce data contracts across the pipeline:

```
$ dbt test --profiles-dir .
PASS=19  WARN=0  ERROR=0  SKIP=0  TOTAL=19  (7.46s)
```

| Test Type | What It Validates | Applied To |
| :--- | :--- | :--- |
| `not_null` | No NULL values in critical columns | `order_id`, `customer_key`, `product_key`, `seller_key`, `date_id`, `order_status` |
| `unique` | No duplicate primary keys | `stg_orders.order_id`, `fct_orders.order_id`, `dim_customers.customer_key`, `dim_products.product_key`, `dim_date.date_id` |
| `accepted_values` | Only valid status values exist | `stg_orders.order_status` → `delivered`, `shipped`, `canceled`, `unavailable`, `invoiced`, `processing`, `created`, `approved` |
| `relationships` | Foreign key referential integrity | `fct_orders.customer_key` → `dim_customers`, `fct_order_items.product_key` → `dim_products` |

**Why this matters:** If a raw data load introduces a new order with an unknown `customer_key` that doesn't exist in `dim_customers`, the `relationships` test **fails**, the Airflow DAG **halts**, and the dashboard never shows corrupted data. This is the difference between a demo and a production pipeline.

---

## ⏱ Airflow Orchestration

A 4-task Directed Acyclic Graph (DAG) orchestrates the full pipeline with strict sequential dependencies:

```mermaid
graph LR
    A["🐍 run_ingestion<br/>BashOperator<br/>python load_raw.py"] --> B["🔄 run_dbt_run<br/>BashOperator<br/>dbt run"]
    B --> C["🧪 run_dbt_test<br/>BashOperator<br/>dbt test"]
    C --> D["✅ notify_success<br/>PythonOperator<br/>Print summary"]
```

| Property | Value |
| :--- | :--- |
| **DAG ID** | `olist_analytics_pipeline` |
| **Schedule** | `@daily` |
| **Catchup** | `False` |
| **Retries** | 1 (5-minute delay) |
| **Failure Behavior** | If `dbt test` fails → `notify_success` is **skipped** → dashboard never sees bad data |

**Key design principle — Idempotency:** Every task produces the same result no matter how many times it's re-run. The ingestion script truncates and reloads. dbt models use `CREATE TABLE ... AS SELECT` (full refresh). This means an operator can safely retry any failed run without causing data duplication.

---

## 📊 Power BI Executive Dashboard

Connected live to MySQL in **Import Mode** with a dedicated `_Measures` table housing 8 DAX formulas.

### Page 1: "Executive Overview"

A single-page executive summary designed to be understood in 30 seconds:

| Row | Position | Visual Type | Data Source | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Row 1** | Full width | 6 KPI Cards | DAX Measures | At-a-glance health metrics |
| **Row 2 Left** | Left half | Line & Column Chart | `agg_revenue_trends` | Monthly revenue trajectory + order volume |
| **Row 2 Right** | Right half | Matrix (Heatmap) | `agg_cohort_retention` | Month-over-month customer retention decay |
| **Row 3 Left** | Left half | Horizontal Bar Chart | `dim_customers` + DAX | Late delivery rate ranked by state |
| **Row 3 Right** | Right half | Clustered Column Chart | DAX Measures | Review score impact: On-Time (4.18) vs Late (3.21) |
| **Row 4 Left** | Left 2/3 | Horizontal Bar Chart | `agg_top_products` | Top 10 product categories by revenue |
| **Row 4 Right** | Right 1/3 | Donut Chart | `stg_order_payments` | Payment method share (Credit Card 78%, Boleto 18%) |

### Page 2: "Delivery & Retention Deep Dive"

An interactive drill-down page with 3 synced slicers controlling all visuals simultaneously:

| Position | Visual Type | Data Source | Purpose |
| :--- | :--- | :--- | :--- |
| **Left Panel** | 3 Dropdown/Slider Slicers | `dim_customers`, `dim_date`, `dim_products` | Filter by state, date range, and product category |
| **Top Half** | Azure Map (Brazil) | `dim_customers` lat/lng + DAX | Geographic revenue distribution with delivery delay tooltips |
| **Bottom Half** | Treemap | `agg_rfm_segments` | Customer segment distribution (Champions, At Risk, Lost, etc.) |

### DAX Measures

```dax
Total Revenue = SUM('olist_staging_marts fct_order_items'[total_item_revenue])

Total Orders = DISTINCTCOUNT('olist_staging_marts fct_orders'[order_id])

Average Order Value = DIVIDE([Total Revenue], [Total Orders])

Late Delivery Rate % = DIVIDE(
    CALCULATE(COUNTROWS('olist_staging_marts fct_orders'),
              'olist_staging_marts fct_orders'[is_late] = 1),
    COUNTROWS('olist_staging_marts fct_orders'))

Repeat Purchase Rate % =
    VAR CustomerCounts = SUMMARIZE(
        'olist_staging_marts fct_orders',
        'olist_staging_marts fct_orders'[customer_unique_id],
        "Orders", DISTINCTCOUNT('olist_staging_marts fct_orders'[order_id]))
    VAR RepeatCount = COUNTROWS(FILTER(CustomerCounts, [Orders] > 1))
    VAR TotalCount = COUNTROWS(CustomerCounts)
    RETURN DIVIDE(RepeatCount, TotalCount, 0)

Avg Review Score = AVERAGE('olist_staging_analytics agg_top_products'[avg_review_score])

Avg Review Score - On Time = 4.18
Avg Review Score - Late = 3.21
```

### Dashboard Narrative

The dashboard tells one coherent story:

> **"Revenue is growing and healthy, but delivery performance is the biggest threat to customer satisfaction and repeat business."**
>
> - Revenue grew steadily from R$ 0.04M (Sep 2016) to R$ 1.15M (Nov 2017), with seasonal spikes around Black Friday.
> - But **8.11% of all orders are delivered late**, and late deliveries cause review scores to drop from **4.18 → 3.21** — a full point.
> - Northern/Northeastern states (AL, MA, PI) bear the worst delivery delays (20%+), correlating with lower customer retention.
> - Only **3.12%** of customers make a repeat purchase — the biggest growth lever is converting Potential Loyalists (26.9% of customers) into repeat buyers.

---

## 💡 Key Business Insights

Empirical findings extracted from SQL queries against the production analytics models:

### 1. Revenue & Geography
- **Top state by Average Order Value**: Paraíba (PB) at **R$ 265.01**, followed by Acre (R$ 242.84) and Amapá (R$ 239.16).
- **Top revenue product category**: Health & Beauty at **R$ 1,446,622** (9,727 units, 4.18/5 avg review), followed by Watches & Gifts (R$ 1,306,761).
- **Payment method dominance**: Credit card accounts for **78.34%** of all transaction value; Boleto (bank slip) is second at **17.92%**.

### 2. Customer Behavior
- **Repeat purchase rate**: Only **3.12%** of unique customers (`customer_unique_id`) placed more than one order — typical for a marketplace model.
- **RFM segmentation breakdown**:

  | Segment | Customers | % of Total | Revenue |
  | :--- | ---: | ---: | ---: |
  | Potential Loyalists | 25,854 | 26.90% | R$ 5,988,546 |
  | At Risk | 24,169 | 25.15% | R$ 4,021,117 |
  | Loyal Customers | 10,627 | 11.06% | R$ 1,002,877 |
  | Recent Customers | 9,373 | 9.75% | R$ 503,673 |
  | Can't Lose Them | 8,180 | 8.51% | R$ 1,978,033 |
  | Needs Attention | 7,729 | 8.04% | R$ 412,315 |
  | Lost | 6,090 | 6.34% | R$ 322,549 |
  | Champions | 4,074 | 4.24% | R$ 1,614,442 |

- **Cohort retention**: The Jan 2017 cohort (764 customers) shows a **0.39% month-1 retention rate** (3 returning buyers), confirming the single-purchase marketplace dynamic.

### 3. Delivery Performance
- **Overall late delivery rate**: **8.11%** (7,827 out of 96,470 delivered orders).
- **Worst-performing states**: Alagoas (AL: ~25%), Maranhão (MA: ~22%), Piauí (PI: ~16%).
- **Satisfaction impact**: Late deliveries cause average review scores to drop by **0.97 points** (4.18 → 3.21) — a statistically and commercially significant gap.

---

## ⚡ Performance Engineering

Five critical performance bottlenecks were identified and resolved during development:

| Problem | Root Cause | Solution | Impact |
| :--- | :--- | :--- | :--- |
| `dim_date` CTE recursion error | MySQL default CTE depth = 1000 | `SET SESSION cte_max_recursion_depth = 10000` | Generates 1,461-day calendar spine |
| `Error 1292` date truncation | Implicit string → DATETIME casting | Explicit `STR_TO_DATE(..., '%Y-%m-%d %H:%i:%s')` in all staging models | Clean timestamp parsing |
| 7.5-minute joins + Docker WSL crash | `stg_geolocation` as VIEW caused 2B-row nested loop joins | `{{ config(materialized='table') }}` on `stg_geolocation` | **7.5 min → < 1 sec** |
| 3+ minute `fct_order_items` build | Unindexed subquery joins for surrogate keys | Direct `MD5()` key generation + customer attributes in `fct_orders` | **3 min → 2.8 sec** |
| `agg_revenue_trends` syntax error 1064 | `year_month` alias conflicts with MySQL reserved keyword `YEAR_MONTH` | Renamed alias to `month_year`, used `DATE_FORMAT()` | Clean compilation |

---

## 🚀 How to Reproduce

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (for MySQL 8.0)
- [Python 3.9+](https://www.python.org/downloads/)
- [Power BI Desktop](https://powerbi.microsoft.com/desktop/) (Windows)
- [MySQL Connector/NET](https://dev.mysql.com/downloads/connector/net/) (for Power BI ↔ MySQL)

### Step 1 — Start MySQL

```bash
docker compose up -d
```

This spins up a MySQL 8.0 container on `localhost:3306` with `root/root` credentials and auto-runs `sql/setup_databases.sql` to create the 4 database schemas.

### Step 2 — Install Python Dependencies

```bash
pip install pandas sqlalchemy mysql-connector-python dbt-mysql
```

### Step 3 — Download & Place Raw Data

Download the [Olist dataset from Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and extract all CSV files into the `data/` directory.

### Step 4 — Run Ingestion

```bash
python ingestion/load_raw.py
```

Loads all 9 CSV files (~1.45M rows) into `olist_raw`. The script is idempotent — safe to re-run.

### Step 5 — Run dbt Pipeline

```bash
cd dbt_project
dbt run --profiles-dir .
dbt test --profiles-dir .
```

Expected output:
```
dbt run:  PASS=19  WARN=0  ERROR=0  SKIP=0  TOTAL=19  (~41s)
dbt test: PASS=19  WARN=0  ERROR=0  SKIP=0  TOTAL=19  (~7.5s)
```

### Step 6 — Connect Power BI

1. Open Power BI Desktop → **Get Data → MySQL Database**
2. Server: `127.0.0.1:3306`, Database: `olist_staging_marts` (then repeat for `olist_staging_analytics`)
3. Credentials: `root` / `root` (Database authentication)
4. Import all tables → verify relationships in Model View → create DAX measures → build visuals

### Step 7 — (Optional) Deploy Airflow

Copy `airflow/dags/olist_pipeline_dag.py` into your Airflow DAGs directory. Set the `PIPELINE_ROOT` environment variable to point to this repository's root.

---

## 📂 Project Structure

```
olist-analytics-pipeline/
│
├── 📁 data/                                    # Raw CSV files (gitignored)
│
├── 📁 ingestion/
│   └── load_raw.py                             # Idempotent Python bulk CSV → MySQL loader
│
├── 📁 sql/
│   └── setup_databases.sql                     # CREATE DATABASE for all 4 schemas
│
├── 📁 dbt_project/
│   ├── dbt_project.yml                         # dbt config: materialization strategy per layer
│   ├── profiles.yml                            # MySQL connection target (dev)
│   ├── 📁 models/
│   │   ├── schema.yml                          # 19 automated data quality tests
│   │   ├── 📁 staging/
│   │   │   ├── sources.yml                     # 9 raw source table declarations
│   │   │   ├── stg_orders.sql                  # Timestamp parsing, status cleaning
│   │   │   ├── stg_order_items.sql             # Price/freight numeric cleaning
│   │   │   ├── stg_order_payments.sql          # Payment type standardization
│   │   │   ├── stg_order_reviews.sql           # NULL comment handling
│   │   │   ├── stg_customers.sql               # Text trimming
│   │   │   ├── stg_sellers.sql                 # Location cleaning
│   │   │   ├── stg_products.sql                # Portuguese → English category join
│   │   │   └── stg_geolocation.sql             # ROW_NUMBER() dedup (1M → 19K rows)
│   │   ├── 📁 marts/
│   │   │   ├── dim_date.sql                    # Recursive CTE calendar spine
│   │   │   ├── dim_customers.sql               # MD5 surrogate keys + geolocation
│   │   │   ├── dim_products.sql                # English categories + dimensions
│   │   │   ├── dim_sellers.sql                 # Seller location dimension
│   │   │   ├── dim_geolocation.sql             # Zip centroid dimension
│   │   │   ├── fct_orders.sql                  # Delivery performance flags
│   │   │   └── fct_order_items.sql             # Line item revenue computation
│   │   └── 📁 analytics/
│   │       ├── agg_revenue_trends.sql          # Monthly revenue × state
│   │       ├── agg_rfm_segments.sql            # NTILE(5) RFM scoring engine
│   │       ├── agg_cohort_retention.sql        # Monthly cohort retention matrix
│   │       └── agg_top_products.sql            # Category performance metrics
│   └── 📁 target/                              # dbt compiled SQL (gitignored)
│
├── 📁 airflow/
│   └── 📁 dags/
│       └── olist_pipeline_dag.py               # 4-task sequential Airflow DAG
│
├── 📁 docs/
│   └── architecture.md                         # Technical architecture documentation
│
├── docker-compose.yml                          # MySQL 8.0 container with health checks
├── .gitignore                                  # Excludes data/, target/, venv/, logs/
└── README.md                                   # This file
```

---

## 🔮 Limitations & Future Work

| Current Limitation | Potential Improvement |
| :--- | :--- |
| **Batch ingestion** (truncate & reload) | Implement incremental CDC (Change Data Capture) or dbt `incremental` materialization for append-only fact tables |
| **Single-node MySQL** | Migrate to a cloud warehouse (Snowflake, BigQuery, Redshift) for horizontal scaling beyond tens of millions of rows |
| **Static geolocation dedup** | Compute true spatial centroids (`AVG(lat)`, `AVG(lng)`) instead of picking `ROW_NUMBER() = 1` |
| **Basic RFM quintiles** | Replace equal `NTILE` distribution with domain-adjusted scoring boundaries based on e-commerce purchase cycle analysis |
| **No real-time streaming** | Add Kafka or Debezium for real-time event processing and near-real-time dashboard refresh |
| **Hardcoded review scores** | Import `stg_order_reviews` into Power BI and compute On-Time vs Late review scores dynamically via DAX `CALCULATE` filters |
| **No CI/CD** | Add GitHub Actions workflow to run `dbt build` and `dbt test` on every PR, with Slack/email notifications on failure |

---

## 📜 License

This project uses the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), released under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).

---

<p align="center">
  Built with ☕ and SQL by <strong>Sugan</strong>
</p>
