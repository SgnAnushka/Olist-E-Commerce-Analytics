# Pipeline Architecture & Technical Documentation

This document describes the end-to-end architecture of the **Olist Brazilian E-Commerce Analytics Pipeline**.

## Pipeline Architecture Diagram

```mermaid
flowchart TD
    subgraph Data_Sources ["Raw CSV Files (data/)"]
        CSV1["olist_orders_dataset.csv"]
        CSV2["olist_order_items_dataset.csv"]
        CSV3["olist_order_payments_dataset.csv"]
        CSV4["olist_order_reviews_dataset.csv"]
        CSV5["olist_customers_dataset.csv"]
        CSV6["olist_sellers_dataset.csv"]
        CSV7["olist_products_dataset.csv"]
        CSV8["translation.csv"]
        CSV9["olist_geolocation_dataset.csv"]
    end

    subgraph Ingestion ["Ingestion Layer (Python / SQLAlchemy)"]
        LoadScript["ingestion/load_raw.py"]
    end

    subgraph Raw_DB ["MySQL 8.0: olist_raw"]
        R1["raw.orders"]
        R2["raw.order_items"]
        R3["raw.order_payments"]
        R4["raw.order_reviews"]
        R5["raw.customers"]
        R6["raw.sellers"]
        R7["raw.products"]
        R8["raw.translation"]
        R9["raw.geolocation"]
    end

    subgraph Staging_Layer ["dbt Staging Layer (Views: olist_staging)"]
        S1["stg_orders"]
        S2["stg_order_items"]
        S3["stg_order_payments"]
        S4["stg_order_reviews"]
        S5["stg_customers"]
        S6["stg_sellers"]
        S7["stg_products"]
        S8["stg_geolocation (Deduplicated)"]
    end

    subgraph Mart_Layer ["dbt Mart Layer (Tables: olist_marts)"]
        D1["dim_date (Spine)"]
        D2["dim_customers"]
        D3["dim_products"]
        D4["dim_sellers"]
        D5["dim_geolocation"]
        F1["fct_orders"]
        F2["fct_order_items"]
    end

    subgraph Analytics_Layer ["dbt Analytics Layer (Tables: olist_analytics)"]
        A1["agg_revenue_trends"]
        A2["agg_rfm_segments"]
        A3["agg_cohort_retention"]
        A4["agg_top_products"]
    end

    subgraph Validation ["Data Quality & Validation"]
        Tests["dbt test (schema.yml)"]
    end

    subgraph Orchestration ["Apache Airflow"]
        DAG["olist_analytics_pipeline DAG"]
    end

    %% Data Flow Dependencies
    CSV1 & CSV2 & CSV3 & CSV4 & CSV5 & CSV6 & CSV7 & CSV8 & CSV9 --> LoadScript
    LoadScript --> R1 & R2 & R3 & R4 & R5 & R6 & R7 & R8 & R9
    
    R1 --> S1
    R2 --> S2
    R3 --> S3
    R4 --> S4
    R5 --> S5
    R6 --> S6
    R7 & R8 --> S7
    R9 --> S8

    S1 & S5 & D1 --> F1
    S2 & F1 & S7 & S6 --> F2
    S5 & S8 --> D2
    S7 --> D3
    S6 & S8 --> D4
    S8 --> D5

    F1 & F2 & D2 --> A1
    F1 & F2 & D2 --> A2
    F1 & D2 --> A3
    F2 & D3 & S4 --> A4

    F1 & F2 & D2 & D3 & D1 & S1 --> Tests

    DAG --> LoadScript
    DAG --> Staging_Layer
    DAG --> Mart_Layer
    DAG --> Analytics_Layer
    DAG --> Tests
```

## Layer Breakdown

### 1. Raw Ingestion Layer
- **Engine**: Python (`load_raw.py`) + Pandas + SQLAlchemy (`mysql-connector-python`).
- **Target Schema**: `olist_raw`.
- **Behavior**: Idempotent truncate-and-reload pattern (`if_exists='replace'`).
- **Metadata**: Appends `_loaded_at` DATETIME column to track insertion time.

### 2. Staging Layer (`olist_staging`)
- **Materialization**: `view`
- **Purpose**: Clean types, trim whitespace, normalize field names, apply defaults via `COALESCE`, cast timestamp strings to `DATETIME`.
- **Special Operations**:
  - `stg_geolocation`: Deduplicates zip code prefixes using `ROW_NUMBER() OVER (PARTITION BY geolocation_zip_code_prefix ORDER BY geolocation_zip_code_prefix)`.
  - `stg_products`: Joins raw products table with category translation table to map Portuguese category names to English.

### 3. Marts Layer (`olist_marts`)
- **Materialization**: `table`
- **Design Pattern**: Dimensional Star Schema.
- **Tables**:
  - `dim_date`: Recursive date spine table (2016 to 2019) with integer key `YYYYMMDD`.
  - `dim_customers`: Unique customers with surrogate key `MD5(customer_id)` and lat/lng coordinates.
  - `dim_products`: Unique products with surrogate key `MD5(product_id)` and dimension metadata.
  - `dim_sellers`: Unique sellers with surrogate key `MD5(seller_id)` and lat/lng coordinates.
  - `dim_geolocation`: Unique geolocation zip code prefix dimension.
  - `fct_orders`: Grain per order. Measures delivery days, delivery flags, and delivery late flags.
  - `fct_order_items`: Grain per order line item. Calculates total item revenue (`price + freight_value`).

### 4. Analytics Layer (`olist_analytics`)
- **Materialization**: `table`
- **Models**:
  - `agg_revenue_trends`: Monthly revenue, order count, AOV, and freight aggregated by customer state.
  - `agg_rfm_segments`: Customer RFM scoring (Recency, Frequency, Monetary) using `NTILE(5)` window functions and segment classification.
  - `agg_cohort_retention`: Customer monthly cohort creation and retention tracking across subsequent periods.
  - `agg_top_products`: Product and category performance metrics including unit sales, revenue, average review scores, and seller counts.

### 5. Data Quality & Orchestration
- **dbt Testing**: Validates primary key uniqueness, non-nullability, accepted status values, and foreign key relationships.
- **Airflow DAG**: `olist_analytics_pipeline` executes daily with strict sequential dependency (`run_ingestion` >> `run_dbt_run` >> `run_dbt_test` >> `notify_success`).
