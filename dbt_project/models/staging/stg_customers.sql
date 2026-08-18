WITH raw_customers AS (
    SELECT * FROM {{ source('olist_raw', 'customers') }}
)
SELECT
    TRIM(customer_id) AS customer_id,
    TRIM(customer_unique_id) AS customer_unique_id,
    CAST(customer_zip_code_prefix AS SIGNED) AS customer_zip_code_prefix,
    TRIM(customer_city) AS customer_city,
    TRIM(customer_state) AS customer_state,
    _loaded_at
FROM raw_customers
