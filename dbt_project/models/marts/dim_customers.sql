WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
geolocation AS (
    SELECT * FROM {{ ref('dim_geolocation') }}
)
SELECT
    MD5(c.customer_id) AS customer_key,
    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    g.geolocation_lat AS customer_lat,
    g.geolocation_lng AS customer_lng
FROM customers c
LEFT JOIN geolocation g
    ON c.customer_zip_code_prefix = g.geolocation_zip_code_prefix
