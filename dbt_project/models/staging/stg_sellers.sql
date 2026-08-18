WITH raw_sellers AS (
    SELECT * FROM {{ source('olist_raw', 'sellers') }}
)
SELECT
    TRIM(seller_id) AS seller_id,
    CAST(seller_zip_code_prefix AS SIGNED) AS seller_zip_code_prefix,
    TRIM(seller_city) AS seller_city,
    TRIM(seller_state) AS seller_state,
    _loaded_at
FROM raw_sellers
