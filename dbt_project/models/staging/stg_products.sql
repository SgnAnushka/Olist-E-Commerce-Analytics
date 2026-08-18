WITH raw_products AS (
    SELECT * FROM {{ source('olist_raw', 'products') }}
),
raw_translation AS (
    SELECT * FROM {{ source('olist_raw', 'product_category_name_translation') }}
)
SELECT
    TRIM(p.product_id) AS product_id,
    COALESCE(TRIM(p.product_category_name), 'unknown') AS product_category_name,
    COALESCE(TRIM(t.product_category_name_english), TRIM(p.product_category_name), 'unknown') AS product_category_name_english,
    CAST(p.product_name_lenght AS SIGNED) AS product_name_length,
    CAST(p.product_description_lenght AS SIGNED) AS product_description_length,
    CAST(p.product_photos_qty AS SIGNED) AS product_photos_qty,
    CAST(p.product_weight_g AS SIGNED) AS product_weight_g,
    CAST(p.product_length_cm AS SIGNED) AS product_length_cm,
    CAST(p.product_height_cm AS SIGNED) AS product_height_cm,
    CAST(p.product_width_cm AS SIGNED) AS product_width_cm,
    p._loaded_at
FROM raw_products p
LEFT JOIN raw_translation t
    ON TRIM(p.product_category_name) = TRIM(t.product_category_name)
