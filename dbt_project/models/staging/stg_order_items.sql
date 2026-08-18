WITH raw_order_items AS (
    SELECT * FROM {{ source('olist_raw', 'order_items') }}
)
SELECT
    TRIM(order_id) AS order_id,
    CAST(order_item_id AS SIGNED) AS order_item_id,
    TRIM(product_id) AS product_id,
    TRIM(seller_id) AS seller_id,
    STR_TO_DATE(NULLIF(TRIM(shipping_limit_date), ''), '%Y-%m-%d %H:%i:%s') AS shipping_limit_date,
    CAST(price AS DECIMAL(10, 2)) AS price,
    CAST(freight_value AS DECIMAL(10, 2)) AS freight_value,
    _loaded_at
FROM raw_order_items
