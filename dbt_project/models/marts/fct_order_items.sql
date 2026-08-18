WITH order_items AS (
    SELECT * FROM {{ ref('stg_order_items') }}
)
SELECT
    MD5(CONCAT(i.order_id, '_', CAST(i.order_item_id AS CHAR))) AS order_item_key,
    i.order_item_id,
    i.order_id,
    MD5(i.order_id) AS order_key,
    MD5(i.product_id) AS product_key,
    MD5(i.seller_id) AS seller_key,
    i.shipping_limit_date,
    i.price,
    i.freight_value,
    (i.price + i.freight_value) AS total_item_revenue
FROM order_items i
