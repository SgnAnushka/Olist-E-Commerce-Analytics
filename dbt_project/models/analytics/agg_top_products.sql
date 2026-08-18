WITH items AS (
    SELECT * FROM {{ ref('fct_order_items') }}
),
products AS (
    SELECT * FROM {{ ref('dim_products') }}
),
reviews AS (
    SELECT * FROM {{ ref('stg_order_reviews') }}
)
SELECT
    p.product_id,
    p.product_category_name_english,
    COUNT(i.order_item_key) AS total_units_sold,
    SUM(i.total_item_revenue) AS total_revenue,
    SUM(i.price) AS total_product_price,
    ROUND(AVG(r.review_score), 2) AS avg_review_score,
    ROUND(AVG(i.freight_value), 2) AS avg_freight_value,
    COUNT(DISTINCT i.seller_key) AS seller_count
FROM items i
JOIN products p ON i.product_key = p.product_key
LEFT JOIN reviews r ON i.order_id = r.order_id
GROUP BY
    p.product_id,
    p.product_category_name_english
ORDER BY
    total_revenue DESC
