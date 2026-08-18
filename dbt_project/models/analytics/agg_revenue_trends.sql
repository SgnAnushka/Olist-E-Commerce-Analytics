WITH orders AS (
    SELECT * FROM {{ ref('fct_orders') }}
),
items AS (
    SELECT * FROM {{ ref('fct_order_items') }}
)
SELECT
    YEAR(o.order_purchase_timestamp) AS order_year,
    MONTH(o.order_purchase_timestamp) AS order_month,
    DATE_FORMAT(o.order_purchase_timestamp, '%Y-%m') AS month_year,
    o.customer_state,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(i.total_item_revenue) AS total_revenue,
    SUM(i.price) AS total_item_price,
    SUM(i.freight_value) AS total_freight,
    ROUND(SUM(i.total_item_revenue) / NULLIF(COUNT(DISTINCT o.order_id), 0), 2) AS avg_order_value
FROM orders o
JOIN items i
    ON o.order_key = i.order_key
WHERE o.order_purchase_timestamp IS NOT NULL
GROUP BY
    YEAR(o.order_purchase_timestamp),
    MONTH(o.order_purchase_timestamp),
    DATE_FORMAT(o.order_purchase_timestamp, '%Y-%m'),
    o.customer_state
ORDER BY
    order_year ASC,
    order_month ASC,
    customer_state ASC
