WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
customers AS (
    SELECT * FROM {{ ref('dim_customers') }}
),
dates AS (
    SELECT * FROM {{ ref('dim_date') }}
)
SELECT
    MD5(o.order_id) AS order_key,
    o.order_id,
    c.customer_key,
    c.customer_id,
    c.customer_unique_id,
    c.customer_state,
    d.date_id AS order_date_key,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    DATEDIFF(o.order_delivered_customer_date, o.order_purchase_timestamp) AS days_to_deliver,
    CASE 
        WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL THEN 1 
        ELSE 0 
    END AS is_delivered,
    CASE 
        WHEN o.order_delivered_customer_date IS NOT NULL 
         AND o.order_delivered_customer_date > o.order_estimated_delivery_date THEN 1 
        ELSE 0 
    END AS is_late
FROM orders o
LEFT JOIN customers c
    ON o.customer_id = c.customer_id
LEFT JOIN dates d
    ON DATE(o.order_purchase_timestamp) = d.full_date
