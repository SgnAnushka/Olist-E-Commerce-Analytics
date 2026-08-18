WITH orders AS (
    SELECT * FROM {{ ref('fct_orders') }}
),
customer_first_order AS (
    SELECT
        customer_unique_id,
        MIN(order_purchase_timestamp) AS first_order_timestamp,
        DATE_FORMAT(MIN(order_purchase_timestamp), '%Y-%m') AS cohort_month
    FROM orders
    WHERE order_purchase_timestamp IS NOT NULL
    GROUP BY customer_unique_id
),
customer_orders AS (
    SELECT
        o.customer_unique_id,
        f.cohort_month,
        f.first_order_timestamp,
        o.order_purchase_timestamp,
        DATE_FORMAT(o.order_purchase_timestamp, '%Y-%m') AS order_month,
        (YEAR(o.order_purchase_timestamp) - YEAR(f.first_order_timestamp)) * 12 + 
        (MONTH(o.order_purchase_timestamp) - MONTH(f.first_order_timestamp)) AS period_number
    FROM orders o
    JOIN customer_first_order f ON o.customer_unique_id = f.customer_unique_id
    WHERE o.order_purchase_timestamp IS NOT NULL
),
cohort_sizes AS (
    SELECT
        cohort_month,
        COUNT(DISTINCT customer_unique_id) AS cohort_size
    FROM customer_first_order
    GROUP BY cohort_month
),
retention_counts AS (
    SELECT
        co.cohort_month,
        co.period_number,
        COUNT(DISTINCT co.customer_unique_id) AS retained_customers
    FROM customer_orders co
    GROUP BY co.cohort_month, co.period_number
)
SELECT
    r.cohort_month,
    r.period_number,
    cs.cohort_size,
    r.retained_customers,
    ROUND(CAST(r.retained_customers AS DECIMAL(10,4)) / CAST(cs.cohort_size AS DECIMAL(10,4)), 4) AS retention_rate
FROM retention_counts r
JOIN cohort_sizes cs ON r.cohort_month = cs.cohort_month
ORDER BY r.cohort_month ASC, r.period_number ASC
