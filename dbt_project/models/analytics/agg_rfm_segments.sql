WITH orders AS (
    SELECT * FROM {{ ref('fct_orders') }}
),
items AS (
    SELECT * FROM {{ ref('fct_order_items') }}
),
max_date_cte AS (
    SELECT MAX(order_purchase_timestamp) AS max_dataset_date FROM orders
),
customer_rfm_base AS (
    SELECT
        o.customer_unique_id,
        MIN(o.customer_id) AS customer_id,
        DATEDIFF(m.max_dataset_date, MAX(o.order_purchase_timestamp)) AS recency_days,
        COUNT(DISTINCT o.order_id) AS frequency,
        COALESCE(SUM(i.total_item_revenue), 0) AS monetary
    FROM orders o
    LEFT JOIN items i ON o.order_key = i.order_key
    CROSS JOIN max_date_cte m
    WHERE o.order_purchase_timestamp IS NOT NULL
    GROUP BY o.customer_unique_id, m.max_dataset_date
),
rfm_scores AS (
    SELECT
        customer_unique_id,
        customer_id,
        recency_days,
        frequency,
        monetary,
        NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
        NTILE(5) OVER (ORDER BY frequency ASC) AS f_score,
        NTILE(5) OVER (ORDER BY monetary ASC) AS m_score
    FROM customer_rfm_base
),
rfm_concatenated AS (
    SELECT
        customer_id,
        customer_unique_id,
        recency_days,
        frequency,
        monetary,
        r_score,
        f_score,
        m_score,
        CONCAT(CAST(r_score AS CHAR), CAST(f_score AS CHAR), CAST(m_score AS CHAR)) AS rfm_score
    FROM rfm_scores
)
SELECT
    customer_id,
    customer_unique_id,
    recency_days,
    frequency,
    monetary,
    r_score,
    f_score,
    m_score,
    rfm_score,
    CASE
        WHEN rfm_score IN ('555', '554', '545', '544', '455', '454', '445') THEN 'Champions'
        WHEN r_score >= 4 AND f_score >= 3 THEN 'Loyal Customers'
        WHEN r_score >= 3 AND f_score >= 1 AND m_score >= 3 THEN 'Potential Loyalists'
        WHEN r_score >= 4 AND f_score <= 2 THEN 'Recent Customers'
        WHEN r_score <= 2 AND f_score >= 3 THEN 'At Risk'
        WHEN r_score <= 2 AND f_score <= 2 AND m_score >= 3 THEN 'Cant Lose Them'
        WHEN r_score <= 2 AND f_score <= 2 AND m_score <= 2 THEN 'Lost'
        ELSE 'Needs Attention'
    END AS rfm_segment
FROM rfm_concatenated
