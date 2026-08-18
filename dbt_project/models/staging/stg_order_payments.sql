WITH raw_order_payments AS (
    SELECT * FROM {{ source('olist_raw', 'order_payments') }}
)
SELECT
    TRIM(order_id) AS order_id,
    CAST(payment_sequential AS SIGNED) AS payment_sequential,
    TRIM(payment_type) AS payment_type,
    CAST(payment_installments AS SIGNED) AS payment_installments,
    CAST(payment_value AS DECIMAL(10, 2)) AS payment_value,
    _loaded_at
FROM raw_order_payments
