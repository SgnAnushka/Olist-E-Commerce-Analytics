WITH raw_order_reviews AS (
    SELECT * FROM {{ source('olist_raw', 'order_reviews') }}
)
SELECT
    TRIM(review_id) AS review_id,
    TRIM(order_id) AS order_id,
    CAST(review_score AS SIGNED) AS review_score,
    COALESCE(TRIM(review_comment_title), '') AS review_comment_title,
    COALESCE(TRIM(review_comment_message), '') AS review_comment_message,
    STR_TO_DATE(NULLIF(TRIM(review_creation_date), ''), '%Y-%m-%d %H:%i:%s') AS review_creation_date,
    STR_TO_DATE(NULLIF(TRIM(review_answer_timestamp), ''), '%Y-%m-%d %H:%i:%s') AS review_answer_timestamp,
    _loaded_at
FROM raw_order_reviews
