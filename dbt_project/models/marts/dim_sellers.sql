WITH sellers AS (
    SELECT * FROM {{ ref('stg_sellers') }}
),
geolocation AS (
    SELECT * FROM {{ ref('dim_geolocation') }}
)
SELECT
    MD5(s.seller_id) AS seller_key,
    s.seller_id,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    g.geolocation_lat AS seller_lat,
    g.geolocation_lng AS seller_lng
FROM sellers s
LEFT JOIN geolocation g
    ON s.seller_zip_code_prefix = g.geolocation_zip_code_prefix
