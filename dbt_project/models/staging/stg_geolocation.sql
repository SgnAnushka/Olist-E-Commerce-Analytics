{{ config(materialized='table') }}

WITH raw_geolocation AS (
    SELECT * FROM {{ source('olist_raw', 'geolocation') }}
),
deduped AS (
    SELECT
        CAST(geolocation_zip_code_prefix AS SIGNED) AS geolocation_zip_code_prefix,
        CAST(geolocation_lat AS DECIMAL(10, 6)) AS geolocation_lat,
        CAST(geolocation_lng AS DECIMAL(10, 6)) AS geolocation_lng,
        TRIM(geolocation_city) AS geolocation_city,
        TRIM(geolocation_state) AS geolocation_state,
        _loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY geolocation_zip_code_prefix 
            ORDER BY geolocation_zip_code_prefix
        ) AS rn
    FROM raw_geolocation
)
SELECT
    geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    geolocation_city,
    geolocation_state,
    _loaded_at
FROM deduped
WHERE rn = 1
