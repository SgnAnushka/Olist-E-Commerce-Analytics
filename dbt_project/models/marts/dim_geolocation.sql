WITH geolocation AS (
    SELECT * FROM {{ ref('stg_geolocation') }}
)
SELECT
    MD5(CAST(geolocation_zip_code_prefix AS CHAR)) AS geolocation_key,
    geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    geolocation_city,
    geolocation_state
FROM geolocation
