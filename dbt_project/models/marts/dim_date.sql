{{ config(
    pre_hook="SET SESSION cte_max_recursion_depth = 10000;"
) }}

WITH RECURSIVE date_series AS (
    SELECT CAST('2016-01-01' AS DATE) AS full_date
    UNION ALL
    SELECT DATE_ADD(full_date, INTERVAL 1 DAY)
    FROM date_series
    WHERE full_date < '2019-12-31'
)
SELECT
    CAST(DATE_FORMAT(full_date, '%Y%m%d') AS SIGNED) AS date_id,
    full_date,
    YEAR(full_date) AS year,
    QUARTER(full_date) AS quarter,
    MONTH(full_date) AS month,
    MONTHNAME(full_date) AS month_name,
    WEEKOFYEAR(full_date) AS week_of_year,
    DAYOFWEEK(full_date) AS day_of_week,
    DAYNAME(full_date) AS day_name,
    CASE WHEN DAYOFWEEK(full_date) IN (1, 7) THEN 1 ELSE 0 END AS is_weekend
FROM date_series
