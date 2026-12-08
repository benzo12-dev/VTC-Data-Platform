WITH bounds AS (SELECT MIN(DATE(requested_at, 'America/Toronto')) AS first_day, MAX(DATE(requested_at, 'America/Toronto')) AS last_day FROM {{ ref('stg_rides') }})
SELECT day AS date_key, EXTRACT(YEAR FROM day) AS year, EXTRACT(MONTH FROM day) AS month, EXTRACT(DAY FROM day) AS day_of_month, EXTRACT(DAYOFWEEK FROM day) AS day_of_week, EXTRACT(DAYOFWEEK FROM day) IN (1,7) AS is_weekend
FROM bounds, UNNEST(GENERATE_DATE_ARRAY(first_day,last_day)) AS day
