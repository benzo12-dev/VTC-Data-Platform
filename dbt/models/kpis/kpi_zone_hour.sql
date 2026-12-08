{{ config(materialized='table') }}
SELECT r.date_key,r.hour_key,r.pickup_zone_id,z.zone_name,z.city,h.time_band,
 COUNT(*) AS total_rides, COUNTIF(r.status='COMPLETED') AS completed_rides,
 COUNTIF(r.status='CANCELLED') AS cancelled_rides,SUM(r.captured_amount) AS captured_revenue
FROM {{ ref('fct_rides') }} r LEFT JOIN {{ ref('dim_zones') }} z ON r.pickup_zone_id=z.zone_id
LEFT JOIN {{ ref('dim_time') }} h USING(hour_key)
GROUP BY 1,2,3,4,5,6
