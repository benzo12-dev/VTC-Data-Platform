{{ config(materialized='table') }}
WITH rides AS (
 SELECT date_key, COUNT(*) AS total_rides, COUNTIF(status='COMPLETED') AS completed_rides,
 COUNTIF(status='CANCELLED') AS cancelled_rides,
 SUM(captured_amount) AS captured_revenue,
 SUM(IF(status='COMPLETED',driver_earnings,0)) AS driver_earnings,
 SUM(IF(status='COMPLETED',ride_duration_seconds,0)) AS total_duration_seconds,
 COUNTIF(status='COMPLETED' AND ride_duration_seconds IS NOT NULL) AS duration_count,
 SUM(IF(status='COMPLETED',distance_km,0)) AS total_distance_km,
 COUNTIF(status='COMPLETED' AND distance_km IS NOT NULL) AS distance_count,
 SUM(payment_attempts) AS payment_attempts, SUM(captured_payments) AS captured_payments,
 COUNTIF(captured_payments > 0) AS paid_rides
 FROM {{ ref('fct_rides') }} GROUP BY date_key
), gps AS (
 SELECT DATE(event_time,'America/Toronto') AS date_key, COUNT(*) AS gps_points, COUNTIF(is_anomaly) AS gps_anomalies
 FROM (SELECT event_time,FALSE AS is_anomaly FROM {{ ref('stg_gps_cleaned') }} UNION ALL SELECT event_time,TRUE FROM {{ ref('stg_gps_anomalies') }})
 GROUP BY date_key
)
SELECT d.date_key, COALESCE(r.total_rides,0) AS total_rides, COALESCE(r.completed_rides,0) AS completed_rides,
 COALESCE(r.cancelled_rides,0) AS cancelled_rides, COALESCE(r.captured_revenue,0) AS captured_revenue,
 COALESCE(r.driver_earnings,0) AS driver_earnings, r.total_duration_seconds,r.duration_count,r.total_distance_km,r.distance_count,
 COALESCE(r.payment_attempts,0) AS payment_attempts, COALESCE(r.captured_payments,0) AS captured_payments, COALESCE(r.paid_rides,0) AS paid_rides,
 SAFE_DIVIDE(r.cancelled_rides,r.total_rides) AS cancellation_rate,
 SAFE_DIVIDE(r.total_duration_seconds,r.duration_count)/60 AS avg_duration_minutes,
 SAFE_DIVIDE(r.total_distance_km,r.distance_count) AS avg_distance_km,
 SAFE_DIVIDE(r.captured_revenue,r.paid_rides) AS avg_paid_fare,
 SAFE_DIVIDE(r.captured_payments,r.payment_attempts) AS payment_success_rate,
 COALESCE(g.gps_points,0) AS gps_points, COALESCE(g.gps_anomalies,0) AS gps_anomalies,
 SAFE_DIVIDE(g.gps_anomalies,g.gps_points) AS gps_anomaly_rate
FROM {{ ref('dim_date') }} d LEFT JOIN rides r USING(date_key) LEFT JOIN gps g USING(date_key)
