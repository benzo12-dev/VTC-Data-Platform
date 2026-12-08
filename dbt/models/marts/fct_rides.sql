WITH payments AS (
 SELECT ride_id, COUNT(*) AS payment_attempts, COUNTIF(status = 'CAPTURED') AS captured_payments,
 SUM(IF(status = 'CAPTURED', amount, 0)) AS captured_amount
 FROM {{ ref('stg_payments') }} GROUP BY ride_id
)
SELECT r.*, DATE(r.requested_at,'America/Toronto') AS date_key,
 EXTRACT(HOUR FROM DATETIME(r.requested_at,'America/Toronto')) AS hour_key,
 TIMESTAMP_DIFF(r.completed_at,r.started_at,SECOND) AS ride_duration_seconds,
 TIMESTAMP_DIFF(r.started_at,r.requested_at,SECOND) AS wait_seconds,
 COALESCE(p.payment_attempts,0) AS payment_attempts,
 COALESCE(p.captured_payments,0) AS captured_payments,
 COALESCE(p.captured_amount,0) AS captured_amount,
 t.gps_points, t.total_distance_km AS gps_distance_km, t.average_speed_kmh, t.max_speed_kmh, t.visited_zones
FROM {{ ref('stg_rides') }} r
LEFT JOIN payments p USING (ride_id)
LEFT JOIN {{ ref('stg_ride_trajectories') }} t ON r.ride_id=t.ride_id
