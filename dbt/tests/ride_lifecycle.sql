SELECT ride_id FROM {{ ref('fct_rides') }}
WHERE (status='COMPLETED' AND (driver_id IS NULL OR started_at IS NULL OR completed_at IS NULL OR accepted_at IS NULL OR accepted_at < requested_at OR started_at < accepted_at OR completed_at < started_at OR fare_amount IS NULL OR fare_amount < 0))
OR (status='CANCELLED' AND (cancelled_at IS NULL OR cancelled_at < requested_at))
