SELECT ride_id, customer_id, driver_id, vehicle_id, pickup_zone_id, dropoff_zone_id, status, requested_at, accepted_at, started_at, completed_at, cancelled_at, distance_km, fare_amount, driver_earnings, currency, cancellation_reason, updated_at
FROM {{ source('vtc_raw', 'rides') }}
