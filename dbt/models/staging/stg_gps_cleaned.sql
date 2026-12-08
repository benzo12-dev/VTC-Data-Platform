SELECT event_id, event_time, ride_id
FROM {{ source('vtc_processed', 'gps_cleaned') }}
