SELECT event_id, event_time, ride_id, anomaly_type
FROM {{ source('vtc_processed', 'gps_anomalies') }}
