SELECT ride_id, driver_id, gps_points, total_distance_km, duration_seconds, average_speed_kmh, max_speed_kmh, visited_zones
FROM {{ source('vtc_processed', 'ride_trajectories') }}
