SELECT t.ride_id FROM {{ ref('stg_ride_trajectories') }} t LEFT JOIN {{ ref('fct_rides') }} r USING(ride_id) WHERE r.ride_id IS NULL OR t.driver_id IS DISTINCT FROM r.driver_id
