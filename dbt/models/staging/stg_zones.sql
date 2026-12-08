SELECT zone_id, zone_name, city, latitude, longitude, radius_m
FROM {{ source('vtc_raw', 'zones') }}
