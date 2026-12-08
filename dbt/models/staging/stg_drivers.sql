SELECT driver_id, rating, status, created_at, updated_at
FROM {{ source('vtc_raw', 'drivers') }}
