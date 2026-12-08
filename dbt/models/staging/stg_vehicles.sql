SELECT vehicle_id, driver_id, brand, model, production_year, category
FROM {{ source('vtc_raw', 'vehicles') }}
