SELECT customer_id, created_at
FROM {{ source('vtc_raw', 'customers') }}
