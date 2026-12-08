SELECT payment_id, ride_id, amount, currency, payment_method, status, created_at, paid_at, updated_at
FROM {{ source('vtc_raw', 'payments') }}
