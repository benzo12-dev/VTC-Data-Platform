SELECT * FROM (SELECT (SELECT COUNT(*) FROM {{ ref('stg_rides') }}) AS raw_count,(SELECT COUNT(*) FROM {{ ref('fct_rides') }}) AS fact_count) WHERE raw_count != fact_count
