/* @bruin
name: vtc_raw.raw_quality
type: bq.sql
description: Quality controls for transactional source data.
connection: bigquery-default

custom_checks:
  - name: unique_ride_ids
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT ride_id)
      FROM `vtc-projet-516813.vtc_raw.rides`

  - name: unique_payment_ids
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT payment_id)
      FROM `vtc-projet-516813.vtc_raw.payments`

  - name: orphan_customers
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_raw.rides` r
      LEFT JOIN `vtc-projet-516813.vtc_raw.customers` c
      ON r.customer_id = c.customer_id
      WHERE c.customer_id IS NULL

  - name: invalid_payment_amount
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_raw.payments`
      WHERE amount < 0 OR amount IS NULL

  - name: historical_coverage
    value: 180
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM (
        SELECT DATE(requested_at, 'America/Toronto') AS day
        FROM `vtc-projet-516813.vtc_raw.rides`
        WHERE STARTS_WITH(ride_id, 'rh_')
        AND DATE(requested_at, 'America/Toronto')
          BETWEEN '2026-06-08' AND '2026-12-04'
        GROUP BY 1
        HAVING COUNT(*) = 5000
      )
@bruin */

SELECT 1 AS quality_ready
