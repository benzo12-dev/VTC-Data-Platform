/* @bruin
name: vtc_analytics.analytics_quality
type: bq.sql
description: Analytical warehouse reconciliation and integrity.
connection: bigquery-default

depends:
  - vtc_processed.processed_quality

custom_checks:
  - name: ride_count_reconciliation
    value: 0
    blocking: true
    query: |
      SELECT ABS(
        (SELECT COUNT(*) FROM `vtc-projet-516813.vtc_raw.rides`)
        -
        (SELECT COUNT(*) FROM `vtc-projet-516813.vtc_analytics.fct_rides`)
      )

  - name: unique_fact_rides
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT ride_id)
      FROM `vtc-projet-516813.vtc_analytics.fct_rides`

  - name: orphan_driver_dimension
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_analytics.fct_rides` f
      LEFT JOIN `vtc-projet-516813.vtc_analytics.dim_drivers` d
      ON f.driver_id = d.driver_id
      WHERE f.driver_id IS NOT NULL
        AND d.driver_id IS NULL

  - name: unique_daily_kpi
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT date_key)
      FROM `vtc-projet-516813.vtc_analytics.kpi_daily`

  - name: payment_count_reconciliation
    value: 0
    blocking: true
    query: |
      SELECT ABS(
        (SELECT COUNT(*) FROM `vtc-projet-516813.vtc_raw.payments`)
        -
        (SELECT COUNT(*) FROM `vtc-projet-516813.vtc_analytics.fct_payments`)
      )
@bruin */

SELECT 1 AS quality_ready
