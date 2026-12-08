/* @bruin
name: vtc_processed.processed_quality
type: bq.sql
description: GPS quality and trajectory consistency controls.
connection: bigquery-default

depends:
  - vtc_raw.raw_quality

custom_checks:
  - name: gps_event_conservation
    value: 0
    blocking: true
    query: |
      WITH raw AS (
        SELECT event_id
        FROM `vtc-projet-516813.vtc_raw.gps_history`
        UNION DISTINCT
        SELECT event_id
        FROM `vtc-projet-516813.vtc_raw.gps_events`
      ),
      processed AS (
        SELECT event_id
        FROM `vtc-projet-516813.vtc_processed.gps_cleaned`
        UNION ALL
        SELECT event_id
        FROM `vtc-projet-516813.vtc_processed.gps_anomalies`
      ),
      grouped AS (
        SELECT event_id, SUM(r) AS nr, SUM(p) AS np
        FROM (
          SELECT event_id, 1 AS r, 0 AS p FROM raw
          UNION ALL
          SELECT event_id, 0 AS r, 1 AS p FROM processed
        )
        GROUP BY event_id
      )
      SELECT COUNT(*)
      FROM grouped
      WHERE nr != 1 OR np != 1 OR event_id IS NULL

  - name: unique_cleaned_gps
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT event_id)
      FROM `vtc-projet-516813.vtc_processed.gps_cleaned`

  - name: invalid_coordinates
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_processed.gps_cleaned`
      WHERE latitude NOT BETWEEN -90 AND 90
         OR longitude NOT BETWEEN -180 AND 180
         OR latitude IS NULL
         OR longitude IS NULL
         OR IS_NAN(latitude)
         OR IS_NAN(longitude)

  - name: inconsistent_trajectory_drivers
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_processed.ride_trajectories` t
      LEFT JOIN `vtc-projet-516813.vtc_raw.rides` r
      ON t.ride_id = r.ride_id
      WHERE r.ride_id IS NULL
         OR t.driver_id IS DISTINCT FROM r.driver_id

  - name: unclassified_anomalies
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*)
      FROM `vtc-projet-516813.vtc_processed.gps_anomalies`
      WHERE anomaly_type IS NULL
         OR TRIM(anomaly_type) = ''

  - name: unique_trajectories
    value: 0
    blocking: true
    query: |
      SELECT COUNT(*) - COUNT(DISTINCT ride_id)
      FROM `vtc-projet-516813.vtc_processed.ride_trajectories`
@bruin */

SELECT 1 AS quality_ready
