CREATE
OR replace view gold.data_freshness AS (
  SELECT
    d.device_id,
    d.device_type,
    CASE
      WHEN MAX(m.ingestion_ts) IS NULL THEN 'NEVER_SEEN'
      WHEN MAX(m.ingestion_ts) < now () - INTERVAL '15 minute' THEN 'STALE'
      ELSE 'ACTIVE'
    END AS status,
    COUNT(m.device_id) AS count_measurements
  FROM
    silver.devices AS d
    LEFT JOIN silver.measurements AS m USING (device_id)
  GROUP BY
    d.device_id,
    d.device_type
);