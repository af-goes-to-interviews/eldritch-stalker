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
COMMENT ON VIEW gold.data_freshness IS 'One row per device in the system. Data freshness status and measurements count.';
COMMENT ON COLUMN gold.data_freshness.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN gold.data_freshness.device_type IS 'Device type. Never NULL.';
COMMENT ON COLUMN gold.data_freshness.status IS 'Based on the ingestion timestamp of the latest measurement of the given device. Can be NEVER_SEEN, STALE (no valid measurements within the last 15 minutes), ACTIVE. Never NULL.';
COMMENT ON COLUMN gold.data_freshness.count_measurements IS 'Number of measurements for the given device. 0 if the device has none. Never NULL.';