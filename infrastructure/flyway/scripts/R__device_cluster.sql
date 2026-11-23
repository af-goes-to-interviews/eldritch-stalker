CREATE OR REPLACE VIEW gold.device_cluster AS (
    SELECT device_id, device_type, tz, location, MIN(device_id) OVER (PARTITION BY raw_cluster) as cluster_id
    FROM (
        SELECT d.*,
        ST_ClusterDBSCAN(ST_Transform(location, 32618), eps := 1000, minpoints := 1) OVER () AS raw_cluster
        FROM silver.devices as d
    ) as t
)
;

COMMENT ON VIEW gold.device_cluster IS 'One row per device. Location details, including the spatial cluster of 1 km range (transitive clustering allowed).';
COMMENT ON COLUMN gold.device_cluster.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN gold.device_cluster.device_type IS 'Device type. Never NULL.';
COMMENT ON COLUMN gold.device_cluster.tz IS 'Timezone of the device location. Never NULL.';
COMMENT ON COLUMN gold.device_cluster.location IS 'Geographic location of the device. Longitude and latitude degrees. Never NULL.';
COMMENT ON COLUMN gold.device_cluster.cluster_id IS 'Spatial cluster ID. Never NULL.';