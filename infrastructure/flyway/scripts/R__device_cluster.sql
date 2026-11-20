CREATE OR REPLACE VIEW gold.device_cluster AS (
    SELECT device_id, device_type, tz, location, MIN(device_id) OVER (PARTITION BY raw_cluster) as cluster_id
    FROM (
        SELECT d.*,
        ST_ClusterDBSCAN(ST_Transform(location, 32618), eps := 1000, minpoints := 1) OVER () AS raw_cluster
        FROM silver.devices as d
    ) as t
)
;
