CREATE
OR replace view gold.hotspots AS (
    WITH
        daily AS (
            SELECT
                cluster_id,
                devices,
                date_trunc ('day', aprox_ts_start AT TIME zone 'UTC') AS ts,
                COUNT(*) AS c
            FROM
                gold.hauntings
            GROUP BY
                cluster_id,
                devices,
                ts
        ),
        counted AS (
            SELECT
                cluster_id,
                devices,
                ts,
                SUM(c) OVER (
                    PARTITION BY
                        cluster_id,
                        devices
                    ORDER BY
                        ts RANGE BETWEEN INTERVAL '29 day' preceding
                        AND CURRENT ROW
                ) AS cnt_hauntings
            FROM
                daily
        )
    SELECT DISTINCT
        ON (cluster_id, devices) cluster_id,
        devices,
        ts AT TIME zone 'UTC' AS last_day,
        cnt_hauntings
    FROM
        counted
    WHERE
        cnt_hauntings >= 10
    ORDER BY
        cluster_id,
        devices,
        last_day desc
);
COMMENT ON VIEW gold.hotspots IS 'Streaks of at least 10 hauntings in a 30-day interval, counted given the starting date of the first haunting. One row per combination of cluster ID and involved devices, only the most recent is considered.';
COMMENT ON COLUMN gold.hotspots.cluster_id IS 'Cluster ID. Never NULL.';
COMMENT ON COLUMN gold.hotspots.devices IS 'Comma-separated list of unique device IDs involved, in sorted order. Never NULL.';
COMMENT ON COLUMN gold.hotspots.last_day IS 'Last day of the 30-day interval. UTC. Never NULL.';
COMMENT ON COLUMN gold.hotspots.cnt_hauntings IS 'Number of involved hauntings. Never NULL.';