CREATE OR REPLACE VIEW gold.hauntings AS (
    WITH
        cohort AS (
            SELECT
                ae.device_id,
                dc.cluster_id,
                dc.device_type,
                dc.location,
                ae.ts_start - INTERVAL '7 minute' AS valid_start,
                ts_end,
                ts_start
            FROM
                gold.anomaly_episodes AS ae
                JOIN gold.device_cluster AS dc USING (device_id)
        ),
        flagged AS (
            SELECT
                *,
                COALESCE(
                    valid_start > MAX(ts_end) OVER (
                        PARTITION BY
                            cluster_id
                        ORDER BY
                            valid_start,
                            device_id ROWS BETWEEN unbounded preceding
                            AND 1 preceding
                    ),
                    TRUE
                ) AS new_group
            FROM
                cohort
        ),
        numbered AS (
            SELECT
                *,
                COUNT(*) FILTER (
                    WHERE
                        new_group
                ) OVER (
                    PARTITION BY
                        cluster_id
                    ORDER BY
                        valid_start,
                        device_id
                ) AS num_group
            FROM
                flagged
        )
    SELECT
        cluster_id,
        --ST_ConvexHull (ST_Collect (location)),
        string_agg (
            DISTINCT device_id,
            ','
            ORDER BY device_id
        ) as devices,
        MIN(ts_start) AS aprox_ts_start,
        MAX(ts_end) AS aprox_ts_end
    FROM
        numbered
    GROUP BY
        cluster_id,
        num_group
    HAVING
        COUNT(DISTINCT device_type) >= 2
);

COMMENT ON VIEW gold.hauntings IS 'Groups of at least two anomaly episodes from different device types in a 1 km radius, within a 7-minute window (overlapping), based on the start of the anomaly episodes.';
COMMENT ON COLUMN gold.hauntings.cluster_id IS 'Cluster ID. Never NULL.';
COMMENT ON COLUMN gold.hauntings.devices IS 'Comma-separated list of unique device IDs involved, in sorted order. Never NULL.';
COMMENT ON COLUMN gold.hauntings.aprox_ts_start IS 'Start timestamp of the oldest anomaly in the haunting. UTC. Never NULL.';
COMMENT ON COLUMN gold.hauntings.aprox_ts_end IS 'End timestamp of the newest anomaly in the haunting. UTC. Never NULL.';