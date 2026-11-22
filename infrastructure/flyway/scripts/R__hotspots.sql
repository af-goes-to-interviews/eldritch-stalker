CREATE
OR replace view gold.hotspots AS (
    WITH
        daily AS (
            SELECT
                cluster_id,
                devices,
                date_trunc ('day', aprox_ts_start at time zone 'UTC') AS ts,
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
    SELECT
        distinct on (cluster_id, devices)
        cluster_id,
        devices,
        ts AT TIME zone 'UTC' AS last_day,
        cnt_hauntings
    FROM
        counted
    WHERE
        cnt_hauntings >= 10
        order by cluster_id, devices, last_day desc
);