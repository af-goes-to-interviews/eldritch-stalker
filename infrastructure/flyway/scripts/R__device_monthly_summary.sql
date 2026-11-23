CREATE
OR replace view gold.device_monthly_summary AS (
    WITH
        boundaries AS (
            SELECT
                device_id,
                date_trunc ('month', MIN(ingestion_ts)) AS first_month
            FROM
                silver.measurements
            GROUP BY
                device_id
        ),
        date_spine AS (
            SELECT
                device_id,
                generate_series (
                    first_month,
                    date_trunc ('month', now ()),
                    INTERVAL '1 month'
                ) AS m
            FROM
                boundaries
        ),
        counted AS (
            SELECT
                device_id,
                date_trunc ('month', ingestion_ts) AS m,
                COUNT(*) FILTER (
                    WHERE
                        is_suspicious
                ) AS cnt_sus,
                COUNT(*) AS cnt_total
            FROM
                silver.measurements
            GROUP BY
                device_id,
                date_trunc ('month', ingestion_ts)
        ),
        monthly AS (
            SELECT
                device_id,
                m,
                COALESCE(cnt_total, 0) AS cnt_total,
                COALESCE(cnt_sus, 0) AS cnt_sus
            FROM
                date_spine AS ds
                LEFT JOIN counted AS c USING (device_id, m)
        )
    SELECT
        device_id,
        to_char (m, 'YYYY-MM') AS MONTH,
        lag (cnt_sus) OVER w AS prev_cnt_sus,
        lag (cnt_total) OVER w AS prev_cnt_total,
        ROUND(
            100.0 * lag (cnt_sus) OVER w / NULLIF(lag (cnt_total) OVER w, 0),
            2
        ) AS prev_pct_sus,
        cnt_sus,
        cnt_total,
        ROUND(100.0 * cnt_sus / NULLIF(cnt_total, 0), 2) AS pct_sus
    FROM
        monthly
    WINDOW
        w AS (
            PARTITION BY
                device_id
            ORDER BY
                m
        )
    ORDER BY
        device_id,
        MONTH desc
);