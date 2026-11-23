CREATE
OR replace view gold.device_monthly_summary AS (
    WITH
        boundaries AS (
            SELECT
                device_id,
                date_trunc ('month', MIN(ingestion_ts) AT TIME zone 'UTC') AS first_month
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
                    date_trunc ('month', now () AT TIME zone 'UTC'),
                    INTERVAL '1 month'
                ) AS m
            FROM
                boundaries
        ),
        counted AS (
            SELECT
                device_id,
                date_trunc ('month', ingestion_ts AT TIME zone 'UTC') AS m,
                COUNT(*) FILTER (
                    WHERE
                        is_suspicious
                ) AS cnt_sus,
                COUNT(*) AS cnt_total
            FROM
                silver.measurements
            GROUP BY
                device_id,
                m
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
);
COMMENT ON VIEW gold.device_monthly_summary IS 'One row per device per calendar month, from the device''s first valid measurement through the current (partial) month. Months without readings appear with zero counts. Months are based on ingestion_ts.';
COMMENT ON COLUMN gold.device_monthly_summary.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN gold.device_monthly_summary.month IS 'Calendar month as text, YYYY-MM. Never NULL.';
COMMENT ON COLUMN gold.device_monthly_summary.cnt_total IS 'Number of valid readings ingested in the month. Never NULL; 0 if none.';
COMMENT ON COLUMN gold.device_monthly_summary.cnt_sus IS 'Number of readings flagged is_suspicious in the month. Never NULL; 0 if none.';
COMMENT ON COLUMN gold.device_monthly_summary.pct_sus IS 'cnt_sus / cnt_total * 100, 2 decimals. NULL when cnt_total = 0 (undefined, not 0%).';
COMMENT ON COLUMN gold.device_monthly_summary.prev_cnt_total IS 'cnt_total of the previous month. NULL only in the device''s first month.';
COMMENT ON COLUMN gold.device_monthly_summary.prev_cnt_sus IS 'cnt_sus of the previous month. NULL only in the device''s first month.';
COMMENT ON COLUMN gold.device_monthly_summary.prev_pct_sus IS 'pct_sus of the previous month. NULL in the first month, or when the previous month had zero readings.';