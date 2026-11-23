CREATE OR REPLACE FUNCTION gold.refresh_anomaly_episodes(in_batch_id BIGINT) 
RETURNS void
LANGUAGE sql 
AS $$
    WITH
    batch AS (
        SELECT
        device_id,
        MIN(seq) AS first_seq
        FROM
        silver.measurements
        WHERE
        batch_id = in_batch_id
        GROUP BY
        device_id
    ),
    anchors AS (
        SELECT
        b.device_id,
        COALESCE(
            (
            SELECT
                MAX(m.seq)
            FROM
                silver.measurements m
            WHERE
                m.device_id = b.device_id
                AND m.seq < b.first_seq
                AND NOT m.is_suspicious
            ),
            0
        ) AS anchor
        FROM
        batch b
    ),
    ordered AS (
        SELECT
        m.device_id,
        m.seq,
        m.event_ts,
        m.is_suspicious,
        COUNT(*) FILTER (
            WHERE
            NOT m.is_suspicious
        ) OVER (
            PARTITION BY
            m.device_id
            ORDER BY
            m.seq
        ) AS running
        FROM
        silver.measurements m
        JOIN anchors a USING (device_id)
        WHERE
        m.seq >= a.anchor
    ),
    episodes AS (
        SELECT
        device_id,
        MIN(seq) AS start_seq,
        MAX(seq) AS end_seq,
        MIN(event_ts) AS start_ts,
        MAX(event_ts) AS end_ts
        FROM
        ordered
        WHERE
        is_suspicious = TRUE
        GROUP BY
        device_id,
        running
        HAVING
        COUNT(*) >= 3
    )
    INSERT INTO
    gold.anomaly_episodes (device_id, seq_start, seq_end, ts_start, ts_end)
    SELECT
    device_id,
    start_seq,
    end_seq,
    start_ts,
    end_ts 
    FROM
    episodes ON CONFLICT (device_id, seq_start) DO
    UPDATE
    SET
    seq_end = EXCLUDED.seq_end,
    ts_end = EXCLUDED.ts_end;
$$
;
COMMENT ON FUNCTION gold.refresh_anomaly_episodes(BIGINT) IS
  'Upserts anomaly episodes (3+ consecutive suspicious measurements per device) in a given batch (parameter batch_id). Idempotent: rerunning the same batch yields the same rows. Episodes continuing from an earlier batch are extended via ON CONFLICT (device_id, seq_start), updating seq_end and ts_end. Writes gold.anomaly_episodes. Returns nothing.';