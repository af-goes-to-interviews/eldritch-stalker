CREATE TABLE gold.anomaly_episodes (
    device_id text NOT NULL,
    seq_start bigint NOT NULL,
    seq_end bigint NOT NULL,
    ts_start timestamptz NOT NULL,
    ts_end timestamptz NOT NULL,

    CONSTRAINT pk_anomaly_eps PRIMARY KEY (device_id, seq_start)
)
;

COMMENT ON TABLE gold.anomaly_episodes IS 'Groups of at least three consecutive suspicious measurements per device, ordered by event timestamp.';
COMMENT ON COLUMN gold.anomaly_episodes.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN gold.anomaly_episodes.seq_start IS 'Sequence of the first measurement involved. Never NULL.';
COMMENT ON COLUMN gold.anomaly_episodes.seq_end IS 'Sequence of the last measurement involved. Never NULL.';
COMMENT ON COLUMN gold.anomaly_episodes.ts_start IS 'Timestamp of the first measurement involved. UTC. Never NULL.';
COMMENT ON COLUMN gold.anomaly_episodes.ts_end IS 'Timestamp of the last measurement involved. UTC. Never NULL.';