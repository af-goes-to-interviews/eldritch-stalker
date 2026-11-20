CREATE TABLE gold.anomaly_episodes (
    device_id text NOT NULL,
    seq_start bigint NOT NULL,
    seq_end bigint NOT NULL,
    ts_start timestamptz NOT NULL,
    ts_end timestamptz NOT NULL,

    CONSTRAINT pk_anomaly_eps PRIMARY KEY (device_id, seq_start)
)
;