CREATE TABLE silver.measurements (
    batch_id bigint NOT NULL,
    schema_version integer NOT NULL,
    device_type text NOT NULL,
    device_id text NOT NULL, 
    seq bigint NOT NULL,
    received_at timestamptz NOT NULL,
    event_ts timestamptz NOT NULL,
    tz text NOT NULL,
    measurement numeric NOT NULL,

    CONSTRAINT pk_measurements PRIMARY KEY (device_id, seq)
) 
; 

CREATE TABLE silver.staging_measurements (
    batch_id bigint NOT NULL,
    schema_version integer NOT NULL,
    device_type text NOT NULL,
    device_id text NOT NULL, 
    seq bigint NOT NULL,
    received_at timestamptz NOT NULL,
    event_ts timestamptz NOT NULL,
    tz text NOT NULL,
    measurement numeric
) 
;