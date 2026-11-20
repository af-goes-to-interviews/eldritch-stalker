CREATE TABLE silver.devices (
    device_id text PRIMARY KEY,
    device_type text NOT NULL,
    tz text NOT NULL,
    location GEOMETRY(POINT, 4326) NOT NULL
)
;

CREATE TABLE silver.measurements (
    batch_id bigint NOT NULL,    
    device_id text NOT NULL,
    seq bigint NOT NULL,
    ingestion_ts timestamptz NOT NULL,
    event_ts timestamptz NOT NULL,    
    measurement numeric NOT NULL,    
    is_suspicious boolean NOT NULL,

    CONSTRAINT pk_measurements PRIMARY KEY (device_id, seq)
)
;

CREATE TABLE silver.staging_measurements (
    batch_id bigint NOT NULL,
    device_type text NOT NULL,
    device_id text NOT NULL,
    seq bigint NOT NULL,
    ingestion_ts timestamptz NOT NULL,
    event_ts timestamptz NOT NULL,
    tz text NOT NULL,
    measurement numeric NOT NULL,
    latitude double precision NOT NULL,
    longitude double precision NOT NULL,
    is_suspicious boolean NOT NULL
)
;
