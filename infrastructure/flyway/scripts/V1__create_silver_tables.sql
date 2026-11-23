CREATE TABLE
    silver.devices (
        device_id text PRIMARY KEY,
        device_type text NOT NULL,
        tz text NOT NULL,
        location GEOMETRY (POINT, 4326) NOT NULL
    );
CREATE TABLE
    silver.measurements (
        batch_id BIGINT NOT NULL,
        device_id text NOT NULL,
        seq BIGINT NOT NULL,
        ingestion_ts timestamptz NOT NULL,
        event_ts timestamptz NOT NULL,
        measurement NUMERIC NOT NULL,
        is_suspicious BOOLEAN NOT NULL,
        CONSTRAINT pk_measurements PRIMARY KEY (device_id, seq)
    );
CREATE TABLE
    silver.staging_measurements (
        batch_id BIGINT NOT NULL,
        device_type text NOT NULL,
        device_id text NOT NULL,
        seq BIGINT NOT NULL,
        ingestion_ts timestamptz NOT NULL,
        event_ts timestamptz NOT NULL,
        tz text NOT NULL,
        measurement NUMERIC NOT NULL,
        latitude DOUBLE PRECISION NOT NULL,
        longitude DOUBLE PRECISION NOT NULL,
        is_suspicious BOOLEAN NOT NULL
    );
COMMENT ON TABLE silver.devices IS 'One row per device, with basic information.';
COMMENT ON COLUMN silver.devices.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN silver.devices.device_type IS 'Device type. Never NULL.';
COMMENT ON COLUMN silver.devices.tz IS 'Timezone of the device location. Never NULL.';
COMMENT ON COLUMN silver.devices.location IS 'Geographic location of the device. Longitude and latitude degrees. Never NULL.';

COMMENT ON TABLE silver.measurements IS 'Validated and cleaned measurements. Uniquely identified by (device_id, seq).';
COMMENT ON COLUMN silver.measurements.batch_id IS 'Batch ID. Never NULL.';
COMMENT ON COLUMN silver.measurements.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN silver.measurements.seq IS 'Sequence number. Never NULL.';
COMMENT ON COLUMN silver.measurements.ingestion_ts IS 'Timestamp when the pipeline received the message. UTC. Never NULL.';
COMMENT ON COLUMN silver.measurements.event_ts IS 'Timestamp when the message was emitted by the device. UTC. Never NULL.';
COMMENT ON COLUMN silver.measurements.measurement IS 'Device-type-specific measurement. Never NULL.';
COMMENT ON COLUMN silver.measurements.is_suspicious IS 'Flag indicating whether the measurement falls within the upper 25% accepted range. Never NULL.';

COMMENT ON TABLE silver.staging_measurements IS 'Staging table for valid measurements. device-specific details and measurement data before they are separated into the silver.devices dimension and silver.measurements fact table.';
COMMENT ON COLUMN silver.staging_measurements.batch_id IS 'Batch ID. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.device_type IS 'Device type. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.device_id IS 'Device ID. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.seq IS 'Sequence number. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.ingestion_ts IS 'Timestamp of when the pipeline received the message. UTC. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.event_ts IS 'Timestamp of when the message was emitted by the device. UTC. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.tz IS 'Timezone of the device location. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.measurement IS 'Device type specific measurement. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.latitude IS 'Latitude in degrees. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.longitude IS 'Longitude in degrees. Never NULL.';
COMMENT ON COLUMN silver.staging_measurements.is_suspicious IS 'Flag indicating whether the measurement falls within the upper 25% accepted range. Never NULL.';