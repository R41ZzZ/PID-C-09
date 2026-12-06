CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.dim_time (
    time_key BIGINT PRIMARY KEY,
    hour_start_utc TIMESTAMPTZ NOT NULL UNIQUE,
    local_date DATE NOT NULL,
    local_hour SMALLINT NOT NULL CHECK (local_hour BETWEEN 0 AND 23)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_block (
    block_id VARCHAR(16) PRIMARY KEY,
    block_name VARCHAR(64) NOT NULL,
    area_m2 DOUBLE PRECISION NOT NULL CHECK (area_m2 > 0),
    irrigation_efficiency DOUBLE PRECISION NOT NULL CHECK (
        irrigation_efficiency > 0 AND irrigation_efficiency <= 1
    ),
    deficit_threshold_mm DOUBLE PRECISION NOT NULL CHECK (deficit_threshold_mm >= 0),
    soil_moisture_min_pct DOUBLE PRECISION NOT NULL,
    soil_moisture_max_pct DOUBLE PRECISION NOT NULL,
    weather_station_id VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_device (
    device_id VARCHAR(32) PRIMARY KEY,
    device_type VARCHAR(32) NOT NULL CHECK (
        device_type IN ('soil_sensor', 'weather_station', 'irrigation_valve')
    ),
    zone_id VARCHAR(16) NOT NULL,
    block_id VARCHAR(16) REFERENCES warehouse.dim_block (block_id),
    probe_slot VARCHAR(8),
    is_active BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_depth (
    depth_cm SMALLINT PRIMARY KEY CHECK (depth_cm IN (10, 30, 60))
);

CREATE TABLE IF NOT EXISTS warehouse.fact_block_hourly (
    run_id VARCHAR(128) NOT NULL,
    time_key BIGINT NOT NULL REFERENCES warehouse.dim_time (time_key),
    block_id VARCHAR(16) NOT NULL REFERENCES warehouse.dim_block (block_id),
    depth_cm SMALLINT NOT NULL REFERENCES warehouse.dim_depth (depth_cm),
    avg_moisture_pct DOUBLE PRECISION,
    avg_soil_temp_c DOUBLE PRECISION,
    sample_count INTEGER NOT NULL CHECK (sample_count >= 0),
    minutes_out_of_range SMALLINT NOT NULL CHECK (minutes_out_of_range BETWEEN 0 AND 60),
    PRIMARY KEY (run_id, time_key, block_id, depth_cm)
);

CREATE INDEX IF NOT EXISTS fact_block_hourly_block_time_idx
    ON warehouse.fact_block_hourly (block_id, time_key);

CREATE TABLE IF NOT EXISTS warehouse.fact_irrigation_actual_hourly (
    run_id VARCHAR(128) NOT NULL,
    time_key BIGINT NOT NULL REFERENCES warehouse.dim_time (time_key),
    block_id VARCHAR(16) NOT NULL REFERENCES warehouse.dim_block (block_id),
    valve_device_id VARCHAR(32) NOT NULL REFERENCES warehouse.dim_device (device_id),
    actual_volume_l DOUBLE PRECISION,
    open_minutes DOUBLE PRECISION NOT NULL CHECK (open_minutes >= 0),
    flow_sample_count INTEGER NOT NULL CHECK (flow_sample_count >= 0),
    valid_flow_sample_count INTEGER NOT NULL CHECK (
        valid_flow_sample_count BETWEEN 0 AND flow_sample_count
    ),
    PRIMARY KEY (run_id, time_key, block_id, valve_device_id)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_irrigation_recommendation (
    run_id VARCHAR(128) NOT NULL,
    time_key BIGINT NOT NULL REFERENCES warehouse.dim_time (time_key),
    block_id VARCHAR(16) NOT NULL REFERENCES warehouse.dim_block (block_id),
    status VARCHAR(32) NOT NULL CHECK (
        status IN ('not_needed', 'recommended', 'deferred_rain')
    ),
    rainfall_mm DOUBLE PRECISION NOT NULL CHECK (rainfall_mm >= 0),
    et0_mm DOUBLE PRECISION NOT NULL CHECK (et0_mm >= 0),
    deficit_mm DOUBLE PRECISION NOT NULL CHECK (deficit_mm >= 0),
    deficit_threshold_mm DOUBLE PRECISION NOT NULL CHECK (deficit_threshold_mm >= 0),
    recommended_volume_l DOUBLE PRECISION CHECK (recommended_volume_l >= 0),
    PRIMARY KEY (run_id, time_key, block_id)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_data_quality_run (
    run_id VARCHAR(128) NOT NULL,
    error_type VARCHAR(32) NOT NULL CHECK (
        error_type IN (
            'null_measurement',
            'impossible_value',
            'inconsistent_timestamp'
        )
    ),
    manifest_count INTEGER NOT NULL CHECK (manifest_count >= 0),
    detected_count INTEGER NOT NULL CHECK (detected_count >= 0),
    missed_count INTEGER NOT NULL CHECK (missed_count >= 0),
    over_detected_count INTEGER NOT NULL CHECK (over_detected_count >= 0),
    manifest_total_events INTEGER NOT NULL CHECK (manifest_total_events >= 0),
    raw_document_count INTEGER NOT NULL CHECK (raw_document_count >= 0),
    raw_document_count_difference INTEGER NOT NULL,
    PRIMARY KEY (run_id, error_type)
);
