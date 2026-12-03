CREATE TABLE IF NOT EXISTS farm_config (
    farm_id VARCHAR(16) PRIMARY KEY,
    farm_name VARCHAR(128) NOT NULL,
    latitude_deg DOUBLE NOT NULL,
    timezone_name VARCHAR(64) NOT NULL
);

CREATE TABLE IF NOT EXISTS weather_stations (
    station_id VARCHAR(32) PRIMARY KEY,
    farm_id VARCHAR(16) NOT NULL,
    description VARCHAR(128) NOT NULL,
    FOREIGN KEY (farm_id) REFERENCES farm_config (farm_id)
);

CREATE TABLE IF NOT EXISTS blocks (
    block_id VARCHAR(16) PRIMARY KEY,
    farm_id VARCHAR(16) NOT NULL,
    block_name VARCHAR(64) NOT NULL,
    area_m2 DOUBLE NOT NULL CHECK (area_m2 > 0),
    irrigation_efficiency DOUBLE NOT NULL CHECK (
        irrigation_efficiency > 0 AND irrigation_efficiency <= 1.0
    ),
    deficit_threshold_mm DOUBLE NOT NULL CHECK (deficit_threshold_mm >= 0),
    soil_moisture_min_pct DOUBLE NOT NULL,
    soil_moisture_max_pct DOUBLE NOT NULL,
    weather_station_id VARCHAR(32) NOT NULL,
    FOREIGN KEY (farm_id) REFERENCES farm_config (farm_id),
    FOREIGN KEY (weather_station_id) REFERENCES weather_stations (station_id)
);

CREATE TABLE IF NOT EXISTS devices (
    device_id VARCHAR(32) PRIMARY KEY,
    device_type VARCHAR(32) NOT NULL CHECK (
        device_type IN ('soil_sensor', 'weather_station', 'irrigation_valve')
    ),
    zone_id VARCHAR(16) NOT NULL,
    block_id VARCHAR(16),
    probe_slot VARCHAR(8),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    FOREIGN KEY (block_id) REFERENCES blocks (block_id)
);
