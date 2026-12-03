INSERT INTO farm_config (farm_id, farm_name, latitude_deg, timezone_name) VALUES
    ('FARM', 'PID-C-3B Open-Field Demo Farm', -6.2, 'Asia/Jakarta');

INSERT INTO weather_stations (station_id, farm_id, description) VALUES
    ('WEATHER-01', 'FARM', 'Stasiun cuaca sektor barat (BLK-01..BLK-03)'),
    ('WEATHER-02', 'FARM', 'Stasiun cuaca sektor timur (BLK-04..BLK-06)');

INSERT INTO blocks (
    block_id,
    farm_id,
    block_name,
    area_m2,
    irrigation_efficiency,
    deficit_threshold_mm,
    soil_moisture_min_pct,
    soil_moisture_max_pct,
    weather_station_id
) VALUES
    ('BLK-01', 'FARM', 'Blok Irigasi 01', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-01'),
    ('BLK-02', 'FARM', 'Blok Irigasi 02', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-01'),
    ('BLK-03', 'FARM', 'Blok Irigasi 03', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-01'),
    ('BLK-04', 'FARM', 'Blok Irigasi 04', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-02'),
    ('BLK-05', 'FARM', 'Blok Irigasi 05', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-02'),
    ('BLK-06', 'FARM', 'Blok Irigasi 06', 100.0, 0.80, 10.0, 15.0, 45.0, 'WEATHER-02');

INSERT INTO devices (device_id, device_type, zone_id, block_id, probe_slot, is_active) VALUES
    ('SOIL-BLK-01-A', 'soil_sensor', 'BLK-01', 'BLK-01', 'A', TRUE),
    ('SOIL-BLK-01-B', 'soil_sensor', 'BLK-01', 'BLK-01', 'B', TRUE),
    ('SOIL-BLK-02-A', 'soil_sensor', 'BLK-02', 'BLK-02', 'A', TRUE),
    ('SOIL-BLK-02-B', 'soil_sensor', 'BLK-02', 'BLK-02', 'B', TRUE),
    ('SOIL-BLK-03-A', 'soil_sensor', 'BLK-03', 'BLK-03', 'A', TRUE),
    ('SOIL-BLK-03-B', 'soil_sensor', 'BLK-03', 'BLK-03', 'B', TRUE),
    ('SOIL-BLK-04-A', 'soil_sensor', 'BLK-04', 'BLK-04', 'A', TRUE),
    ('SOIL-BLK-04-B', 'soil_sensor', 'BLK-04', 'BLK-04', 'B', TRUE),
    ('SOIL-BLK-05-A', 'soil_sensor', 'BLK-05', 'BLK-05', 'A', TRUE),
    ('SOIL-BLK-05-B', 'soil_sensor', 'BLK-05', 'BLK-05', 'B', TRUE),
    ('SOIL-BLK-06-A', 'soil_sensor', 'BLK-06', 'BLK-06', 'A', TRUE),
    ('SOIL-BLK-06-B', 'soil_sensor', 'BLK-06', 'BLK-06', 'B', TRUE),
    ('WEATHER-01', 'weather_station', 'FARM', NULL, NULL, TRUE),
    ('WEATHER-02', 'weather_station', 'FARM', NULL, NULL, TRUE),
    ('VALVE-BLK-01', 'irrigation_valve', 'BLK-01', 'BLK-01', NULL, TRUE),
    ('VALVE-BLK-02', 'irrigation_valve', 'BLK-02', 'BLK-02', NULL, TRUE),
    ('VALVE-BLK-03', 'irrigation_valve', 'BLK-03', 'BLK-03', NULL, TRUE),
    ('VALVE-BLK-04', 'irrigation_valve', 'BLK-04', 'BLK-04', NULL, TRUE),
    ('VALVE-BLK-05', 'irrigation_valve', 'BLK-05', 'BLK-05', NULL, TRUE),
    ('VALVE-BLK-06', 'irrigation_valve', 'BLK-06', 'BLK-06', NULL, TRUE);
