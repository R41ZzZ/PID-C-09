CREATE TABLE IF NOT EXISTS live_zone_summary (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    zone_id TEXT NOT NULL,
    depth_cm INTEGER NOT NULL,
    avg_moisture_pct DOUBLE PRECISION NOT NULL,
    avg_soil_temp_c DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (window_start, zone_id, depth_cm)
);
