import random


SOIL_SENSOR_ID = "SOIL-BLK-01-A"
BLOCK_ID = "BLK-01"
DEMO_TIMESTAMP = "2026-12-01T09:15:02Z"
DEPTH_BASELINES = (
    (10, 32.0, 24.1),
    (30, 35.5, 23.4),
    (60, 38.2, 22.8),
)


def create_soil_sensor_event(seed: int) -> dict[str, object]:
    random_source = random.Random(seed)
    depth_readings = [
        {
            "depth_cm": depth_cm,
            "moisture_pct": round(moisture_baseline + random_source.uniform(-0.5, 0.5), 1),
            "soil_temp_c": round(temperature_baseline + random_source.uniform(-0.3, 0.3), 1),
        }
        for depth_cm, moisture_baseline, temperature_baseline in DEPTH_BASELINES
    ]

    return {
        "schema_version": "1.0",
        "device_id": SOIL_SENSOR_ID,
        "device_type": "soil_sensor",
        "zone_id": BLOCK_ID,
        "timestamp": DEMO_TIMESTAMP,
        "data": {"depth_readings": depth_readings},
    }
