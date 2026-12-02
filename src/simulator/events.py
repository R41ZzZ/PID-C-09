from datetime import datetime, timezone


SOIL_DEPTHS_CM = (10, 30, 60)


def create_soil_event(timestamp: datetime, sequence: int) -> dict:
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    if sequence < 0:
        raise ValueError("sequence must not be negative")

    timestamp_utc = timestamp.astimezone(timezone.utc).replace(microsecond=0)
    base_moisture = 34.0 - (sequence % 20) * 0.1
    depth_readings = [
        {
            "depth_cm": depth,
            "moisture_pct": round(base_moisture - index * 2.0, 1),
            "soil_temp_c": round(22.0 + index * 0.7 + (sequence % 5) * 0.1, 1),
        }
        for index, depth in enumerate(SOIL_DEPTHS_CM)
    ]

    return {
        "schema_version": 1,
        "device_id": "SOIL-B01-01",
        "device_type": "soil_sensor",
        "zone_id": "BLOK-01",
        "timestamp": timestamp_utc.isoformat().replace("+00:00", "Z"),
        "data": {"depth_readings": depth_readings},
    }
