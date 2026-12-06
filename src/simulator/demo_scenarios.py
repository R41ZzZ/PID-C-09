from __future__ import annotations

from simulator.fleet import BLOCK_IDS, SCHEMA_VERSION


DEMO_SOIL_ALERT_TIMESTAMP = "2026-12-01T09:25:00Z"
DEMO_WATERMARK_CLOSE_TIMESTAMP = "2026-12-04T17:15:00Z"


def build_demo_signature_events(
    alert_timestamp: str | None = None,
) -> list[dict[str, object]]:
    """Build deterministic telemetry to demonstrate active soil alerts and all three daily water-balance statuses in live Spark/Grafana."""
    events: list[dict[str, object]] = []
    soil_alert_ts = alert_timestamp or DEMO_SOIL_ALERT_TIMESTAMP

    # 1. Active soil moisture alerts (+10m ahead of DEFAULT_LIVE_START so live stream stays inside 10m watermark while keeping [09:25, 09:30) pure for 10 full minutes)
    for slot, delta in (("A", -0.2), ("B", 0.2)):
        events.append(
            {
                "schema_version": SCHEMA_VERSION,
                "device_id": f"SOIL-BLK-03-{slot}",
                "device_type": "soil_sensor",
                "zone_id": "BLK-03",
                "timestamp": soil_alert_ts,
                "data": {
                    "depth_readings": [
                        {
                            "depth_cm": 10,
                            "moisture_pct": round(11.8 + delta, 1),
                            "soil_temp_c": 27.6,
                        },
                        {
                            "depth_cm": 30,
                            "moisture_pct": 23.5,
                            "soil_temp_c": 25.1,
                        },
                        {
                            "depth_cm": 60,
                            "moisture_pct": 28.2,
                            "soil_temp_c": 23.9,
                        },
                    ]
                },
            }
        )
        events.append(
            {
                "schema_version": SCHEMA_VERSION,
                "device_id": f"SOIL-BLK-04-{slot}",
                "device_type": "soil_sensor",
                "zone_id": "BLK-04",
                "timestamp": soil_alert_ts,
                "data": {
                    "depth_readings": [
                        {
                            "depth_cm": 10,
                            "moisture_pct": 33.0,
                            "soil_temp_c": 26.8,
                        },
                        {
                            "depth_cm": 30,
                            "moisture_pct": 36.2,
                            "soil_temp_c": 24.9,
                        },
                        {
                            "depth_cm": 60,
                            "moisture_pct": round(47.6 + delta, 1),
                            "soil_temp_c": 23.4,
                        },
                    ]
                },
            }
        )

    # 2. Three WIB local calendar days (2026-12-02, 2026-12-03, 2026-12-04):
    # - Day 1 (2026-12-02 WIB): dry (~6 mm ET0 <= 10 mm threshold) -> not_needed
    # - Day 2 (2026-12-03 WIB): dry (cumulative deficit ~12 mm > 10 mm, rain=0) -> recommended
    # - Day 3 (2026-12-04 WIB): WEATHER-01 (BLK-01..03) has rain=1.5 mm -> deferred_rain;
    #   WEATHER-02 (BLK-04..06) stays dry (rain=0) -> recommended
    daily_schedule = (
        # (morning_utc, midday_utc, weather1_rain_mm, weather2_rain_mm)
        ("2026-12-01T22:00:00Z", "2026-12-02T06:00:00Z", 0.0, 0.0),
        ("2026-12-02T22:00:00Z", "2026-12-03T06:00:00Z", 0.0, 0.0),
        ("2026-12-03T22:00:00Z", "2026-12-04T06:00:00Z", 1.5, 0.0),
    )

    for morning_utc, midday_utc, rain_w1, rain_w2 in daily_schedule:
        for station_id, afternoon_rain in (
            ("WEATHER-01", rain_w1),
            ("WEATHER-02", rain_w2),
        ):
            events.append(
                _weather_event(
                    station_id=station_id,
                    timestamp=morning_utc,
                    air_temp_c=21.0,
                    humidity_pct=84.0,
                    wind_ms=1.2,
                    rain_mm=0.0,
                    solar_wm2=0.0,
                )
            )
            events.append(
                _weather_event(
                    station_id=station_id,
                    timestamp=midday_utc,
                    air_temp_c=35.0,
                    humidity_pct=54.0 if afternoon_rain == 0.0 else 76.0,
                    wind_ms=2.3,
                    rain_mm=afternoon_rain,
                    solar_wm2=810.0 if afternoon_rain == 0.0 else 320.0,
                )
            )
        for block_id in BLOCK_IDS:
            events.append(
                {
                    "schema_version": SCHEMA_VERSION,
                    "device_id": f"VALVE-{block_id}",
                    "device_type": "irrigation_valve",
                    "zone_id": block_id,
                    "timestamp": midday_utc,
                    "data": {
                        "valve_open": False,
                        "flow_lpm": 0.0,
                    },
                }
            )

    # 3. Closing tick on 2026-12-05 00:15 WIB (2026-12-04T17:15:00Z) so Spark append-mode 10m watermark finalizes all 3 days
    for station_id in ("WEATHER-01", "WEATHER-02"):
        events.append(
            _weather_event(
                station_id=station_id,
                timestamp=DEMO_WATERMARK_CLOSE_TIMESTAMP,
                air_temp_c=23.5,
                humidity_pct=82.0,
                wind_ms=1.1,
                rain_mm=0.0,
                solar_wm2=0.0,
            )
        )

    return events


def _weather_event(
    station_id: str,
    timestamp: str,
    air_temp_c: float,
    humidity_pct: float,
    wind_ms: float,
    rain_mm: float,
    solar_wm2: float,
) -> dict[str, object]:
    return {
        "schema_version": SCHEMA_VERSION,
        "device_id": station_id,
        "device_type": "weather_station",
        "zone_id": "FARM",
        "timestamp": timestamp,
        "data": {
            "air_temp_c": air_temp_c,
            "humidity_pct": humidity_pct,
            "wind_ms": wind_ms,
            "rain_mm": rain_mm,
            "solar_wm2": solar_wm2,
        },
    }
