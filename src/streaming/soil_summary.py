import json
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite


@dataclass(frozen=True)
class SoilWindowSummary:
    zone_id: str
    depth_cm: int
    window_start: datetime
    window_end: datetime
    avg_moisture_pct: float | None
    avg_soil_temp_c: float | None


@dataclass
class _Measurements:
    moisture_sum: float = 0.0
    moisture_count: int = 0
    temperature_sum: float = 0.0
    temperature_count: int = 0

    def add(self, moisture: float | None, temperature: float | None) -> None:
        if moisture is not None:
            self.moisture_sum += moisture
            self.moisture_count += 1
        if temperature is not None:
            self.temperature_sum += temperature
            self.temperature_count += 1


def summarize_soil_events(events: Iterable[bytes]) -> list[SoilWindowSummary]:
    measurements_by_probe: defaultdict[
        tuple[str, str, int, datetime], _Measurements
    ] = defaultdict(_Measurements)

    for payload in events:
        event = _load_event(payload)
        if event["device_type"] != "soil_sensor":
            continue

        device_id = event.get("device_id")
        if not isinstance(device_id, str) or not device_id.strip():
            raise ValueError("Soil event must contain a non-empty device_id")

        zone_id = event.get("zone_id")
        if not isinstance(zone_id, str) or not zone_id.strip():
            raise ValueError("Soil event must contain a non-empty zone_id")

        timestamp = _parse_timestamp(event.get("timestamp"))
        window_start = timestamp.replace(
            minute=(timestamp.minute // 5) * 5,
            second=0,
            microsecond=0,
        )

        data = event.get("data")
        if not isinstance(data, dict):
            raise ValueError("Soil event data must be an object")

        readings = data.get("depth_readings")
        if not isinstance(readings, list):
            raise ValueError("Soil event must contain depth_readings")

        for reading in readings:
            if not isinstance(reading, dict):
                raise ValueError("Each depth reading must be an object")

            depth_cm = reading.get("depth_cm")
            if isinstance(depth_cm, bool) or not isinstance(depth_cm, int):
                raise ValueError("Depth reading must contain an integer depth_cm")

            moisture = _measurement(reading.get("moisture_pct"), "moisture_pct")
            temperature = _measurement(reading.get("soil_temp_c"), "soil_temp_c")
            measurements_by_probe[
                (zone_id, device_id, depth_cm, window_start)
            ].add(
                moisture,
                temperature,
            )

    measurements_by_window: defaultdict[
        tuple[str, int, datetime], _Measurements
    ] = defaultdict(_Measurements)
    for probe_key, values in measurements_by_probe.items():
        zone_id, _, depth_cm, window_start = probe_key
        avg_moisture = (
            values.moisture_sum / values.moisture_count
            if values.moisture_count
            else None
        )
        avg_temperature = (
            values.temperature_sum / values.temperature_count
            if values.temperature_count
            else None
        )
        measurements_by_window[(zone_id, depth_cm, window_start)].add(
            avg_moisture,
            avg_temperature,
        )

    return [
        SoilWindowSummary(
            zone_id=zone_id,
            depth_cm=depth_cm,
            window_start=window_start,
            window_end=window_start + timedelta(minutes=5),
            avg_moisture_pct=(
                values.moisture_sum / values.moisture_count
                if values.moisture_count
                else None
            ),
            avg_soil_temp_c=(
                values.temperature_sum / values.temperature_count
                if values.temperature_count
                else None
            ),
        )
        for (zone_id, depth_cm, window_start), values in sorted(
            measurements_by_window.items()
        )
    ]


def _load_event(payload: bytes) -> dict[str, object]:
    try:
        event = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ValueError("Telemetry payload must be valid JSON") from error

    if not isinstance(event, dict):
        raise ValueError("Telemetry payload must contain a JSON object")

    device_type = event.get("device_type")
    if not isinstance(device_type, str) or not device_type:
        raise ValueError("Telemetry event must contain a device_type")
    return event


def _parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Soil event timestamp must be a string")

    timestamp_text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        timestamp = datetime.fromisoformat(timestamp_text)
    except ValueError as error:
        raise ValueError("Soil event timestamp must be ISO 8601") from error

    if timestamp.utcoffset() is None:
        raise ValueError("Soil event timestamp must include a timezone")
    return timestamp.astimezone(timezone.utc)


def _measurement(value: object, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a number or null")

    measurement = float(value)
    if not isfinite(measurement):
        raise ValueError(f"{field} must be finite")
    return measurement
