from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


WIB_TIMEZONE = timezone(timedelta(hours=7))
SCHEMA_VERSION = "1.0"
SOIL_DEPTHS_CM = (10, 30, 60)

BLOCK_IDS = (
    "BLK-01",
    "BLK-02",
    "BLK-03",
    "BLK-04",
    "BLK-05",
    "BLK-06",
)

BLOCK_TO_WEATHER_STATION = {
    "BLK-01": "WEATHER-01",
    "BLK-02": "WEATHER-01",
    "BLK-03": "WEATHER-01",
    "BLK-04": "WEATHER-02",
    "BLK-05": "WEATHER-02",
    "BLK-06": "WEATHER-02",
}

BLOCK_INITIAL_MOISTURE = {
    "BLK-01": {10: 31.5, 30: 35.0, 60: 38.0},
    "BLK-02": {10: 29.0, 30: 33.5, 60: 36.8},
    "BLK-03": {10: 19.5, 30: 24.0, 60: 28.5},
    "BLK-04": {10: 33.0, 30: 36.2, 60: 39.1},
    "BLK-05": {10: 27.5, 30: 31.8, 60: 35.4},
    "BLK-06": {10: 30.0, 30: 34.2, 60: 37.5},
}

BLOCK_DRAINAGE_FACTOR = {
    "BLK-01": 1.00,
    "BLK-02": 1.08,
    "BLK-03": 1.35,
    "BLK-04": 0.92,
    "BLK-05": 1.12,
    "BLK-06": 1.02,
}


@dataclass(frozen=True)
class DeviceSpec:
    device_id: str
    device_type: str
    zone_id: str
    block_id: str | None = None
    probe_slot: str | None = None


def build_default_fleet() -> tuple[DeviceSpec, ...]:
    devices: list[DeviceSpec] = []
    for block_id in BLOCK_IDS:
        for slot in ("A", "B"):
            devices.append(
                DeviceSpec(
                    device_id=f"SOIL-{block_id}-{slot}",
                    device_type="soil_sensor",
                    zone_id=block_id,
                    block_id=block_id,
                    probe_slot=slot,
                )
            )
    for station_id in ("WEATHER-01", "WEATHER-02"):
        devices.append(
            DeviceSpec(
                device_id=station_id,
                device_type="weather_station",
                zone_id="FARM",
            )
        )
    for block_id in BLOCK_IDS:
        devices.append(
            DeviceSpec(
                device_id=f"VALVE-{block_id}",
                device_type="irrigation_valve",
                zone_id=block_id,
                block_id=block_id,
            )
        )
    return tuple(devices)


class FarmSimulation:
    def __init__(self, seed: int = 42) -> None:
        self._rng = random.Random(seed)
        self._fleet = build_default_fleet()
        self._moisture_by_block: dict[str, dict[int, float]] = {
            block_id: depths.copy()
            for block_id, depths in BLOCK_INITIAL_MOISTURE.items()
        }
        self._probe_offsets: dict[str, dict[int, float]] = {
            spec.device_id: {
                depth: (-0.35 if spec.probe_slot == "A" else 0.35)
                for depth in SOIL_DEPTHS_CM
            }
            for spec in self._fleet
            if spec.device_type == "soil_sensor"
        }
        self._last_timestamp: datetime | None = None

    @property
    def fleet(self) -> tuple[DeviceSpec, ...]:
        return self._fleet

    def step(
        self,
        timestamp: datetime,
        force_irrigation_blocks: set[str] | None = None,
    ) -> list[dict[str, object]]:
        utc_ts = (
            timestamp.replace(tzinfo=timezone.utc)
            if timestamp.tzinfo is None
            else timestamp.astimezone(timezone.utc)
        )
        local_ts = utc_ts.astimezone(WIB_TIMEZONE)
        dt_minutes = self._elapsed_minutes(utc_ts)
        self._last_timestamp = utc_ts

        forced_blocks = force_irrigation_blocks or set()
        weather_by_station = {
            station_id: self._generate_weather(station_id, local_ts)
            for station_id in ("WEATHER-01", "WEATHER-02")
        }

        valve_by_block: dict[str, dict[str, object]] = {}
        for block_id in BLOCK_IDS:
            station_id = BLOCK_TO_WEATHER_STATION[block_id]
            station_weather = weather_by_station[station_id]
            rain_mm = float(station_weather["rain_mm"])  # type: ignore[arg-type]
            solar_wm2 = float(station_weather["solar_wm2"])  # type: ignore[arg-type]
            air_temp_c = float(station_weather["air_temp_c"])  # type: ignore[arg-type]

            valve_open = self._should_open_valve(
                block_id,
                local_ts,
                rain_mm,
                forced_blocks,
            )
            flow_lpm = (
                round(22.0 + self._rng.uniform(-1.2, 1.2), 2)
                if valve_open
                else 0.0
            )
            valve_by_block[block_id] = {
                "valve_open": valve_open,
                "flow_lpm": flow_lpm,
            }
            self._advance_block_moisture(
                block_id=block_id,
                dt_minutes=dt_minutes,
                solar_wm2=solar_wm2,
                air_temp_c=air_temp_c,
                rain_mm=rain_mm,
                valve_open=valve_open,
            )

        iso_timestamp = utc_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        events: list[dict[str, object]] = []
        for spec in self._fleet:
            if spec.device_type == "soil_sensor":
                assert spec.block_id is not None
                station_weather = weather_by_station[
                    BLOCK_TO_WEATHER_STATION[spec.block_id]
                ]
                air_temp_c = float(station_weather["air_temp_c"])  # type: ignore[arg-type]
                data: dict[str, object] = {
                    "depth_readings": self._build_soil_readings(
                        spec.device_id,
                        spec.block_id,
                        air_temp_c,
                    )
                }
            elif spec.device_type == "weather_station":
                data = weather_by_station[spec.device_id].copy()
            else:
                assert spec.block_id is not None
                data = valve_by_block[spec.block_id].copy()

            events.append(
                {
                    "schema_version": SCHEMA_VERSION,
                    "device_id": spec.device_id,
                    "device_type": spec.device_type,
                    "zone_id": spec.zone_id,
                    "timestamp": iso_timestamp,
                    "data": data,
                }
            )

        return events

    def _elapsed_minutes(self, current_utc: datetime) -> float:
        if self._last_timestamp is None:
            return 1.0
        delta_seconds = (current_utc - self._last_timestamp).total_seconds()
        if delta_seconds <= 0:
            return 1.0 / 60.0
        return min(60.0, delta_seconds / 60.0)

    def _generate_weather(
        self,
        station_id: str,
        local_ts: datetime,
    ) -> dict[str, object]:
        hour_decimal = (
            local_ts.hour + local_ts.minute / 60.0 + local_ts.second / 3600.0
        )
        station_bias = 0.0 if station_id == "WEATHER-01" else 0.4

        is_rain_window = (
            local_ts.toordinal() % 3 == 0 and 14.0 <= hour_decimal < 15.25
        )
        if 6.0 <= hour_decimal <= 18.0:
            sun_angle = math.pi * (hour_decimal - 6.0) / 12.0
            cloud_factor = 0.35 if is_rain_window else 1.0
            solar_wm2 = max(
                0.0,
                round(
                    840.0 * math.sin(sun_angle) * cloud_factor
                    + self._rng.uniform(-12.0, 12.0),
                    1,
                ),
            )
        else:
            solar_wm2 = 0.0

        temp_wave = math.sin(2.0 * math.pi * (hour_decimal - 8.5) / 24.0)
        cooling = -2.2 if is_rain_window else 0.0
        air_temp_c = round(
            27.2
            + 4.8 * temp_wave
            + station_bias
            + cooling
            + self._rng.uniform(-0.25, 0.25),
            1,
        )

        humidity_pct = round(
            min(
                98.0,
                max(
                    42.0,
                    74.0
                    - 18.0 * temp_wave
                    + (14.0 if is_rain_window else 0.0)
                    + self._rng.uniform(-1.2, 1.2),
                ),
            ),
            1,
        )
        wind_ms = round(
            max(
                0.2,
                1.6
                + (0.9 if 11.0 <= hour_decimal <= 16.0 else 0.0)
                + self._rng.uniform(-0.3, 0.4),
            ),
            2,
        )
        rain_mm = (
            round(0.25 + self._rng.uniform(0.05, 0.25), 2)
            if is_rain_window
            else 0.0
        )

        return {
            "air_temp_c": air_temp_c,
            "humidity_pct": humidity_pct,
            "wind_ms": wind_ms,
            "rain_mm": rain_mm,
            "solar_wm2": solar_wm2,
        }

    def _should_open_valve(
        self,
        block_id: str,
        local_ts: datetime,
        rain_mm: float,
        forced_blocks: set[str],
    ) -> bool:
        if block_id in forced_blocks:
            return True
        if rain_mm > 0.0:
            return False
        top_moisture = self._moisture_by_block[block_id][10]
        in_morning_slot = local_ts.hour == 6 and 10 <= local_ts.minute < 25
        if in_morning_slot and top_moisture < 27.0:
            return True
        if top_moisture < 13.8 and local_ts.hour in (6, 17):
            return True
        return False

    def _advance_block_moisture(
        self,
        block_id: str,
        dt_minutes: float,
        solar_wm2: float,
        air_temp_c: float,
        rain_mm: float,
        valve_open: bool,
    ) -> None:
        drainage = BLOCK_DRAINAGE_FACTOR[block_id]
        evap_base = (
            0.004 + 0.018 * (solar_wm2 / 850.0) + 0.0012 * max(0.0, air_temp_c - 24.0)
        ) * drainage

        infiltration = 0.0
        if valve_open:
            infiltration += 0.55
        if rain_mm > 0.0:
            infiltration += rain_mm * 0.95

        depths = self._moisture_by_block[block_id]
        depth_weights = {
            10: (1.00, 1.00),
            30: (0.52, 0.58),
            60: (0.25, 0.30),
        }
        for depth_cm, (loss_weight, gain_weight) in depth_weights.items():
            delta = (
                infiltration * gain_weight - evap_base * loss_weight
            ) * dt_minutes
            depths[depth_cm] = min(
                48.0,
                max(10.5, depths[depth_cm] + delta),
            )

    def _build_soil_readings(
        self,
        device_id: str,
        block_id: str,
        air_temp_c: float,
    ) -> list[dict[str, object]]:
        depths = self._moisture_by_block[block_id]
        offsets = self._probe_offsets[device_id]
        damping_by_depth = {10: 0.62, 30: 0.32, 60: 0.14}
        base_temp_by_depth = {10: 24.5, 30: 23.8, 60: 23.2}

        readings: list[dict[str, object]] = []
        for depth_cm in SOIL_DEPTHS_CM:
            moisture = round(
                depths[depth_cm]
                + offsets[depth_cm]
                + self._rng.uniform(-0.15, 0.15),
                1,
            )
            soil_temp = round(
                base_temp_by_depth[depth_cm]
                + damping_by_depth[depth_cm] * (air_temp_c - 26.5)
                + self._rng.uniform(-0.12, 0.12),
                1,
            )
            readings.append(
                {
                    "depth_cm": depth_cm,
                    "moisture_pct": moisture,
                    "soil_temp_c": soil_temp,
                }
            )
        return readings
