from __future__ import annotations

import copy
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


WIB_TIMEZONE = timezone(timedelta(hours=7))


@dataclass(frozen=True)
class FaultConfig:
    null_rate: float = 0.01
    impossible_rate: float = 0.01
    timestamp_rate: float = 0.01

    def __post_init__(self) -> None:
        for name, value in (
            ("null_rate", self.null_rate),
            ("impossible_rate", self.impossible_rate),
            ("timestamp_rate", self.timestamp_rate),
        ):
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be between 0.0 and 1.0")
        if self.null_rate + self.impossible_rate + self.timestamp_rate > 1.0:
            raise ValueError(
                "Sum of fault rates must not exceed 1.0 so fault counts stay unambiguous"
            )


class FaultInjector:
    def __init__(
        self,
        seed: int = 42,
        run_id: str = "pidc3b-run",
        config: FaultConfig | None = None,
    ) -> None:
        self._seed = seed
        self._run_id = run_id
        self._config = config or FaultConfig()
        self._rng = random.Random(seed ^ 0x5A17C3B)
        self._total_events = 0
        self._counts_by_fault_type: dict[str, int] = {
            "null_measurement": 0,
            "impossible_value": 0,
            "inconsistent_timestamp": 0,
        }
        self._timestamp_variant_counts: dict[str, int] = {
            "wib_offset_iso": 0,
            "epoch_seconds": 0,
            "slash_local": 0,
            "unparseable": 0,
        }
        self._counts_by_device_type: dict[str, dict[str, int]] = {
            "soil_sensor": {
                "null_measurement": 0,
                "impossible_value": 0,
                "inconsistent_timestamp": 0,
            },
            "weather_station": {
                "null_measurement": 0,
                "impossible_value": 0,
                "inconsistent_timestamp": 0,
            },
            "irrigation_valve": {
                "null_measurement": 0,
                "impossible_value": 0,
                "inconsistent_timestamp": 0,
            },
        }

    @property
    def run_id(self) -> str:
        return self._run_id

    def apply(self, clean_event: dict[str, object]) -> dict[str, object]:
        self._total_events += 1
        draw = self._rng.random()

        null_cutoff = self._config.null_rate
        impossible_cutoff = null_cutoff + self._config.impossible_rate
        timestamp_cutoff = impossible_cutoff + self._config.timestamp_rate

        if draw >= timestamp_cutoff:
            return copy.deepcopy(clean_event)

        mutated = copy.deepcopy(clean_event)
        device_type = str(mutated["device_type"])

        if draw < null_cutoff:
            self._inject_null(mutated, device_type)
            self._record("null_measurement", device_type)
        elif draw < impossible_cutoff:
            self._inject_impossible_value(mutated, device_type)
            self._record("impossible_value", device_type)
        else:
            variant = self._inject_inconsistent_timestamp(mutated)
            self._timestamp_variant_counts[variant] += 1
            self._record("inconsistent_timestamp", device_type)

        return mutated

    def build_manifest(self, mode: str) -> dict[str, object]:
        return {
            "run_id": self._run_id,
            "mode": mode,
            "seed": self._seed,
            "total_events": self._total_events,
            "configured_rates": {
                "null_measurement": self._config.null_rate,
                "impossible_value": self._config.impossible_rate,
                "inconsistent_timestamp": self._config.timestamp_rate,
            },
            "counts_by_fault_type": self._counts_by_fault_type.copy(),
            "timestamp_variants": self._timestamp_variant_counts.copy(),
            "counts_by_device_type": copy.deepcopy(
                self._counts_by_device_type
            ),
        }

    def _record(self, fault_type: str, device_type: str) -> None:
        self._counts_by_fault_type[fault_type] += 1
        if device_type in self._counts_by_device_type:
            self._counts_by_device_type[device_type][fault_type] += 1

    def _inject_null(
        self,
        event: dict[str, object],
        device_type: str,
    ) -> None:
        data = event["data"]
        assert isinstance(data, dict)
        if device_type == "soil_sensor":
            readings = data["depth_readings"]
            assert isinstance(readings, list)
            chosen_reading = self._rng.choice(readings)
            field = self._rng.choice(("moisture_pct", "soil_temp_c"))
            chosen_reading[field] = None
        elif device_type == "weather_station":
            field = self._rng.choice(
                (
                    "air_temp_c",
                    "humidity_pct",
                    "wind_ms",
                    "rain_mm",
                    "solar_wm2",
                )
            )
            data[field] = None
        else:
            data["flow_lpm"] = None

    def _inject_impossible_value(
        self,
        event: dict[str, object],
        device_type: str,
    ) -> None:
        data = event["data"]
        assert isinstance(data, dict)
        if device_type == "soil_sensor":
            readings = data["depth_readings"]
            assert isinstance(readings, list)
            chosen_reading = self._rng.choice(readings)
            variant = self._rng.choice(
                ("high_moisture", "negative_moisture", "extreme_soil_temp")
            )
            if variant == "high_moisture":
                chosen_reading["moisture_pct"] = 125.0
            elif variant == "negative_moisture":
                chosen_reading["moisture_pct"] = -8.5
            else:
                chosen_reading["soil_temp_c"] = 95.0
        elif device_type == "weather_station":
            variant = self._rng.choice(
                ("high_humidity", "negative_solar", "extreme_air_temp")
            )
            if variant == "high_humidity":
                data["humidity_pct"] = 142.0
            elif variant == "negative_solar":
                data["solar_wm2"] = -45.0
            else:
                data["air_temp_c"] = 88.0
        else:
            data["flow_lpm"] = -15.0

    def _inject_inconsistent_timestamp(
        self,
        event: dict[str, object],
    ) -> str:
        raw_ts = str(event["timestamp"])
        utc_dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        variant = self._rng.choice(
            ("wib_offset_iso", "epoch_seconds", "slash_local", "unparseable")
        )
        if variant == "wib_offset_iso":
            event["timestamp"] = utc_dt.astimezone(WIB_TIMEZONE).isoformat()
        elif variant == "epoch_seconds":
            event["timestamp"] = str(int(utc_dt.timestamp()))
        elif variant == "slash_local":
            event["timestamp"] = utc_dt.astimezone(WIB_TIMEZONE).strftime(
                "%d/%m/%Y %H:%M:%S WIB"
            )
        else:
            event["timestamp"] = "INVALID_TIMESTAMP_PAYLOAD"
        return variant
