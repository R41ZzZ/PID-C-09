import json
import unittest
from datetime import datetime, timedelta, timezone

from bridge.routing import route_event_to_kafka
from simulator.fleet import FarmSimulation


class SimulatorFleetTests(unittest.TestCase):
    def test_emits_twenty_valid_events_across_all_three_device_types(
        self,
    ) -> None:
        simulation = FarmSimulation(seed=42)
        events = simulation.step(
            datetime(2026, 12, 1, 6, 0, 0, tzinfo=timezone.utc)
        )

        self.assertEqual(len(events), 20)
        by_type: dict[str, list[dict[str, object]]] = {}
        for event in events:
            self.assertEqual(
                set(event),
                {
                    "schema_version",
                    "device_id",
                    "device_type",
                    "zone_id",
                    "timestamp",
                    "data",
                },
            )
            self.assertEqual(event["schema_version"], "1.0")
            topic, key, _value = route_event_to_kafka(
                json.dumps(event).encode("utf-8")
            )
            self.assertEqual(topic, "pidc3b.telemetry.v1")
            self.assertEqual(key, str(event["device_id"]).encode("utf-8"))
            by_type.setdefault(str(event["device_type"]), []).append(event)

        self.assertEqual(len(by_type["soil_sensor"]), 12)
        self.assertEqual(len(by_type["weather_station"]), 2)
        self.assertEqual(len(by_type["irrigation_valve"]), 6)

        weather_sample = by_type["weather_station"][0]
        self.assertEqual(weather_sample["zone_id"], "FARM")
        self.assertEqual(
            set(weather_sample["data"]),  # type: ignore[arg-type]
            {"air_temp_c", "humidity_pct", "wind_ms", "rain_mm", "solar_wm2"},
        )

        valve_sample = by_type["irrigation_valve"][0]
        self.assertEqual(
            set(valve_sample["data"]),  # type: ignore[arg-type]
            {"valve_open", "flow_lpm"},
        )

    def test_exhibits_diurnal_weather_cycle_and_moisture_recovery_after_water(
        self,
    ) -> None:
        simulation = FarmSimulation(seed=42)
        midnight_wib = datetime(2026, 12, 1, 17, 0, 0, tzinfo=timezone.utc)
        midday_wib = datetime(2026, 12, 2, 6, 0, 0, tzinfo=timezone.utc)

        night_events = simulation.step(midnight_wib)
        day_events = simulation.step(midday_wib)

        night_weather = next(
            e["data"]
            for e in night_events
            if e["device_id"] == "WEATHER-01"
        )
        day_weather = next(
            e["data"]
            for e in day_events
            if e["device_id"] == "WEATHER-01"
        )
        self.assertEqual(night_weather["solar_wm2"], 0.0)  # type: ignore[index]
        self.assertGreater(day_weather["solar_wm2"], 500.0)  # type: ignore[index]
        self.assertGreater(
            day_weather["air_temp_c"],  # type: ignore[index]
            night_weather["air_temp_c"],  # type: ignore[index]
        )

        dry_sim = FarmSimulation(seed=7)
        start_time = datetime(2026, 12, 1, 3, 0, 0, tzinfo=timezone.utc)
        first_batch = dry_sim.step(start_time)
        initial_moisture = self._probe_10cm_moisture(
            first_batch, "SOIL-BLK-01-A"
        )
        for minute_offset in range(1, 181):
            batch = dry_sim.step(start_time + timedelta(minutes=minute_offset))
        dried_moisture = self._probe_10cm_moisture(batch, "SOIL-BLK-01-A")
        self.assertLess(dried_moisture, initial_moisture)

        irrigated_batch = dry_sim.step(
            start_time + timedelta(minutes=181),
            force_irrigation_blocks={"BLK-01"},
        )
        recovered_moisture = self._probe_10cm_moisture(
            irrigated_batch, "SOIL-BLK-01-A"
        )
        self.assertGreater(recovered_moisture, dried_moisture)

    def test_is_deterministic_for_the_same_seed(self) -> None:
        timestamps = [
            datetime(2026, 12, 1, 9, 15, second, tzinfo=timezone.utc)
            for second in range(3)
        ]
        first = [FarmSimulation(seed=99).step(ts) for ts in timestamps]
        second = [FarmSimulation(seed=99).step(ts) for ts in timestamps]
        self.assertEqual(first, second)

    @staticmethod
    def _probe_10cm_moisture(
        events: list[dict[str, object]],
        device_id: str,
    ) -> float:
        event = next(item for item in events if item["device_id"] == device_id)
        readings = event["data"]["depth_readings"]  # type: ignore[index]
        depth_10 = next(r for r in readings if r["depth_cm"] == 10)
        return float(depth_10["moisture_pct"])


if __name__ == "__main__":
    unittest.main()
