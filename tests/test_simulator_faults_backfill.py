import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from simulator.faults import FaultConfig, FaultInjector
from simulator.fleet import FarmSimulation
from simulator.runner import build_backfill_timestamps, run_backfill_to_files
from quality.soil_validation import (
    SOIL_MOISTURE_MAX_PCT,
    SOIL_MOISTURE_MIN_PCT,
    SOIL_TEMP_MAX_C,
    SOIL_TEMP_MIN_C,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
ALLOWED_ENVELOPE_KEYS = {
    "schema_version",
    "device_id",
    "device_type",
    "zone_id",
    "timestamp",
    "data",
}
ALLOWED_SOIL_READING_KEYS = {"depth_cm", "moisture_pct", "soil_temp_c"}
ALLOWED_WEATHER_KEYS = {
    "air_temp_c",
    "humidity_pct",
    "wind_ms",
    "rain_mm",
    "solar_wm2",
}
ALLOWED_VALVE_KEYS = {"valve_open", "flow_lpm"}


class SimulatorFaultsAndBackfillTests(unittest.TestCase):
    def test_injects_three_fault_types_without_markers_and_matches_manifest_counts(
        self,
    ) -> None:
        simulation = FarmSimulation(seed=42)
        injector = FaultInjector(
            seed=42,
            run_id="run-test-001",
            config=FaultConfig(
                null_rate=0.08,
                impossible_rate=0.08,
                timestamp_rate=0.08,
            ),
        )

        emitted: list[dict[str, object]] = []
        base_time = datetime(2026, 11, 24, 0, 0, 0, tzinfo=timezone.utc)
        for minute in range(50):
            clean_batch = simulation.step(
                base_time.replace(minute=minute % 60)
            )
            for clean_event in clean_batch:
                emitted.append(injector.apply(clean_event))

        manifest = injector.build_manifest(mode="backfill")
        counts = manifest["counts_by_fault_type"]
        self.assertEqual(manifest["run_id"], "run-test-001")
        self.assertEqual(manifest["total_events"], 1000)
        self.assertGreater(counts["null_measurement"], 0)
        self.assertGreater(counts["impossible_value"], 0)
        self.assertGreater(counts["inconsistent_timestamp"], 0)

        observed_nulls = 0
        observed_impossible = 0
        observed_bad_timestamps = 0

        for event in emitted:
            self.assertEqual(set(event), ALLOWED_ENVELOPE_KEYS)
            timestamp_value = event["timestamp"]
            if not (
                isinstance(timestamp_value, str)
                and timestamp_value.endswith("Z")
                and "T" in timestamp_value
            ):
                observed_bad_timestamps += 1

            device_type = event["device_type"]
            data = event["data"]
            assert isinstance(data, dict)

            if device_type == "soil_sensor":
                readings = data["depth_readings"]
                assert isinstance(readings, list)
                for reading in readings:
                    self.assertEqual(set(reading), ALLOWED_SOIL_READING_KEYS)
                if any(
                    reading["moisture_pct"] is None
                    or reading["soil_temp_c"] is None
                    for reading in readings
                ):
                    observed_nulls += 1
                if any(
                    (
                        isinstance(reading["moisture_pct"], (int, float))
                        and not (
                            SOIL_MOISTURE_MIN_PCT
                            <= float(reading["moisture_pct"])
                            <= SOIL_MOISTURE_MAX_PCT
                        )
                    )
                    or (
                        isinstance(reading["soil_temp_c"], (int, float))
                        and not (
                            SOIL_TEMP_MIN_C
                            <= float(reading["soil_temp_c"])
                            <= SOIL_TEMP_MAX_C
                        )
                    )
                    for reading in readings
                ):
                    observed_impossible += 1

            elif device_type == "weather_station":
                self.assertEqual(set(data), ALLOWED_WEATHER_KEYS)
                if any(value is None for value in data.values()):
                    observed_nulls += 1
                if (
                    (
                        data["humidity_pct"] is not None
                        and not (0.0 <= float(data["humidity_pct"]) <= 100.0)
                    )
                    or (
                        data["solar_wm2"] is not None
                        and float(data["solar_wm2"]) < 0.0
                    )
                    or (
                        data["air_temp_c"] is not None
                        and not (-20.0 <= float(data["air_temp_c"]) <= 60.0)
                    )
                ):
                    observed_impossible += 1

            elif device_type == "irrigation_valve":
                self.assertEqual(set(data), ALLOWED_VALVE_KEYS)
                if data["flow_lpm"] is None:
                    observed_nulls += 1
                elif float(data["flow_lpm"]) < 0.0:
                    observed_impossible += 1

        self.assertEqual(observed_nulls, counts["null_measurement"])
        self.assertEqual(observed_impossible, counts["impossible_value"])
        self.assertEqual(
            observed_bad_timestamps,
            counts["inconsistent_timestamp"],
        )

    def test_builds_seven_day_minute_schedule_and_writes_backfill_manifest(
        self,
    ) -> None:
        seven_day_timestamps = build_backfill_timestamps(
            start_time=datetime(2026, 11, 24, 0, 0, 0, tzinfo=timezone.utc),
            days=7,
        )
        self.assertEqual(len(seven_day_timestamps), 7 * 24 * 60)
        self.assertEqual(
            seven_day_timestamps[-1] - seven_day_timestamps[0],
            (seven_day_timestamps[1] - seven_day_timestamps[0]) * (10080 - 1),
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = Path(temp_dir) / "backfill.jsonl"
            manifest_path = Path(temp_dir) / "manifest.json"
            summary = run_backfill_to_files(
                output_path=output_path,
                manifest_path=manifest_path,
                seed=42,
                run_id="backfill-1d-test",
                start_time=datetime(2026, 11, 24, 0, 0, 0, tzinfo=timezone.utc),
                days=1,
                fault_config=FaultConfig(
                    null_rate=0.01,
                    impossible_rate=0.01,
                    timestamp_rate=0.01,
                ),
            )

            with output_path.open("r", encoding="utf-8") as handle:
                line_count = sum(1 for _ in handle)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        self.assertEqual(line_count, 24 * 60 * 20)
        self.assertEqual(summary["total_events"], 28800)
        self.assertEqual(manifest["total_events"], 28800)
        self.assertEqual(manifest["run_id"], "backfill-1d-test")

    def test_cli_supports_live_batch_iterations_with_manifest_output(
        self,
    ) -> None:
        environment = os.environ.copy()
        source_path = str(REPOSITORY_ROOT / "src")
        environment["PYTHONPATH"] = os.pathsep.join(
            filter(None, (source_path, environment.get("PYTHONPATH")))
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            manifest_path = Path(temp_dir) / "live_manifest.json"
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "simulator",
                    "--mode",
                    "live",
                    "--seed",
                    "42",
                    "--run-id",
                    "live-cli-test",
                    "--iterations",
                    "2",
                    "--interval-seconds",
                    "0",
                    "--manifest",
                    str(manifest_path),
                ],
                cwd=REPOSITORY_ROOT,
                env=environment,
                check=False,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(result.returncode, 0, msg=result.stderr)
            lines = result.stdout.splitlines()
            self.assertEqual(len(lines), 40)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(manifest["total_events"], 40)
            self.assertEqual(manifest["run_id"], "live-cli-test")


if __name__ == "__main__":
    unittest.main()
