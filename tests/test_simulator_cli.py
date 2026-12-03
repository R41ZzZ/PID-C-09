import json
import os
from pathlib import Path
import subprocess
import sys
import unittest


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class SimulatorCliTests(unittest.TestCase):
    def run_simulator(self) -> dict:
        environment = os.environ.copy()
        source_path = str(REPOSITORY_ROOT / "src")
        environment["PYTHONPATH"] = os.pathsep.join(
            filter(None, (source_path, environment.get("PYTHONPATH")))
        )
        result = subprocess.run(
            [sys.executable, "-m", "simulator", "--seed", "42"],
            cwd=REPOSITORY_ROOT,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            self.fail(result.stderr)

        output_lines = result.stdout.splitlines()
        if len(output_lines) != 1:
            self.fail(f"Expected one event line, got {len(output_lines)}")
        return json.loads(output_lines[0])

    def test_emits_one_repeatable_soil_event_using_the_shared_contract(self) -> None:
        event = self.run_simulator()

        self.assertEqual(event, self.run_simulator())
        self.assertEqual(
            set(event),
            {"schema_version", "device_id", "device_type", "zone_id", "timestamp", "data"},
        )
        self.assertEqual(event["schema_version"], "1.0")
        self.assertEqual(event["device_id"], "SOIL-BLK-01-A")
        self.assertEqual(event["device_type"], "soil_sensor")
        self.assertEqual(event["zone_id"], "BLK-01")
        self.assertEqual(event["timestamp"], "2026-12-01T09:15:02Z")
        self.assertEqual(
            [reading["depth_cm"] for reading in event["data"]["depth_readings"]],
            [10, 30, 60],
        )
        for reading in event["data"]["depth_readings"]:
            self.assertEqual(
                set(reading), {"depth_cm", "moisture_pct", "soil_temp_c"}
            )
            self.assertIsInstance(reading["moisture_pct"], float)
            self.assertIsInstance(reading["soil_temp_c"], float)


if __name__ == "__main__":
    unittest.main()
