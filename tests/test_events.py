import unittest
from datetime import datetime, timezone

from simulator.events import create_soil_event


class SoilEventTests(unittest.TestCase):
    def setUp(self):
        self.timestamp = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

    def test_builds_versioned_soil_event_for_all_three_depths(self):
        event = create_soil_event(self.timestamp, sequence=0)

        self.assertEqual(
            set(event),
            {"schema_version", "device_id", "device_type", "zone_id", "timestamp", "data"},
        )
        self.assertEqual(event["schema_version"], 1)
        self.assertEqual(event["device_id"], "SOIL-B01-01")
        self.assertEqual(event["device_type"], "soil_sensor")
        self.assertEqual(event["zone_id"], "BLOK-01")
        self.assertEqual(event["timestamp"], "2026-12-01T08:00:00Z")
        self.assertEqual(
            [reading["depth_cm"] for reading in event["data"]["depth_readings"]],
            [10, 30, 60],
        )
        for reading in event["data"]["depth_readings"]:
            self.assertIn("moisture_pct", reading)
            self.assertIn("soil_temp_c", reading)
            self.assertGreaterEqual(reading["moisture_pct"], 0)
            self.assertLessEqual(reading["moisture_pct"], 100)

    def test_same_sequence_and_time_produce_same_measurements(self):
        first = create_soil_event(self.timestamp, sequence=7)
        second = create_soil_event(self.timestamp, sequence=7)

        self.assertEqual(first, second)

    def test_rejects_timestamp_without_timezone(self):
        with self.assertRaises(ValueError):
            create_soil_event(datetime(2026, 12, 1, 8, 0), sequence=0)


if __name__ == "__main__":
    unittest.main()
