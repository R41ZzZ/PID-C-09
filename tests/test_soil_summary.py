import json
import unittest
from datetime import datetime, timezone

from streaming.soil_summary import summarize_soil_events


def soil_event(
    device_id: str,
    timestamp: str,
    readings: list[dict[str, object]],
) -> bytes:
    event = {
        "schema_version": "1.0",
        "device_id": device_id,
        "device_type": "soil_sensor",
        "zone_id": "BLK-01",
        "timestamp": timestamp,
        "data": {"depth_readings": readings},
    }
    return json.dumps(event).encode("utf-8")


class SoilSummaryTests(unittest.TestCase):
    def test_averages_probes_by_depth_in_five_minute_utc_windows(self) -> None:
        events = [
            soil_event(
                "SOIL-BLK-01-A",
                "2026-12-03T16:15:02+07:00",
                [
                    {"depth_cm": 10, "moisture_pct": 30.0, "soil_temp_c": 24.0},
                    {"depth_cm": 30, "moisture_pct": 40.0, "soil_temp_c": 22.0},
                ],
            ),
            soil_event(
                "SOIL-BLK-01-B",
                "2026-12-03T16:19:59+07:00",
                [
                    {"depth_cm": 10, "moisture_pct": 34.0, "soil_temp_c": 26.0},
                    {"depth_cm": 30, "moisture_pct": 38.0, "soil_temp_c": 24.0},
                ],
            ),
            soil_event(
                "SOIL-BLK-01-A",
                "2026-12-03T16:20:00+07:00",
                [{"depth_cm": 10, "moisture_pct": 50.0, "soil_temp_c": 27.0}],
            ),
        ]

        summaries = summarize_soil_events(events)
        summaries_by_window = {
            (summary.depth_cm, summary.window_start): summary for summary in summaries
        }
        first_window = datetime(2026, 12, 3, 9, 15, tzinfo=timezone.utc)
        second_window = datetime(2026, 12, 3, 9, 20, tzinfo=timezone.utc)

        self.assertEqual(len(summaries), 3)
        self.assertEqual(summaries_by_window[(10, first_window)].zone_id, "BLK-01")
        self.assertEqual(
            summaries_by_window[(10, first_window)].window_end,
            datetime(2026, 12, 3, 9, 20, tzinfo=timezone.utc),
        )
        self.assertEqual(summaries_by_window[(10, first_window)].avg_moisture_pct, 32.0)
        self.assertEqual(summaries_by_window[(10, first_window)].avg_soil_temp_c, 25.0)
        self.assertEqual(summaries_by_window[(30, first_window)].avg_moisture_pct, 39.0)
        self.assertEqual(summaries_by_window[(30, first_window)].avg_soil_temp_c, 23.0)
        self.assertEqual(summaries_by_window[(10, second_window)].avg_moisture_pct, 50.0)
        self.assertEqual(summaries_by_window[(10, second_window)].avg_soil_temp_c, 27.0)

    def test_averages_non_null_fields_and_ignores_other_device_types(self) -> None:
        soil_events = [
            soil_event(
                "SOIL-BLK-01-A",
                "2026-12-03T09:15:00Z",
                [
                    {"depth_cm": 10, "moisture_pct": 30.0, "soil_temp_c": None},
                    {"depth_cm": 10, "moisture_pct": None, "soil_temp_c": 26.0},
                ],
            ),
            json.dumps({"device_type": "weather_station"}).encode("utf-8"),
        ]

        summaries = summarize_soil_events(soil_events)

        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0].avg_moisture_pct, 30.0)
        self.assertEqual(summaries[0].avg_soil_temp_c, 26.0)

    def test_weights_each_probe_equally_when_sample_counts_differ(self) -> None:
        events = [
            soil_event(
                "SOIL-BLK-01-A",
                "2026-12-03T09:15:00Z",
                [{"depth_cm": 10, "moisture_pct": 20.0, "soil_temp_c": 20.0}],
            ),
            soil_event(
                "SOIL-BLK-01-A",
                "2026-12-03T09:16:00Z",
                [{"depth_cm": 10, "moisture_pct": 40.0, "soil_temp_c": 24.0}],
            ),
            soil_event(
                "SOIL-BLK-01-B",
                "2026-12-03T09:16:00Z",
                [{"depth_cm": 10, "moisture_pct": 50.0, "soil_temp_c": 30.0}],
            ),
        ]

        summaries = summarize_soil_events(events)

        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0].avg_moisture_pct, 40.0)
        self.assertEqual(summaries[0].avg_soil_temp_c, 26.0)


if __name__ == "__main__":
    unittest.main()
