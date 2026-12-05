from __future__ import annotations

import unittest
from copy import deepcopy
from datetime import datetime, timezone

from quality.data_quality import (
    process_quality_run,
    persist_quality_run,
)


class DataQualityTests(unittest.TestCase):
    def test_detects_faults_normalizes_and_quarantines_without_mutating_raw(self) -> None:
        raw_documents = [
            {
                "_id": "soil-1",
                "device_id": "SOIL-BLK-01-A",
                "device_type": "soil_sensor",
                "zone_id": "BLK-01",
                "timestamp": "2026-12-01T16:15:02+07:00",
                "data": {
                    "depth_readings": [
                        {
                            "depth_cm": 10,
                            "moisture_pct": None,
                            "soil_temp_c": 24.0,
                        },
                        {
                            "depth_cm": 30,
                            "moisture_pct": 125.0,
                            "soil_temp_c": 23.0,
                        },
                    ]
                },
            },
            {
                "_id": "weather-1",
                "device_id": "WEATHER-01",
                "device_type": "weather_station",
                "zone_id": "FARM",
                "timestamp": "1796116500",
                "data": {
                    "air_temp_c": 30.0,
                    "humidity_pct": 142.0,
                    "wind_ms": 2.0,
                    "rain_mm": 0.0,
                    "solar_wm2": -45.0,
                },
            },
            {
                "_id": "valve-1",
                "device_id": "VALVE-BLK-02",
                "device_type": "irrigation_valve",
                "zone_id": "BLK-02",
                "timestamp": "01/12/2026 23:15:02 WIB",
                "data": {"valve_open": False, "flow_lpm": None},
            },
            {
                "_id": "bad-time",
                "device_id": "SOIL-BLK-03-A",
                "device_type": "soil_sensor",
                "zone_id": "BLK-03",
                "timestamp": "INVALID_TIMESTAMP_PAYLOAD",
                "data": {
                    "depth_readings": [
                        {
                            "depth_cm": 10,
                            "moisture_pct": 32.0,
                            "soil_temp_c": 22.0,
                        }
                    ]
                },
            },
        ]
        raw_before = deepcopy(raw_documents)
        manifest = {
            "run_id": "backfill-test",
            "total_events": 4,
            "counts_by_fault_type": {
                "null_measurement": 2,
                "impossible_value": 2,
                "inconsistent_timestamp": 4,
            },
        }

        result = process_quality_run(raw_documents, manifest)

        self.assertEqual(raw_documents, raw_before)
        self.assertEqual(len(result.clean_events), 3)
        self.assertEqual(len(result.quarantined_events), 1)
        self.assertEqual(
            result.clean_events[0]["event"]["timestamp"],
            datetime(2026, 12, 1, 9, 15, 2, tzinfo=timezone.utc),
        )
        self.assertIsNone(
            result.clean_events[0]["event"]["data"]["depth_readings"][1][
                "moisture_pct"
            ]
        )
        self.assertEqual(
            result.clean_events[0]["event"]["data"]["depth_readings"][0][
                "soil_temp_c"
            ],
            24.0,
        )
        self.assertIsNone(
            result.clean_events[1]["event"]["data"]["humidity_pct"]
        )
        self.assertIsNone(
            result.clean_events[1]["event"]["data"]["solar_wm2"]
        )
        self.assertEqual(
            result.clean_events[2]["event"]["timestamp"],
            datetime(2026, 12, 1, 16, 15, 2, tzinfo=timezone.utc),
        )
        self.assertEqual(
            result.report["errors"]["null_measurement"]["detected_count"],
            2,
        )
        self.assertEqual(
            result.report["errors"]["impossible_value"]["detected_count"],
            2,
        )
        self.assertEqual(
            result.report["errors"]["inconsistent_timestamp"]["detected_count"],
            4,
        )
        self.assertEqual(result.report["raw_document_count_difference"], 0)
        self.assertEqual(
            result.report["errors"]["impossible_value"]["missed_count"],
            0,
        )

        finding = next(
            item
            for item in result.findings
            if item["error_type"] == "impossible_value"
        )
        self.assertEqual(finding["run_id"], "backfill-test")
        self.assertIn(finding["raw_document_id"], {"soil-1", "weather-1"})
        self.assertIn(finding["device_id"], {"SOIL-BLK-01-A", "WEATHER-01"})
        self.assertIn(finding["block_id"], {"BLK-01", "BLK-02", "BLK-03"})
        self.assertEqual(finding["action"], "exclude_from_aggregation")
        weather_blocks = {
            item["block_id"]
            for item in result.findings
            if item["device_id"] == "WEATHER-01"
        }
        self.assertEqual(weather_blocks, {"BLK-01", "BLK-02", "BLK-03"})

    def test_manifest_validation_is_explicit(self) -> None:
        with self.assertRaisesRegex(ValueError, "run_id"):
            process_quality_run([], {"counts_by_fault_type": {}})

        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            process_quality_run(
                [],
                {
                    "run_id": "run",
                    "counts_by_fault_type": {
                        "null_measurement": -1,
                        "impossible_value": 0,
                        "inconsistent_timestamp": 0,
                    },
                },
            )

    def test_reports_difference_between_raw_documents_and_manifest_total(self) -> None:
        result = process_quality_run(
            [],
            {
                "run_id": "incomplete-run",
                "total_events": 3,
                "counts_by_fault_type": {
                    "null_measurement": 1,
                    "impossible_value": 1,
                    "inconsistent_timestamp": 1,
                },
            },
        )

        self.assertEqual(result.report["raw_document_count"], 0)
        self.assertEqual(result.report["raw_document_count_difference"], 3)

    def test_persistence_replaces_derived_run_data_only(self) -> None:
        class FakeCollection:
            def __init__(self) -> None:
                self.deleted: list[dict[str, object]] = []
                self.inserted: list[dict[str, object]] = []
                self.replaced: list[tuple[dict[str, object], dict[str, object]]] = []

            def delete_many(self, filter):
                self.deleted.append(dict(filter))

            def insert_many(self, documents):
                self.inserted.extend(documents)

            def replace_one(self, filter, replacement, upsert=False):
                self.replaced.append((dict(filter), dict(replacement)))

        class FakeDatabase:
            def __init__(self) -> None:
                self.collections: dict[str, FakeCollection] = {}

            def __getitem__(self, name):
                return self.collections.setdefault(name, FakeCollection())

        result = process_quality_run(
            [
                {
                    "_id": "raw-1",
                    "device_id": "SOIL-BLK-01-A",
                    "device_type": "soil_sensor",
                    "zone_id": "BLK-01",
                    "timestamp": "2026-12-01T09:15:02Z",
                    "data": {"depth_readings": []},
                }
            ],
            {
                "run_id": "persist-run",
                "total_events": 1,
                "counts_by_fault_type": {
                    "null_measurement": 0,
                    "impossible_value": 0,
                    "inconsistent_timestamp": 0,
                },
            },
        )
        database = FakeDatabase()

        persist_quality_run(database, result)

        self.assertNotIn("telemetry_raw", database.collections)
        self.assertEqual(
            database["telemetry_clean"].inserted[0]["raw_document_id"],
            "raw-1",
        )
        self.assertEqual(
            database["quality_reports"].replaced[0][1]["run_id"],
            "persist-run",
        )


if __name__ == "__main__":
    unittest.main()
