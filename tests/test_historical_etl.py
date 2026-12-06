from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from etl.historical import (
    BlockMasterData,
    DeviceMasterData,
    MasterData,
    build_historical_batch,
)
from simulator.runner import run_backfill_to_files


class HistoricalETLTests(unittest.TestCase):
    def test_builds_hourly_facts_quality_report_and_daily_recommendation(self) -> None:
        events = [
            {
                "device_id": "SOIL-BLK-01-A",
                "device_type": "soil_sensor",
                "zone_id": "BLK-01",
                "timestamp": "2026-12-01T00:00:00Z",
                "data": {
                    "depth_readings": [
                        {"depth_cm": 10, "moisture_pct": 14.0, "soil_temp_c": 24.0},
                        {"depth_cm": 30, "moisture_pct": 30.0, "soil_temp_c": 23.0},
                        {"depth_cm": 60, "moisture_pct": 50.0, "soil_temp_c": 22.0},
                    ]
                },
            },
            {
                "device_id": "SOIL-BLK-01-A",
                "device_type": "soil_sensor",
                "zone_id": "BLK-01",
                "timestamp": "2026-12-01T07:01:00+07:00",
                "data": {
                    "depth_readings": [
                        {"depth_cm": 10, "moisture_pct": None, "soil_temp_c": 24.0},
                        {"depth_cm": 30, "moisture_pct": 31.0, "soil_temp_c": 23.0},
                        {"depth_cm": 60, "moisture_pct": 125.0, "soil_temp_c": 22.0},
                    ]
                },
            },
            {
                "device_id": "SOIL-BLK-01-A",
                "device_type": "soil_sensor",
                "zone_id": "BLK-01",
                "timestamp": "INVALID_TIMESTAMP_PAYLOAD",
                "data": {
                    "depth_readings": [
                        {"depth_cm": 10, "moisture_pct": 32.0, "soil_temp_c": 24.0}
                    ]
                },
            },
            {
                "device_id": "WEATHER-01",
                "device_type": "weather_station",
                "zone_id": "FARM",
                "timestamp": "2026-12-01T00:00:00Z",
                "data": {"air_temp_c": 0.0, "rain_mm": 0.0},
            },
            {
                "device_id": "WEATHER-01",
                "device_type": "weather_station",
                "zone_id": "FARM",
                "timestamp": "2026-12-01T01:00:00Z",
                "data": {"air_temp_c": 50.0, "rain_mm": 0.0},
            },
            {
                "device_id": "VALVE-BLK-01",
                "device_type": "irrigation_valve",
                "zone_id": "BLK-01",
                "timestamp": "2026-12-01T00:00:00Z",
                "data": {"valve_open": True, "flow_lpm": 12.0},
            },
            {
                "device_id": "VALVE-BLK-01",
                "device_type": "irrigation_valve",
                "zone_id": "BLK-01",
                "timestamp": "2026-12-01T00:01:00Z",
                "data": {"valve_open": False, "flow_lpm": 0.0},
            },
        ]
        manifest = {
            "run_id": "etl-fixture",
            "total_events": len(events),
            "counts_by_fault_type": {
                "null_measurement": 1,
                "impossible_value": 1,
                "inconsistent_timestamp": 2,
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            events_path = Path(directory) / "events.jsonl"
            events_path.write_text(
                "".join(json.dumps(event) + "\n" for event in events),
                encoding="utf-8",
            )
            batch = build_historical_batch(
                events_path,
                manifest,
                _single_block_master(),
                chunk_size=2,
            )

        by_depth = {
            int(row["depth_cm"]): row for row in batch.block_hourly_facts
        }
        self.assertEqual(len(by_depth), 3)
        self.assertEqual(by_depth[10]["avg_moisture_pct"], 14.0)
        self.assertEqual(by_depth[10]["sample_count"], 1)
        self.assertEqual(by_depth[10]["minutes_out_of_range"], 1)
        self.assertEqual(by_depth[30]["avg_moisture_pct"], 30.5)
        self.assertEqual(by_depth[60]["avg_moisture_pct"], 50.0)
        self.assertEqual(by_depth[60]["minutes_out_of_range"], 1)

        self.assertEqual(len(batch.irrigation_hourly_facts), 1)
        self.assertEqual(batch.irrigation_hourly_facts[0]["actual_volume_l"], 12.0)
        self.assertEqual(batch.irrigation_hourly_facts[0]["open_minutes"], 1.0)
        self.assertEqual(len(batch.recommendation_facts), 1)
        self.assertEqual(batch.recommendation_facts[0]["status"], "recommended")
        self.assertGreater(
            float(batch.recommendation_facts[0]["recommended_volume_l"]),
            0.0,
        )
        self.assertEqual(batch.report["quarantined_event_count"], 1)
        self.assertEqual(batch.report["raw_document_count_difference"], 0)
        self.assertEqual(
            batch.report["quality"]["inconsistent_timestamp"]["detected_count"],
            2,
        )
        self.assertEqual(batch.report["quality"]["impossible_value"]["missed_count"], 0)

    def test_seven_day_backfill_produces_all_facts_and_matches_fault_manifest(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            events_path = root / "backfill.jsonl"
            manifest_path = root / "backfill.manifest.json"
            manifest = run_backfill_to_files(
                output_path=events_path,
                manifest_path=manifest_path,
                seed=42,
                run_id="backfill-7d-test",
                start_time=datetime(2026, 11, 23, 17, tzinfo=timezone.utc),
                days=7,
            )
            batch = build_historical_batch(
                events_path,
                manifest,
                _default_master(),
            )

        self.assertEqual(manifest["total_events"], 201_600)
        self.assertEqual(batch.report["raw_document_count"], 201_600)
        self.assertEqual(batch.report["raw_document_count_difference"], 0)
        self.assertEqual(len(batch.block_hourly_facts), 6 * 7 * 24 * 3)
        self.assertEqual(len(batch.irrigation_hourly_facts), 6 * 7 * 24)
        self.assertEqual(len(batch.recommendation_facts), 6 * 7)
        self.assertGreater(batch.report["quarantined_event_count"], 0)
        for error_type, counts in batch.report["quality"].items():
            self.assertEqual(counts["detected_count"], counts["manifest_count"])
            self.assertEqual(counts["missed_count"], 0, error_type)


def _single_block_master() -> MasterData:
    return MasterData(
        latitude_deg=-6.2,
        timezone_name="Asia/Jakarta",
        blocks=(
            BlockMasterData(
                block_id="BLK-01",
                block_name="Blok 01",
                area_m2=100.0,
                irrigation_efficiency=0.8,
                deficit_threshold_mm=10.0,
                soil_moisture_min_pct=15.0,
                soil_moisture_max_pct=45.0,
                weather_station_id="WEATHER-01",
            ),
        ),
        devices=(
            DeviceMasterData(
                "SOIL-BLK-01-A",
                "soil_sensor",
                "BLK-01",
                "BLK-01",
                "A",
                True,
            ),
            DeviceMasterData(
                "WEATHER-01",
                "weather_station",
                "FARM",
                None,
                None,
                True,
            ),
            DeviceMasterData(
                "VALVE-BLK-01",
                "irrigation_valve",
                "BLK-01",
                "BLK-01",
                None,
                True,
            ),
        ),
    )


def _default_master() -> MasterData:
    blocks = tuple(
        BlockMasterData(
            block_id=f"BLK-{index:02}",
            block_name=f"Blok Irigasi {index:02}",
            area_m2=100.0,
            irrigation_efficiency=0.8,
            deficit_threshold_mm=10.0,
            soil_moisture_min_pct=15.0,
            soil_moisture_max_pct=45.0,
            weather_station_id="WEATHER-01" if index <= 3 else "WEATHER-02",
        )
        for index in range(1, 7)
    )
    devices = [
        DeviceMasterData(
            device_id=f"SOIL-BLK-{index:02}-{slot}",
            device_type="soil_sensor",
            zone_id=f"BLK-{index:02}",
            block_id=f"BLK-{index:02}",
            probe_slot=slot,
            is_active=True,
        )
        for index in range(1, 7)
        for slot in ("A", "B")
    ]
    devices.extend(
        DeviceMasterData(
            device_id=f"WEATHER-{index:02}",
            device_type="weather_station",
            zone_id="FARM",
            block_id=None,
            probe_slot=None,
            is_active=True,
        )
        for index in range(1, 3)
    )
    devices.extend(
        DeviceMasterData(
            device_id=f"VALVE-BLK-{index:02}",
            device_type="irrigation_valve",
            zone_id=f"BLK-{index:02}",
            block_id=f"BLK-{index:02}",
            probe_slot=None,
            is_active=True,
        )
        for index in range(1, 7)
    )
    return MasterData(-6.2, "Asia/Jakarta", blocks, tuple(devices))


if __name__ == "__main__":
    unittest.main()
