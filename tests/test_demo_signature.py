from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bridge.routing import route_event_to_kafka
from simulator.demo_scenarios import build_demo_signature_events
from streaming.mongo_summary import MongoSoilAlertStore
from streaming.soil_summary import summarize_soil_events
from streaming.water_balance import (
    DEFAULT_BLOCKS,
    DailyWaterObservation,
    calculate_daily_water_balances,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
WIB = timezone(timedelta(hours=7))


class InMemoryAlertCollection:
    def __init__(self) -> None:
        self.documents: dict[tuple[object, ...], dict[str, object]] = {}

    def create_index(
        self,
        keys: list[tuple[str, int]],
        unique: bool = False,
    ) -> None:
        return None

    def find_one(
        self,
        filter_query: dict[str, object],
    ) -> dict[str, object] | None:
        key = (
            filter_query["zone_id"],
            filter_query["depth_cm"],
            filter_query["window_duration"],
        )
        doc = self.documents.get(key)
        return doc.copy() if doc is not None else None

    def replace_one(
        self,
        filter_query: dict[str, object],
        replacement: dict[str, object],
        upsert: bool = False,
    ) -> None:
        key = (
            filter_query["zone_id"],
            filter_query["depth_cm"],
            filter_query["window_duration"],
        )
        if key in self.documents or upsert:
            self.documents[key] = replacement.copy()

    def delete_one(self, filter_query: dict[str, object]) -> None:
        key = (
            filter_query["zone_id"],
            filter_query["depth_cm"],
            filter_query["window_duration"],
        )
        self.documents.pop(key, None)


class DemoSignatureScenarioTests(unittest.TestCase):
    def test_demo_signature_events_trigger_active_alerts_and_all_three_recommendation_statuses(
        self,
    ) -> None:
        events = build_demo_signature_events()
        self.assertGreater(len(events), 10)

        encoded_payloads = [
            json.dumps(event).encode("utf-8") for event in events
        ]
        for payload in encoded_payloads:
            topic, key, _value = route_event_to_kafka(payload)
            self.assertEqual(topic, "pidc3b.telemetry.v1")
            self.assertTrue(key)

        soil_summaries = summarize_soil_events(encoded_payloads)
        alerts_col = InMemoryAlertCollection()
        state_col = InMemoryAlertCollection()
        alert_store = MongoSoilAlertStore(alerts_col, state_col)
        for summary in soil_summaries:
            alert_store.evaluate_summary(
                {
                    "zone_id": summary.zone_id,
                    "depth_cm": summary.depth_cm,
                    "window_duration": "5m",
                    "window_start": summary.window_start,
                    "window_end": summary.window_end,
                    "avg_moisture_pct": summary.avg_moisture_pct,
                    "probe_count": 2,
                    "expected_probe_count": 2,
                    "completeness": "complete",
                }
            )

        alert_types = {
            (doc["zone_id"], doc["depth_cm"]): doc["alert_type"]
            for doc in alerts_col.documents.values()
        }
        self.assertEqual(alert_types.get(("BLK-03", 10)), "low_moisture")
        self.assertEqual(alert_types.get(("BLK-04", 60)), "high_moisture")

        weather_by_station_day: dict[tuple[str, str], list[dict[str, float]]] = {}
        for event in events:
            if event["device_type"] != "weather_station":
                continue
            ts_utc = datetime.fromisoformat(
                str(event["timestamp"]).replace("Z", "+00:00")
            )
            local_day = ts_utc.astimezone(WIB).strftime("%Y-%m-%d")
            if local_day >= "2026-12-05":
                continue
            data = event["data"]
            assert isinstance(data, dict)
            weather_by_station_day.setdefault(
                (str(event["device_id"]), local_day), []
            ).append(
                {
                    "air_temp_c": float(data["air_temp_c"]),
                    "rain_mm": float(data["rain_mm"]),
                }
            )

        observations: list[DailyWaterObservation] = []
        for block in DEFAULT_BLOCKS:
            for day in ("2026-12-02", "2026-12-03", "2026-12-04"):
                samples = weather_by_station_day[
                    (block.weather_station_id, day)
                ]
                temps = [item["air_temp_c"] for item in samples]
                rain = sum(item["rain_mm"] for item in samples)
                observations.append(
                    DailyWaterObservation(
                        block_id=block.block_id,
                        day=day,
                        air_temp_min_c=min(temps),
                        air_temp_max_c=max(temps),
                        air_temp_mean_c=sum(temps) / len(temps),
                        rainfall_mm=rain,
                        irrigation_volume_l=0.0,
                    )
                )

        balances = calculate_daily_water_balances(observations, DEFAULT_BLOCKS)
        statuses = {item.recommendation_status for item in balances}
        self.assertEqual(
            statuses,
            {"not_needed", "recommended", "deferred_rain"},
        )
        recommended_rows = [
            item
            for item in balances
            if item.recommendation_status == "recommended"
        ]
        self.assertTrue(
            all(
                row.recommended_volume_l is not None
                and row.recommended_volume_l > 0
                for row in recommended_rows
            )
        )

    def test_cli_supports_demo_signature_mode(self) -> None:
        environment = os.environ.copy()
        source_path = str(REPOSITORY_ROOT / "src")
        environment["PYTHONPATH"] = os.pathsep.join(
            filter(None, (source_path, environment.get("PYTHONPATH")))
        )
        result = subprocess.run(
            [sys.executable, "-m", "simulator", "--mode", "demo-signature"],
            cwd=REPOSITORY_ROOT,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        lines = result.stdout.splitlines()
        self.assertGreater(len(lines), 10)
        first = json.loads(lines[0])
        self.assertEqual(first["schema_version"], "1.0")


if __name__ == "__main__":
    unittest.main()
