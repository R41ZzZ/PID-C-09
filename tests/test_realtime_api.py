import json
import threading
import unittest
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import urlopen

from dashboard.realtime_api import create_realtime_api_server


class InMemorySummaryCollection:
    def __init__(self, documents: list[dict[str, object]]) -> None:
        self._documents = documents

    def find(
        self,
        filter_query: dict[str, object] | None = None,
    ) -> list[dict[str, object]]:
        query = filter_query or {}
        matched: list[dict[str, object]] = []
        for document in self._documents:
            if all(document.get(key) == value for key, value in query.items()):
                matched.append(document.copy())
        return matched


class RealtimeApiTests(unittest.TestCase):
    def test_serves_sorted_soil_summaries_with_utc_timestamps_over_http(
        self,
    ) -> None:
        collection = InMemorySummaryCollection(
            [
                {
                    "_id": "mongo-object-id-2",
                    "zone_id": "BLK-01",
                    "depth_cm": 30,
                    "window_start": datetime(2026, 12, 1, 9, 15),
                    "window_end": datetime(2026, 12, 1, 9, 20),
                    "avg_moisture_pct": 35.5,
                    "avg_soil_temp_c": 23.4,
                },
                {
                    "_id": "mongo-object-id-1",
                    "zone_id": "BLK-01",
                    "depth_cm": 10,
                    "window_start": datetime(
                        2026, 12, 1, 9, 15, tzinfo=timezone.utc
                    ),
                    "window_end": datetime(
                        2026, 12, 1, 9, 20, tzinfo=timezone.utc
                    ),
                    "avg_moisture_pct": 32.0,
                    "avg_soil_temp_c": 24.1,
                },
                {
                    "_id": "mongo-object-id-3",
                    "zone_id": "BLK-02",
                    "depth_cm": 10,
                    "window_start": datetime(
                        2026, 12, 1, 9, 15, tzinfo=timezone.utc
                    ),
                    "window_end": datetime(
                        2026, 12, 1, 9, 20, tzinfo=timezone.utc
                    ),
                    "avg_moisture_pct": 28.0,
                    "avg_soil_temp_c": 25.0,
                },
            ]
        )

        server = create_realtime_api_server(collection, "127.0.0.1", 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        host, port = server.server_address[:2]
        with urlopen(
            f"http://{host}:{port}/api/soil-summaries?zone_id=BLK-01",
            timeout=5,
        ) as response:
            self.assertEqual(response.status, 200)
            payload = json.loads(response.read().decode("utf-8"))

        self.assertEqual(
            payload,
            [
                {
                    "zone_id": "BLK-01",
                    "depth_cm": 10,
                    "window_start": "2026-12-01T09:15:00Z",
                    "window_end": "2026-12-01T09:20:00Z",
                    "avg_moisture_pct": 32.0,
                    "avg_soil_temp_c": 24.1,
                    "window_duration": "5m",
                    "probe_count": None,
                    "expected_probe_count": 2,
                    "completeness": "unknown",
                },
                {
                    "zone_id": "BLK-01",
                    "depth_cm": 30,
                    "window_start": "2026-12-01T09:15:00Z",
                    "window_end": "2026-12-01T09:20:00Z",
                    "avg_moisture_pct": 35.5,
                    "avg_soil_temp_c": 23.4,
                    "window_duration": "5m",
                    "probe_count": None,
                    "expected_probe_count": 2,
                    "completeness": "unknown",
                },
            ],
        )

    def test_selects_30_minute_collection_and_rejects_unsupported_duration(
        self,
    ) -> None:
        collection_5m = InMemorySummaryCollection([])
        collection_30m = InMemorySummaryCollection(
            [
                {
                    "zone_id": "BLK-01",
                    "depth_cm": 10,
                    "window_start": datetime(2026, 12, 1, 9, 0),
                    "window_end": datetime(2026, 12, 1, 9, 30),
                    "avg_moisture_pct": 32.0,
                    "avg_soil_temp_c": 24.0,
                    "window_duration": "30m",
                    "probe_count": 1,
                    "expected_probe_count": 2,
                    "completeness": "incomplete",
                }
            ]
        )
        server = create_realtime_api_server(
            collection_5m,
            "127.0.0.1",
            0,
            summary_30m_collection=collection_30m,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        host, port = server.server_address[:2]

        with urlopen(
            f"http://{host}:{port}/api/soil-summaries?window_duration=30m",
            timeout=5,
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))
        self.assertEqual(payload[0]["window_duration"], "30m")
        self.assertEqual(payload[0]["completeness"], "incomplete")

        with self.assertRaises(HTTPError) as error:
            urlopen(
                f"http://{host}:{port}/api/soil-summaries?window_duration=1h",
                timeout=5,
            )
        error.exception.close()
        self.assertEqual(error.exception.code, 400)

    def test_active_alert_endpoint_omits_normal_evaluations(self) -> None:
        alerts = InMemorySummaryCollection(
            [
                {
                    "zone_id": "BLK-01",
                    "depth_cm": 10,
                    "window_duration": "5m",
                    "window_start": datetime(2026, 12, 1, 9, 0),
                    "window_end": datetime(2026, 12, 1, 9, 5),
                    "avg_moisture_pct": 10.0,
                    "alert_type": "low_moisture",
                    "threshold_pct": 15.0,
                    "completeness": "complete",
                    "probe_count": 2,
                    "expected_probe_count": 2,
                },
                {
                    "zone_id": "BLK-02",
                    "depth_cm": 30,
                    "window_duration": "5m",
                    "window_start": datetime(2026, 12, 1, 9, 0),
                    "window_end": datetime(2026, 12, 1, 9, 5),
                    "avg_moisture_pct": 30.0,
                    "alert_type": None,
                    "threshold_pct": None,
                    "completeness": "complete",
                    "probe_count": 2,
                    "expected_probe_count": 2,
                },
            ]
        )
        server = create_realtime_api_server(
            InMemorySummaryCollection([]),
            "127.0.0.1",
            0,
            alerts_collection=alerts,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        host, port = server.server_address[:2]

        with urlopen(f"http://{host}:{port}/api/soil-alerts", timeout=5) as response:
            payload = json.loads(response.read().decode("utf-8"))

        self.assertEqual(len(payload), 1)
        self.assertEqual(payload[0]["alert_type"], "low_moisture")
        self.assertEqual(payload[0]["threshold_pct"], 15.0)

    def test_irrigation_endpoint_shows_status_and_recommended_volume(self) -> None:
        balances = InMemorySummaryCollection(
            [
                {
                    "block_id": "BLK-01",
                    "day": "2026-12-03",
                    "recommendation_status": "deferred_rain",
                    "deficit_mm": 19.05,
                    "rainfall_mm": 1.0,
                    "et0_mm": 5.0,
                },
                {
                    "block_id": "BLK-01",
                    "day": "2026-12-01",
                    "recommendation_status": "not_needed",
                    "deficit_mm": 5.0,
                    "rainfall_mm": 0.0,
                    "et0_mm": 5.0,
                },
                {
                    "block_id": "BLK-01",
                    "day": "2026-12-02",
                    "recommendation_status": "recommended",
                    "deficit_mm": 20.0,
                    "rainfall_mm": 0.0,
                    "et0_mm": 5.0,
                },
            ]
        )
        recommendations = InMemorySummaryCollection(
            [
                {
                    "block_id": "BLK-01",
                    "day": "2026-12-02",
                    "recommended_volume_l": 1250.0,
                }
            ]
        )
        server = create_realtime_api_server(
            InMemorySummaryCollection([]),
            "127.0.0.1",
            0,
            water_balances_collection=balances,
            recommendations_collection=recommendations,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        host, port = server.server_address[:2]

        with urlopen(
            f"http://{host}:{port}/api/irrigation-recommendations?block_id=BLK-01",
            timeout=5,
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))

        self.assertEqual(
            [record["recommendation_status"] for record in payload],
            ["not_needed", "recommended", "deferred_rain"],
        )
        self.assertEqual(payload[1]["recommended_volume_l"], 1250.0)
        self.assertIsNone(payload[0]["recommended_volume_l"])
        self.assertIsNone(payload[2]["recommended_volume_l"])


if __name__ == "__main__":
    unittest.main()
