import json
import threading
import unittest
from datetime import datetime, timezone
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
                },
                {
                    "zone_id": "BLK-01",
                    "depth_cm": 30,
                    "window_start": "2026-12-01T09:15:00Z",
                    "window_end": "2026-12-01T09:20:00Z",
                    "avg_moisture_pct": 35.5,
                    "avg_soil_temp_c": 23.4,
                },
            ],
        )


if __name__ == "__main__":
    unittest.main()
