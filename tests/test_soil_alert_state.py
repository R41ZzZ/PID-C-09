import unittest
from datetime import datetime, timedelta, timezone

from streaming.mongo_summary import MongoSoilAlertStore
from streaming.soil_alerts import classify_moisture_alert


ALERT_KEY_FIELDS = ("zone_id", "depth_cm", "window_duration")


class RecordingCollection:
    def __init__(self) -> None:
        self.documents: dict[tuple[object, ...], dict[str, object]] = {}
        self.indexes: list[tuple[list[tuple[str, int]], bool]] = []

    def create_index(
        self,
        keys: list[tuple[str, int]],
        unique: bool = False,
    ) -> None:
        self.indexes.append((keys, unique))

    def find_one(self, filter: dict[str, object]) -> dict[str, object] | None:
        key = self._key(filter)
        document = self.documents.get(key)
        return document.copy() if document is not None else None

    def replace_one(
        self,
        filter: dict[str, object],
        replacement: dict[str, object],
        upsert: bool = False,
    ) -> None:
        self.documents[self._key(filter)] = replacement.copy()

    def delete_one(self, filter: dict[str, object]) -> None:
        key = self._key(filter)
        window_start_filter = filter.get("window_start")
        document = self.documents.get(key)
        if document is None:
            return
        if (
            isinstance(window_start_filter, dict)
            and document["window_start"] <= window_start_filter["$lte"]
        ):
            del self.documents[key]

    @staticmethod
    def _key(document: dict[str, object]) -> tuple[object, ...]:
        return tuple(document[field] for field in ALERT_KEY_FIELDS)


class SoilAlertStateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.alerts = RecordingCollection()
        self.state = RecordingCollection()
        self.store = MongoSoilAlertStore(self.alerts, self.state)
        self.window_start = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)

    def test_thresholds_are_strict_and_10_percent_is_a_valid_low_alert(self) -> None:
        self.assertEqual(classify_moisture_alert(10.0), ("low_moisture", 15.0))
        self.assertIsNone(classify_moisture_alert(15.0))
        self.assertIsNone(classify_moisture_alert(45.0))
        self.assertEqual(
            classify_moisture_alert(45.1),
            ("high_moisture", 45.0),
        )

    def test_newer_normal_summary_removes_active_alert(self) -> None:
        self.store.evaluate_summary(
            self._summary(self.window_start, avg_moisture_pct=10.0)
        )
        self.store.evaluate_summary(
            self._summary(
                self.window_start + timedelta(minutes=5),
                avg_moisture_pct=30.0,
            )
        )

        self.assertEqual(self.alerts.documents, {})
        state = next(iter(self.state.documents.values()))
        self.assertEqual(state["evaluation_status"], "normal")
        self.assertEqual(
            state["window_start"],
            self.window_start + timedelta(minutes=5),
        )

    def test_repeated_updates_replace_state_for_the_same_window(self) -> None:
        self.store.evaluate_summary(
            self._summary(self.window_start, avg_moisture_pct=10.0)
        )
        self.store.evaluate_summary(
            self._summary(self.window_start, avg_moisture_pct=50.0)
        )

        self.assertEqual(len(self.alerts.documents), 1)
        alert = next(iter(self.alerts.documents.values()))
        state = next(iter(self.state.documents.values()))
        self.assertEqual(alert["alert_type"], "high_moisture")
        self.assertEqual(state["alert_type"], "high_moisture")

    def test_unavailable_newer_window_keeps_alert_and_blocks_older_update(
        self,
    ) -> None:
        self.store.evaluate_summary(
            self._summary(self.window_start, avg_moisture_pct=10.0)
        )
        newer = self.window_start + timedelta(minutes=10)
        self.store.evaluate_summary(
            self._summary(
                newer,
                avg_moisture_pct=None,
                probe_count=0,
                completeness="unavailable",
            )
        )
        self.store.evaluate_summary(
            self._summary(
                self.window_start + timedelta(minutes=5),
                avg_moisture_pct=50.0,
            )
        )

        alert = next(iter(self.alerts.documents.values()))
        state = next(iter(self.state.documents.values()))
        self.assertEqual(alert["alert_type"], "low_moisture")
        self.assertEqual(alert["window_start"], self.window_start)
        self.assertEqual(state["evaluation_status"], "unavailable")
        self.assertEqual(state["window_start"], newer)

    def test_window_durations_keep_independent_alert_state(self) -> None:
        self.store.evaluate_summary(
            self._summary(
                self.window_start,
                avg_moisture_pct=10.0,
                window_duration="5m",
            )
        )
        self.store.evaluate_summary(
            self._summary(
                self.window_start,
                avg_moisture_pct=50.0,
                window_duration="30m",
            )
        )

        self.assertEqual(len(self.alerts.documents), 2)
        self.assertEqual(len(self.state.documents), 2)
        self.assertEqual(
            {document["alert_type"] for document in self.alerts.documents.values()},
            {"low_moisture", "high_moisture"},
        )

    def _summary(
        self,
        window_start: datetime,
        avg_moisture_pct: float | None,
        probe_count: int = 2,
        completeness: str = "complete",
        window_duration: str = "5m",
    ) -> dict[str, object]:
        return {
            "zone_id": "BLK-01",
            "depth_cm": 10,
            "window_duration": window_duration,
            "window_start": window_start,
            "window_end": window_start
            + timedelta(minutes=30 if window_duration == "30m" else 5),
            "avg_moisture_pct": avg_moisture_pct,
            "probe_count": probe_count,
            "expected_probe_count": 2,
            "completeness": completeness,
        }


if __name__ == "__main__":
    unittest.main()
