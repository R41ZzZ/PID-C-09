from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Protocol

from quality.soil_validation import is_valid_moisture_pct
from streaming.soil_alerts import classify_moisture_alert


SUMMARY_KEY_FIELDS = ("zone_id", "depth_cm", "window_start")
ALERT_KEY_FIELDS = ("zone_id", "depth_cm", "window_duration")


class SummaryRow(Protocol):
    def asDict(self, recursive: bool = False) -> dict[str, object]: ...


class SummaryBatch(Protocol):
    def toLocalIterator(self) -> Iterator[SummaryRow]: ...


class SummaryCollection(Protocol):
    def create_index(
        self,
        keys: list[tuple[str, int]],
        unique: bool = False,
    ) -> object: ...

    def replace_one(
        self,
        filter: Mapping[str, object],
        replacement: Mapping[str, object],
        upsert: bool = False,
    ) -> object: ...


class SoilAlertCollection(Protocol):
    def create_index(
        self,
        keys: list[tuple[str, int]],
        unique: bool = False,
    ) -> object: ...

    def find_one(
        self,
        filter: Mapping[str, object],
    ) -> Mapping[str, object] | None: ...

    def replace_one(
        self,
        filter: Mapping[str, object],
        replacement: Mapping[str, object],
        upsert: bool = False,
    ) -> object: ...

    def delete_one(self, filter: Mapping[str, object]) -> object: ...


class MongoSoilAlertStore:
    def __init__(
        self,
        alerts_collection: SoilAlertCollection,
        state_collection: SoilAlertCollection,
    ) -> None:
        self._alerts = alerts_collection
        self._state = state_collection
        index = [(field, 1) for field in ALERT_KEY_FIELDS]
        self._alerts.create_index(index, unique=True)
        self._state.create_index(index, unique=True)

    def evaluate_summary(self, summary: Mapping[str, object]) -> None:
        alert_key = {
            field: summary[field]
            for field in ALERT_KEY_FIELDS
        }
        window_start = summary["window_start"]
        current_state = self._state.find_one(alert_key)
        current_alert = self._alerts.find_one(alert_key)
        latest_starts = [
            document.get("window_start")
            for document in (current_state, current_alert)
            if document is not None
        ]
        if any(start is not None and start > window_start for start in latest_starts):
            return

        avg_moisture = summary.get("avg_moisture_pct")
        probe_count = int(summary.get("probe_count") or 0)
        expected_probe_count = int(summary.get("expected_probe_count") or 2)
        completeness = str(summary.get("completeness") or "unavailable")

        if probe_count == 0 or not is_valid_moisture_pct(avg_moisture):
            self._state.replace_one(
                alert_key,
                {
                    **alert_key,
                    "window_start": window_start,
                    "window_end": summary["window_end"],
                    "avg_moisture_pct": None,
                    "evaluation_status": "unavailable",
                    "completeness": completeness,
                    "probe_count": probe_count,
                    "expected_probe_count": expected_probe_count,
                    "alert_type": None,
                    "threshold_pct": None,
                },
                upsert=True,
            )
            return

        classification = classify_moisture_alert(avg_moisture)
        alert_type, threshold_pct = (
            classification if classification is not None else (None, None)
        )
        evaluation = {
            **alert_key,
            "window_start": window_start,
            "window_end": summary["window_end"],
            "avg_moisture_pct": avg_moisture,
            "evaluation_status": "alert" if alert_type else "normal",
            "completeness": completeness,
            "probe_count": probe_count,
            "expected_probe_count": expected_probe_count,
            "alert_type": alert_type,
            "threshold_pct": threshold_pct,
        }
        self._state.replace_one(alert_key, evaluation, upsert=True)

        if alert_type is not None:
            self._alerts.replace_one(
                alert_key,
                evaluation,
                upsert=True,
            )
        else:
            self._alerts.delete_one(
                {
                    **alert_key,
                    "window_start": {"$lte": window_start},
                }
            )


class MongoSummaryStore:
    def __init__(
        self,
        collection: SummaryCollection,
        alert_store: MongoSoilAlertStore | None = None,
    ) -> None:
        self._collection = collection
        self._alert_store = alert_store
        self._collection.create_index(
            [(field, 1) for field in SUMMARY_KEY_FIELDS],
            unique=True,
        )

    def store_batch(self, batch: SummaryBatch) -> None:
        for row in batch.toLocalIterator():
            document = row.asDict(recursive=True)
            summary_key = {
                field: document[field]
                for field in SUMMARY_KEY_FIELDS
            }
            self._collection.replace_one(
                summary_key,
                document,
                upsert=True,
            )
            if self._alert_store is not None:
                self._alert_store.evaluate_summary(document)
