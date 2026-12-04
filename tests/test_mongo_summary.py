import unittest
from collections.abc import Iterator
from datetime import datetime, timezone

from streaming.mongo_summary import MongoSummaryStore


class SummaryRow:
    def __init__(self, values: dict[str, object]) -> None:
        self._values = values

    def asDict(self, recursive: bool = False) -> dict[str, object]:
        return self._values.copy()


class SummaryBatch:
    def __init__(self, rows: list[SummaryRow]) -> None:
        self._rows = rows

    def toLocalIterator(self) -> Iterator[SummaryRow]:
        return iter(self._rows)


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

    def replace_one(
        self,
        filter: dict[str, object],
        replacement: dict[str, object],
        upsert: bool = False,
    ) -> None:
        key = tuple(filter[field] for field in ("zone_id", "depth_cm", "window_start"))
        if key in self.documents or upsert:
            self.documents[key] = replacement.copy()


class MongoSummaryStoreTests(unittest.TestCase):
    def test_replayed_window_updates_one_document_using_a_unique_key(self) -> None:
        collection = RecordingCollection()
        store = MongoSummaryStore(collection)
        window_start = datetime(2026, 12, 3, 9, 15, tzinfo=timezone.utc)

        store.store_batch(
            SummaryBatch(
                [
                    SummaryRow(
                        {
                            "zone_id": "BLK-01",
                            "depth_cm": 10,
                            "window_start": window_start,
                            "window_end": datetime(
                                2026,
                                12,
                                3,
                                9,
                                20,
                                tzinfo=timezone.utc,
                            ),
                            "avg_moisture_pct": 32.0,
                            "avg_soil_temp_c": 25.0,
                            "window_duration": "5m",
                            "probe_count": 2,
                            "expected_probe_count": 2,
                            "completeness": "complete",
                        }
                    )
                ]
            )
        )
        store.store_batch(
            SummaryBatch(
                [
                    SummaryRow(
                        {
                            "zone_id": "BLK-01",
                            "depth_cm": 10,
                            "window_start": window_start,
                            "window_end": datetime(
                                2026,
                                12,
                                3,
                                9,
                                20,
                                tzinfo=timezone.utc,
                            ),
                            "avg_moisture_pct": 34.0,
                            "avg_soil_temp_c": 26.0,
                            "window_duration": "5m",
                            "probe_count": 2,
                            "expected_probe_count": 2,
                            "completeness": "complete",
                        }
                    )
                ]
            )
        )

        self.assertEqual(len(collection.documents), 1)
        self.assertEqual(
            next(iter(collection.documents.values()))["avg_moisture_pct"],
            34.0,
        )
        self.assertEqual(
            next(iter(collection.documents.values()))["completeness"],
            "complete",
        )
        self.assertEqual(
            collection.indexes,
            [
                (
                    [
                        ("zone_id", 1),
                        ("depth_cm", 1),
                        ("window_start", 1),
                    ],
                    True,
                )
            ],
        )


if __name__ == "__main__":
    unittest.main()
