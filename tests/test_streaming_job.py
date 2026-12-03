import unittest
from collections.abc import Callable, Iterator
from datetime import datetime, timezone

from streaming.job import start_soil_summary_query
from streaming.mongo_summary import MongoSummaryStore


class FakeSummaryRow:
    def __init__(self, values: dict[str, object]) -> None:
        self._values = values

    def asDict(self, recursive: bool = False) -> dict[str, object]:
        return self._values.copy()


class FakeSummaryBatch:
    def __init__(self, rows: list[FakeSummaryRow]) -> None:
        self._rows = rows

    def toLocalIterator(self) -> Iterator[FakeSummaryRow]:
        return iter(self._rows)


class FakeStreamingQuery:
    def __init__(
        self,
        output_mode: str | None,
        options: dict[str, str],
        trigger_kwargs: dict[str, object],
    ) -> None:
        self.output_mode = output_mode
        self.options = options
        self.trigger_kwargs = trigger_kwargs
        self.awaited = False

    def awaitTermination(self) -> None:
        self.awaited = True


class FakeDataStreamWriter:
    def __init__(self, batches: list[FakeSummaryBatch]) -> None:
        self._batches = batches
        self._output_mode: str | None = None
        self._options: dict[str, str] = {}
        self._trigger_kwargs: dict[str, object] = {}
        self._batch_handler: Callable[[FakeSummaryBatch, int], None] | None = None

    def outputMode(self, mode: str) -> "FakeDataStreamWriter":
        self._output_mode = mode
        return self

    def option(self, key: str, value: str) -> "FakeDataStreamWriter":
        self._options[key] = value
        return self

    def trigger(self, **kwargs: object) -> "FakeDataStreamWriter":
        self._trigger_kwargs.update(kwargs)
        return self

    def foreachBatch(
        self,
        handler: Callable[[FakeSummaryBatch, int], None],
    ) -> "FakeDataStreamWriter":
        self._batch_handler = handler
        return self

    def start(self) -> FakeStreamingQuery:
        if self._batch_handler is not None:
            for batch_id, batch in enumerate(self._batches):
                self._batch_handler(batch, batch_id)
        return FakeStreamingQuery(
            self._output_mode,
            self._options.copy(),
            self._trigger_kwargs.copy(),
        )


class FakeSummaryStream:
    def __init__(self, batches: list[FakeSummaryBatch]) -> None:
        self.writeStream = FakeDataStreamWriter(batches)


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
        key = tuple(
            filter[field] for field in ("zone_id", "depth_cm", "window_start")
        )
        if key in self.documents or upsert:
            self.documents[key] = replacement.copy()


class StreamingJobTests(unittest.TestCase):
    def test_persists_summary_batches_and_supports_deterministic_one_shot_runs(
        self,
    ) -> None:
        collection = RecordingCollection()
        store = MongoSummaryStore(collection)
        window_start = datetime(2026, 12, 1, 9, 15, tzinfo=timezone.utc)
        window_end = datetime(2026, 12, 1, 9, 20, tzinfo=timezone.utc)
        stream = FakeSummaryStream(
            [
                FakeSummaryBatch(
                    [
                        FakeSummaryRow(
                            {
                                "zone_id": "BLK-01",
                                "depth_cm": 10,
                                "window_start": window_start,
                                "window_end": window_end,
                                "avg_moisture_pct": 32.1,
                                "avg_soil_temp_c": 24.0,
                            }
                        )
                    ]
                )
            ]
        )

        query = start_soil_summary_query(
            stream,
            store.store_batch,
            checkpoint_dir="/tmp/pidc3b-checkpoints/soil-5m",
            once=True,
        )

        self.assertEqual(query.output_mode, "update")
        self.assertEqual(
            query.options,
            {"checkpointLocation": "/tmp/pidc3b-checkpoints/soil-5m"},
        )
        self.assertEqual(query.trigger_kwargs, {"availableNow": True})
        self.assertEqual(
            collection.documents[("BLK-01", 10, window_start)]["avg_moisture_pct"],
            32.1,
        )


if __name__ == "__main__":
    unittest.main()
