import unittest
from collections.abc import Callable, Iterator
from datetime import datetime, timezone

from streaming.job import (
    DEFAULT_CHECKPOINT_DIR,
    load_water_balance_config,
    resolve_checkpoint_dirs,
    start_soil_summary_query,
)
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


class FakeMySQLCursor:
    def __init__(self) -> None:
        self.executed_queries: list[str] = []
        self._query_index = 0
        self.closed = False

    def execute(self, query: str) -> None:
        self.executed_queries.append(query)
        self._query_index += 1

    def fetchone(self) -> dict[str, object] | None:
        if self._query_index == 1:
            return {"latitude_deg": -6.2}
        return None

    def fetchall(self) -> list[dict[str, object]]:
        return [
            {
                "block_id": "BLK-09",
                "weather_station_id": "WEATHER-09",
                "area_m2": 250.0,
                "irrigation_efficiency": 0.75,
                "deficit_threshold_mm": 12.0,
            }
        ]

    def close(self) -> None:
        self.closed = True


class FakeMySQLConnection:
    def __init__(self) -> None:
        self.fake_cursor = FakeMySQLCursor()

    def cursor(self) -> FakeMySQLCursor:
        return self.fake_cursor


class StreamingJobTests(unittest.TestCase):
    def test_loads_water_balance_configuration_from_mysql_master_data(self) -> None:
        connection = FakeMySQLConnection()

        latitude, blocks = load_water_balance_config(connection)

        self.assertEqual(latitude, -6.2)
        self.assertEqual(len(blocks), 1)
        self.assertEqual(blocks[0].block_id, "BLK-09")
        self.assertEqual(blocks[0].weather_station_id, "WEATHER-09")
        self.assertEqual(blocks[0].area_m2, 250.0)
        self.assertEqual(blocks[0].irrigation_efficiency, 0.75)
        self.assertEqual(blocks[0].deficit_threshold_mm, 12.0)
        self.assertEqual(len(connection.fake_cursor.executed_queries), 2)
        self.assertTrue(connection.fake_cursor.closed)

    def test_daily_balance_only_writes_finalized_windows(self) -> None:
        query = start_soil_summary_query(
            FakeSummaryStream([]),
            lambda batch: None,
            checkpoint_dir="/persist/checkpoints/water-balances-daily-v1",
            output_mode="append",
        )
        self.assertEqual(query.output_mode, "append")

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
                                "window_duration": "5m",
                                "probe_count": 2,
                                "expected_probe_count": 2,
                                "completeness": "complete",
                            }
                        )
                    ]
                )
            ]
        )

        query = start_soil_summary_query(
            stream,
            store.store_batch,
            checkpoint_dir=(
                "/var/lib/pidc3b/checkpoints/soil-summaries-5m-v2"
            ),
            once=True,
        )

        self.assertEqual(query.output_mode, "update")
        self.assertEqual(
            query.options,
            {
                "checkpointLocation": (
                    "/var/lib/pidc3b/checkpoints/soil-summaries-5m-v2"
                )
            },
        )
        self.assertEqual(query.trigger_kwargs, {"availableNow": True})
        self.assertEqual(
            collection.documents[("BLK-01", 10, window_start)]["avg_moisture_pct"],
            32.1,
        )

    def test_resolves_distinct_versioned_persistent_checkpoints(
        self,
    ) -> None:
        checkpoint_5m, checkpoint_30m = resolve_checkpoint_dirs(
            DEFAULT_CHECKPOINT_DIR
        )

        self.assertEqual(
            checkpoint_5m,
            "/var/lib/pidc3b/checkpoints/soil-summaries-5m-v2",
        )
        self.assertEqual(
            checkpoint_30m,
            "/var/lib/pidc3b/checkpoints/soil-summaries-30m-v1",
        )
        self.assertNotEqual(checkpoint_5m, checkpoint_30m)

    def test_default_checkpoints_are_separate_and_persistent(self) -> None:
        checkpoint_5m, checkpoint_30m = resolve_checkpoint_dirs(
            DEFAULT_CHECKPOINT_DIR
        )

        self.assertEqual(
            checkpoint_5m,
            "/var/lib/pidc3b/checkpoints/soil-summaries-5m-v2",
        )
        self.assertEqual(
            checkpoint_30m,
            "/var/lib/pidc3b/checkpoints/soil-summaries-30m-v1",
        )
        self.assertNotIn("/tmp/", checkpoint_5m)
        self.assertNotIn("/tmp/", checkpoint_30m)
        self.assertNotEqual(checkpoint_5m, checkpoint_30m)

    def test_checkpoint_overrides_are_used_independently(self) -> None:
        checkpoint_dirs = resolve_checkpoint_dirs(
            DEFAULT_CHECKPOINT_DIR,
            checkpoint_dir_5m="/custom/checkpoints/soil-5m-v3",
            checkpoint_dir_30m="/custom/checkpoints/soil-30m-v2",
        )

        self.assertEqual(
            checkpoint_dirs,
            (
                "/custom/checkpoints/soil-5m-v3",
                "/custom/checkpoints/soil-30m-v2",
            ),
        )

    def test_rejects_identical_checkpoint_overrides(self) -> None:
        with self.assertRaisesRegex(ValueError, "must be different"):
            resolve_checkpoint_dirs(
                DEFAULT_CHECKPOINT_DIR,
                checkpoint_dir_5m="/persist/checkpoints/shared",
                checkpoint_dir_30m="/persist/checkpoints/shared/",
            )

    def test_rejects_equivalent_normalized_checkpoint_paths(self) -> None:
        with self.assertRaisesRegex(ValueError, "must be different"):
            resolve_checkpoint_dirs(
                DEFAULT_CHECKPOINT_DIR,
                checkpoint_dir_5m="/persist/checkpoints/shared",
                checkpoint_dir_30m="/persist/checkpoints/unused/../shared",
            )


if __name__ == "__main__":
    unittest.main()
