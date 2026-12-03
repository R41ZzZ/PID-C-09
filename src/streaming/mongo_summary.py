from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Protocol


SUMMARY_KEY_FIELDS = ("zone_id", "depth_cm", "window_start")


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


class MongoSummaryStore:
    def __init__(self, collection: SummaryCollection) -> None:
        self._collection = collection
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
