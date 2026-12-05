from __future__ import annotations

import argparse
import posixpath
from collections.abc import Callable
from pathlib import PurePosixPath
from typing import Protocol

from pymongo import MongoClient

from bridge.routing import KAFKA_TOPIC
from streaming.mongo_summary import (
    MongoSoilAlertStore,
    MongoSummaryStore,
    SummaryBatch,
)
from streaming.spark_summary import read_soil_summary_stream


DEFAULT_SUMMARY_COLLECTION = "soil_summaries_5m"
DEFAULT_SUMMARY_COLLECTION_30M = "soil_summaries_30m"
DEFAULT_ALERTS_COLLECTION = "soil_alerts"
DEFAULT_ALERT_STATE_COLLECTION = "soil_alert_state"
DEFAULT_CHECKPOINT_DIR = (
    "/var/lib/pidc3b/checkpoints/soil-summaries-5m"
)


class StreamingQueryHandle(Protocol):
    def awaitTermination(self) -> object: ...


class StreamWriter(Protocol):
    def outputMode(self, mode: str) -> StreamWriter: ...

    def option(self, key: str, value: str) -> StreamWriter: ...

    def trigger(self, **kwargs: object) -> StreamWriter: ...

    def foreachBatch(
        self,
        handler: Callable[[SummaryBatch, int], None],
    ) -> StreamWriter: ...

    def start(self) -> StreamingQueryHandle: ...


class WritableStream(Protocol):
    @property
    def writeStream(self) -> StreamWriter: ...


def resolve_checkpoint_dirs(
    checkpoint_base_dir: str,
    checkpoint_dir_5m: str | None = None,
    checkpoint_dir_30m: str | None = None,
) -> tuple[str, str]:
    checkpoint_base = PurePosixPath(checkpoint_base_dir)
    checkpoint_30m_name = (
        "soil-summaries-30m-v1"
        if checkpoint_base.name == "soil-summaries-5m"
        else checkpoint_base.name + "-30m-v1"
    )
    paths = (
        checkpoint_dir_5m
        or str(checkpoint_base.with_name(checkpoint_base.name + "-v2")),
        checkpoint_dir_30m
        or str(checkpoint_base.with_name(checkpoint_30m_name)),
    )
    if posixpath.normpath(paths[0]) == posixpath.normpath(paths[1]):
        raise ValueError("5m and 30m checkpoint paths must be different")
    return paths


def start_soil_summary_query(
    summary_stream: WritableStream,
    store_batch: Callable[[SummaryBatch], None],
    checkpoint_dir: str,
    once: bool = False,
) -> StreamingQueryHandle:
    writer = (
        summary_stream.writeStream.outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(lambda batch_df, _batch_id: store_batch(batch_df))
    )
    if once:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Aggregate Kafka soil telemetry into independent 5- and 30-minute windows."
    )
    parser.add_argument(
        "--kafka-bootstrap-servers",
        default="127.0.0.1:9092",
    )
    parser.add_argument("--kafka-topic", default=KAFKA_TOPIC)
    parser.add_argument(
        "--mongo-uri",
        default="mongodb://127.0.0.1:27017",
    )
    parser.add_argument("--mongo-database", default="pidc3b")
    parser.add_argument(
        "--mongo-collection",
        default=DEFAULT_SUMMARY_COLLECTION,
    )
    parser.add_argument(
        "--mongo-collection-30m",
        default=DEFAULT_SUMMARY_COLLECTION_30M,
    )
    parser.add_argument(
        "--mongo-alerts-collection",
        default=DEFAULT_ALERTS_COLLECTION,
    )
    parser.add_argument(
        "--mongo-alert-state-collection",
        default=DEFAULT_ALERT_STATE_COLLECTION,
    )
    parser.add_argument(
        "--checkpoint-dir",
        default=DEFAULT_CHECKPOINT_DIR,
        help=(
            "Base path used to derive separate versioned query checkpoint directories."
        ),
    )
    parser.add_argument(
        "--checkpoint-dir-5m",
        default=None,
        help="Override the versioned 5m checkpoint path.",
    )
    parser.add_argument(
        "--checkpoint-dir-30m",
        default=None,
        help="Override the 30m checkpoint path.",
    )
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=2,
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available Kafka records once and exit.",
    )
    arguments = parser.parse_args()

    if arguments.shuffle_partitions < 1:
        parser.error("--shuffle-partitions must be at least 1")
    try:
        checkpoint_5m, checkpoint_30m = resolve_checkpoint_dirs(
            arguments.checkpoint_dir,
            arguments.checkpoint_dir_5m,
            arguments.checkpoint_dir_30m,
        )
    except ValueError as error:
        parser.error(str(error))

    from pyspark.sql import SparkSession

    mongo_client = MongoClient(
        arguments.mongo_uri,
        serverSelectionTimeoutMS=5000,
    )
    try:
        mongo_client.admin.command("ping")
        database = mongo_client[arguments.mongo_database]
        alert_store = MongoSoilAlertStore(
            database[arguments.mongo_alerts_collection],
            database[arguments.mongo_alert_state_collection],
        )
        summary_stores = {
            "5m": MongoSummaryStore(
                database[arguments.mongo_collection],
                alert_store=alert_store,
            ),
            "30m": MongoSummaryStore(
                database[arguments.mongo_collection_30m],
                alert_store=alert_store,
            ),
        }
        spark = (
            SparkSession.builder.appName("pidc3b-soil-summaries")
            .config(
                "spark.sql.shuffle.partitions",
                str(arguments.shuffle_partitions),
            )
            .getOrCreate()
        )
        try:
            queries = []
            for window_duration, checkpoint_dir in (
                ("5m", checkpoint_5m),
                ("30m", checkpoint_30m),
            ):
                summary_stream = read_soil_summary_stream(
                    spark,
                    arguments.kafka_bootstrap_servers,
                    arguments.kafka_topic,
                    window_duration=window_duration,
                )
                queries.append(
                    start_soil_summary_query(
                        summary_stream,
                        summary_stores[window_duration].store_batch,
                        checkpoint_dir,
                        once=arguments.once,
                    )
                )
            if arguments.once:
                for query in queries:
                    query.awaitTermination()
            else:
                spark.streams.awaitAnyTermination()
        finally:
            spark.stop()
    finally:
        mongo_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
