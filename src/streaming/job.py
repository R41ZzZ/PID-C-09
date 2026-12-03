from __future__ import annotations

import argparse
from collections.abc import Callable
from typing import Protocol

from pymongo import MongoClient

from bridge.routing import KAFKA_TOPIC
from streaming.mongo_summary import MongoSummaryStore, SummaryBatch
from streaming.spark_summary import read_soil_summary_stream


DEFAULT_SUMMARY_COLLECTION = "soil_summaries_5m"
DEFAULT_CHECKPOINT_DIR = "/tmp/pidc3b-checkpoints/soil-summaries-5m"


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
        description="Aggregate Kafka soil telemetry in 5-minute Spark windows and upsert into MongoDB."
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
        "--checkpoint-dir",
        default=DEFAULT_CHECKPOINT_DIR,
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

    from pyspark.sql import SparkSession

    mongo_client = MongoClient(
        arguments.mongo_uri,
        serverSelectionTimeoutMS=5000,
    )
    try:
        mongo_client.admin.command("ping")
        summary_store = MongoSummaryStore(
            mongo_client[arguments.mongo_database][arguments.mongo_collection]
        )
        spark = (
            SparkSession.builder.appName("pidc3b-soil-summary-5m")
            .config(
                "spark.sql.shuffle.partitions",
                str(arguments.shuffle_partitions),
            )
            .getOrCreate()
        )
        try:
            summary_stream = read_soil_summary_stream(
                spark,
                arguments.kafka_bootstrap_servers,
                arguments.kafka_topic,
            )
            query = start_soil_summary_query(
                summary_stream,
                summary_store.store_batch,
                arguments.checkpoint_dir,
                once=arguments.once,
            )
            query.awaitTermination()
        finally:
            spark.stop()
    finally:
        mongo_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
