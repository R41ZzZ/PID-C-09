from __future__ import annotations

import argparse
import os
import posixpath
from collections.abc import Callable, Mapping
from math import isfinite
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
from streaming.water_balance import (
    BlockWaterConfig,
    MongoWaterBalanceStore,
    read_water_balance_stream,
)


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


class MySQLCursor(Protocol):
    def execute(self, query: str) -> object: ...

    def fetchone(self) -> Mapping[str, object] | None: ...

    def fetchall(self) -> list[Mapping[str, object]]: ...

    def close(self) -> object: ...


class MySQLConnection(Protocol):
    def cursor(self) -> MySQLCursor: ...


def load_water_balance_config(
    connection: MySQLConnection,
) -> tuple[float, tuple[BlockWaterConfig, ...]]:
    cursor = connection.cursor()
    try:
        cursor.execute(
            "SELECT latitude_deg FROM farm_config ORDER BY farm_id LIMIT 1"
        )
        farm = cursor.fetchone()
        if farm is None:
            raise ValueError("MySQL farm_config contains no farm")

        cursor.execute(
            "SELECT block_id, weather_station_id, area_m2, "
            "irrigation_efficiency, deficit_threshold_mm "
            "FROM blocks ORDER BY block_id"
        )
        rows = cursor.fetchall()
        if not rows:
            raise ValueError("MySQL blocks contains no irrigation blocks")

        blocks = tuple(
            BlockWaterConfig(
                block_id=str(row["block_id"]),
                weather_station_id=str(row["weather_station_id"]),
                area_m2=float(row["area_m2"]),
                irrigation_efficiency=float(row["irrigation_efficiency"]),
                deficit_threshold_mm=float(row["deficit_threshold_mm"]),
            )
            for row in rows
        )
        return float(farm["latitude_deg"]), blocks
    finally:
        cursor.close()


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
    *,
    output_mode: str = "update",
) -> StreamingQueryHandle:
    writer = (
        summary_stream.writeStream.outputMode(output_mode)
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(lambda batch_df, _batch_id: store_batch(batch_df))
    )
    if once:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Aggregate Kafka telemetry into soil summaries and daily water balances."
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
        "--irrigation-sample-seconds",
        type=float,
        default=1.0,
        help="Valve telemetry cadence in event time (60 for minute-based backfill).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available Kafka records once and exit.",
    )
    arguments = parser.parse_args()

    if arguments.shuffle_partitions < 1:
        parser.error("--shuffle-partitions must be at least 1")
    if not isfinite(arguments.irrigation_sample_seconds) or arguments.irrigation_sample_seconds <= 0:
        parser.error("--irrigation-sample-seconds must be finite and greater than zero")
    try:
        checkpoint_5m, checkpoint_30m = resolve_checkpoint_dirs(
            arguments.checkpoint_dir,
            arguments.checkpoint_dir_5m,
            arguments.checkpoint_dir_30m,
        )
    except ValueError as error:
        parser.error(str(error))
    water_checkpoint = str(
        PurePosixPath(arguments.checkpoint_dir).with_name("water-balances-daily-v1")
    )
    if posixpath.normpath(water_checkpoint) in {
        posixpath.normpath(checkpoint_5m),
        posixpath.normpath(checkpoint_30m),
    }:
        parser.error("Daily water balance requires a separate checkpoint path")

    from pyspark.sql import SparkSession
    import pymysql

    mysql_connection = pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        database=os.environ.get("MYSQL_DATABASE", "pid_c_3b"),
        user=os.environ.get("MYSQL_USER", "pid_user"),
        password=os.environ.get("MYSQL_PASSWORD", "replace-with-local-password"),
        connect_timeout=5,
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        farm_latitude_deg, blocks = load_water_balance_config(mysql_connection)
    finally:
        mysql_connection.close()

    mongo_client = MongoClient(arguments.mongo_uri, serverSelectionTimeoutMS=5000)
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
        water_store = MongoWaterBalanceStore(
            database["water_balances_daily"],
            database["irrigation_recommendations"],
            blocks=blocks,
            latitude_deg=farm_latitude_deg,
        )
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
            queries.append(
                start_soil_summary_query(
                    read_water_balance_stream(
                        spark,
                        arguments.kafka_bootstrap_servers,
                        arguments.kafka_topic,
                        arguments.irrigation_sample_seconds,
                        blocks=blocks,
                    ),
                    water_store.store_batch,
                    water_checkpoint,
                    once=arguments.once,
                    output_mode="append",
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
