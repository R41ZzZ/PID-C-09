from __future__ import annotations

from typing import TYPE_CHECKING

from bridge.routing import KAFKA_TOPIC

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


WATERMARK_DELAY = "10 minutes"


def read_soil_summary_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str = KAFKA_TOPIC,
) -> DataFrame:
    from pyspark.sql import functions as functions
    from pyspark.sql.types import (
        ArrayType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    event_schema = StructType(
        [
            StructField("device_id", StringType()),
            StructField("device_type", StringType()),
            StructField("zone_id", StringType()),
            StructField("timestamp", StringType()),
            StructField(
                "data",
                StructType(
                    [
                        StructField(
                            "depth_readings",
                            ArrayType(
                                StructType(
                                    [
                                        StructField("depth_cm", IntegerType()),
                                        StructField("moisture_pct", DoubleType()),
                                        StructField("soil_temp_c", DoubleType()),
                                    ]
                                )
                            ),
                        )
                    ]
                ),
            ),
        ]
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    kafka_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    soil_events = kafka_events.select(
        functions.from_json(
            functions.col("value").cast("string"),
            event_schema,
        ).alias("event")
    ).filter(functions.col("event.device_type") == "soil_sensor")

    readings = soil_events.select(
        functions.col("event.device_id").alias("device_id"),
        functions.col("event.zone_id").alias("zone_id"),
        functions.to_timestamp(functions.col("event.timestamp")).alias(
            "event_timestamp"
        ),
        functions.explode(
            functions.col("event.data.depth_readings")
        ).alias("reading"),
    ).select(
        "device_id",
        "zone_id",
        "event_timestamp",
        functions.col("reading.depth_cm").alias("depth_cm"),
        functions.col("reading.moisture_pct").alias("moisture_pct"),
        functions.col("reading.soil_temp_c").alias("soil_temp_c"),
    ).filter(
        functions.col("device_id").isNotNull()
        & functions.col("zone_id").isNotNull()
        & functions.col("event_timestamp").isNotNull()
        & functions.col("depth_cm").isNotNull()
    )

    summaries = readings.withWatermark(
        "event_timestamp",
        WATERMARK_DELAY,
    ).groupBy(
        functions.window("event_timestamp", "5 minutes").alias("window"),
        "zone_id",
        "depth_cm",
    ).agg(
        functions.avg("moisture_pct").alias("avg_moisture_pct"),
        functions.avg("soil_temp_c").alias("avg_soil_temp_c"),
    )

    return summaries.select(
        "zone_id",
        "depth_cm",
        functions.col("window.start").alias("window_start"),
        functions.col("window.end").alias("window_end"),
        "avg_moisture_pct",
        "avg_soil_temp_c",
    )
