from __future__ import annotations

from typing import TYPE_CHECKING

from bridge.routing import KAFKA_TOPIC
from quality.soil_validation import (
    SOIL_MOISTURE_MAX_PCT,
    SOIL_MOISTURE_MIN_PCT,
    SOIL_TEMP_MAX_C,
    SOIL_TEMP_MIN_C,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession


WATERMARK_DELAY = "10 minutes"
WINDOW_DURATIONS = {
    "5m": "5 minutes",
    "30m": "30 minutes",
}


def validate_soil_measurements(readings: DataFrame) -> DataFrame:
    from pyspark.sql import functions
    from pyspark.sql.types import NumericType

    moisture_type = readings.schema["moisture_pct"].dataType
    temperature_type = readings.schema["soil_temp_c"].dataType
    moisture = (
        functions.col("moisture_pct").cast("double")
        if isinstance(moisture_type, NumericType)
        else functions.lit(None).cast("double")
    )
    soil_temperature = (
        functions.col("soil_temp_c").cast("double")
        if isinstance(temperature_type, NumericType)
        else functions.lit(None).cast("double")
    )

    return readings.withColumn(
        "moisture_pct",
        _valid_measurement_or_null(
            moisture,
            SOIL_MOISTURE_MIN_PCT,
            SOIL_MOISTURE_MAX_PCT,
        ),
    ).withColumn(
        "soil_temp_c",
        _valid_measurement_or_null(
            soil_temperature,
            SOIL_TEMP_MIN_C,
            SOIL_TEMP_MAX_C,
        ),
    )


def _valid_measurement_or_null(
    measurement: Column,
    minimum: float,
    maximum: float,
) -> Column:
    from pyspark.sql import functions

    valid = (
        measurement.isNotNull()
        & ~functions.isnan(measurement)
        & measurement.between(minimum, maximum)
    )
    return functions.when(valid, measurement).otherwise(
        functions.lit(None).cast("double")
    )


def _parse_event_timestamp(timestamp: Column) -> Column:
    from pyspark.sql import functions

    return functions.try_to_timestamp(timestamp)


def read_soil_summary_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str = KAFKA_TOPIC,
    window_duration: str = "5m",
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
        _parse_event_timestamp(functions.col("event.timestamp")).alias(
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
    return summarize_soil_readings(readings, window_duration)


def summarize_soil_readings(
    readings: DataFrame,
    window_duration: str,
) -> DataFrame:
    from pyspark.sql import functions

    try:
        spark_window_duration = WINDOW_DURATIONS[window_duration]
    except KeyError as error:
        raise ValueError(
            "window_duration must be '5m' or '30m'"
        ) from error

    readings = validate_soil_measurements(readings)
    if readings.isStreaming:
        readings = readings.withWatermark(
            "event_timestamp",
            WATERMARK_DELAY,
        )

    # A single stateful aggregate keeps update mode while retaining equal probe weights.
    windowed = readings.groupBy(
        functions.window("event_timestamp", spark_window_duration).alias("window"),
        "zone_id",
        "depth_cm",
    ).agg(
        functions.collect_list(
            functions.struct(
                "device_id",
                "moisture_pct",
                "soil_temp_c",
            )
        ).alias("probe_readings")
    )

    probe_ids = functions.array_distinct(
        functions.transform(
            functions.col("probe_readings"),
            lambda reading: reading["device_id"],
        )
    )
    windowed = windowed.withColumn(
        "probe_means",
        functions.transform(
            probe_ids,
            lambda device_id: _probe_means(
                functions.col("probe_readings"),
                device_id,
                functions,
            ),
        ),
    )

    valid_moisture_probes = functions.filter(
        functions.col("probe_means"),
        lambda probe: probe["avg_moisture_pct"].isNotNull(),
    )
    windowed = windowed.withColumn(
        "probe_count",
        functions.size(valid_moisture_probes),
    ).withColumn(
        "avg_moisture_pct",
        _average_probe_field(
            valid_moisture_probes,
            "avg_moisture_pct",
            functions.col("probe_count"),
            functions,
        ),
    )
    valid_temperature_probes = functions.filter(
        functions.col("probe_means"),
        lambda probe: probe["avg_soil_temp_c"].isNotNull(),
    )
    windowed = windowed.withColumn(
        "avg_soil_temp_c",
        _average_probe_field(
            valid_temperature_probes,
            "avg_soil_temp_c",
            functions.size(valid_temperature_probes),
            functions,
        ),
    ).withColumn(
        "completeness",
        functions.when(
            functions.col("probe_count") == 2,
            functions.lit("complete"),
        )
        .when(
            functions.col("probe_count") == 1,
            functions.lit("incomplete"),
        )
        .otherwise(functions.lit("unavailable")),
    )

    return windowed.select(
        "zone_id",
        "depth_cm",
        functions.col("window.start").alias("window_start"),
        functions.col("window.end").alias("window_end"),
        functions.col("avg_moisture_pct"),
        functions.col("avg_soil_temp_c"),
        functions.lit(window_duration).alias("window_duration"),
        functions.col("probe_count"),
        functions.lit(2).alias("expected_probe_count"),
        functions.col("completeness"),
    )


def _probe_means(probe_readings, device_id, functions):
    readings_for_probe = functions.filter(
        probe_readings,
        lambda reading: reading["device_id"] == device_id,
    )
    moisture_values = functions.filter(
        readings_for_probe,
        lambda reading: reading["moisture_pct"].isNotNull(),
    )
    moisture_count = functions.size(moisture_values)
    moisture_mean = functions.when(
        moisture_count > 0,
        functions.aggregate(
            moisture_values,
            functions.lit(0.0),
            lambda total, reading: total + reading["moisture_pct"],
        )
        / moisture_count,
    ).otherwise(functions.lit(None).cast("double"))

    temperature_values = functions.filter(
        readings_for_probe,
        lambda reading: reading["soil_temp_c"].isNotNull(),
    )
    temperature_count = functions.size(temperature_values)
    temperature_mean = functions.when(
        temperature_count > 0,
        functions.aggregate(
            temperature_values,
            functions.lit(0.0),
            lambda total, reading: total + reading["soil_temp_c"],
        )
        / temperature_count,
    ).otherwise(functions.lit(None).cast("double"))

    return functions.struct(
        moisture_mean.alias("avg_moisture_pct"),
        temperature_mean.alias("avg_soil_temp_c"),
    )


def _average_probe_field(probes, field, count, functions):
    return functions.when(
        count > 0,
        functions.aggregate(
            probes,
            functions.lit(0.0),
            lambda total, probe: total + probe[field],
        )
        / count,
    ).otherwise(functions.lit(None).cast("double"))
