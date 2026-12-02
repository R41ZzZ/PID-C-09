import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, explode, from_json, to_timestamp, window
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


EVENT_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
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


def persist_batch(batch_df, batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pidc3b"),
        user=os.getenv("POSTGRES_USER", "pidc3b"),
        password=os.getenv("POSTGRES_PASSWORD", "pidc3b_local"),
    )
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO live_zone_summary (
                        window_start,
                        window_end,
                        zone_id,
                        depth_cm,
                        avg_moisture_pct,
                        avg_soil_temp_c
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (window_start, zone_id, depth_cm)
                    DO UPDATE SET
                        window_end = EXCLUDED.window_end,
                        avg_moisture_pct = EXCLUDED.avg_moisture_pct,
                        avg_soil_temp_c = EXCLUDED.avg_soil_temp_c
                    """,
                    [
                        (
                            row.window_start,
                            row.window_end,
                            row.zone_id,
                            row.depth_cm,
                            row.avg_moisture_pct,
                            row.avg_soil_temp_c,
                        )
                        for row in rows
                    ],
                )
    finally:
        connection.close()


def main() -> None:
    spark = (
        SparkSession.builder.appName("pidc3b-live-soil-window")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "pidc3b.telemetry.v1"))
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    events = kafka_stream.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event")
    ).select("event.*")

    readings = (
        events.withColumn(
            "event_time",
            to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssX"),
        )
        .withColumn("reading", explode(col("data.depth_readings")))
        .select(
            col("event_time"),
            col("zone_id"),
            col("reading.depth_cm").alias("depth_cm"),
            col("reading.moisture_pct").alias("moisture_pct"),
            col("reading.soil_temp_c").alias("soil_temp_c"),
        )
        .where(
            col("event_time").isNotNull()
            & col("zone_id").isNotNull()
            & col("depth_cm").isNotNull()
            & col("moisture_pct").isNotNull()
            & col("soil_temp_c").isNotNull()
        )
    )

    summaries = (
        readings.withWatermark("event_time", "2 minutes")
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute"),
            col("zone_id"),
            col("depth_cm"),
        )
        .agg(
            avg("moisture_pct").alias("avg_moisture_pct"),
            avg("soil_temp_c").alias("avg_soil_temp_c"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("zone_id"),
            col("depth_cm"),
            col("avg_moisture_pct"),
            col("avg_soil_temp_c"),
        )
    )

    query = (
        summaries.writeStream.outputMode("update")
        .foreachBatch(persist_batch)
        .option(
            "checkpointLocation",
            os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/t1"),
        )
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
