import importlib.util
import unittest
from datetime import datetime

from streaming.spark_summary import (
    _parse_event_timestamp,
    summarize_soil_readings,
    validate_soil_measurements,
)


@unittest.skipUnless(
    importlib.util.find_spec("pyspark") is not None,
    "PySpark is required for Spark DataFrame validation tests",
)
class SparkSummaryValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("pidc3b-soil-validation-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_masks_invalid_fields_independently_using_native_spark_expressions(
        self,
    ) -> None:
        from pyspark.sql.types import (
            DoubleType,
            StringType,
            StructField,
            StructType,
        )

        schema = StructType(
            [
                StructField("case", StringType(), nullable=False),
                StructField("moisture_pct", DoubleType(), nullable=True),
                StructField("soil_temp_c", DoubleType(), nullable=True),
            ]
        )
        input_rows = [
            ("minimums", 0.0, -10.0),
            ("maximums", 100.0, 60.0),
            ("low_moisture", 10.0, 24.0),
            ("invalid_moisture_only", 101.0, 24.0),
            ("invalid_temperature_only", 50.0, 61.0),
            ("null_values", None, None),
            ("nan_values", float("nan"), float("nan")),
            ("positive_infinity", float("inf"), float("inf")),
            ("negative_infinity", float("-inf"), float("-inf")),
        ]
        readings = self.spark.createDataFrame(input_rows, schema)

        validated = validate_soil_measurements(readings)
        actual = {
            row["case"]: (row["moisture_pct"], row["soil_temp_c"])
            for row in validated.collect()
        }

        self.assertEqual(actual["minimums"], (0.0, -10.0))
        self.assertEqual(actual["maximums"], (100.0, 60.0))
        self.assertEqual(actual["low_moisture"], (10.0, 24.0))
        self.assertEqual(actual["invalid_moisture_only"], (None, 24.0))
        self.assertEqual(actual["invalid_temperature_only"], (50.0, None))
        for case in (
            "null_values",
            "nan_values",
            "positive_infinity",
            "negative_infinity",
        ):
            with self.subTest(case=case):
                self.assertEqual(actual[case], (None, None))

    def test_rejects_boolean_and_string_measurement_columns(self) -> None:
        from pyspark.sql.types import (
            BooleanType,
            StringType,
            StructField,
            StructType,
        )

        schema = StructType(
            [
                StructField("moisture_pct", StringType(), nullable=True),
                StructField("soil_temp_c", BooleanType(), nullable=True),
            ]
        )
        readings = self.spark.createDataFrame([("10", True)], schema)

        actual = validate_soil_measurements(readings).first()

        self.assertIsNone(actual["moisture_pct"])
        self.assertIsNone(actual["soil_temp_c"])

    def test_parses_valid_timestamp_formats_and_nulls_malformed_values(
        self,
    ) -> None:
        from pyspark.sql import functions
        from pyspark.sql.types import StringType, StructField, StructType

        self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        readings = self.spark.createDataFrame(
            [
                ("utc", "2026-12-01T09:15:00Z"),
                ("wib_offset", "2026-12-01T16:15:00+07:00"),
                ("epoch_seconds", "1796116526"),
                ("slash_local", "01/12/2026 16:15:00 WIB"),
                ("unparseable", "INVALID_TIMESTAMP_PAYLOAD"),
            ],
            StructType(
                [
                    StructField("case", StringType(), nullable=False),
                    StructField("timestamp", StringType(), nullable=True),
                ]
            ),
        )

        parsed = readings.select(
            "case",
            _parse_event_timestamp(
                functions.col("timestamp")
            ).alias("event_timestamp"),
        )
        actual = {
            row["case"]: row["event_timestamp"]
            for row in parsed.collect()
        }

        self.assertIsNotNone(actual["utc"])
        self.assertEqual(actual["utc"], actual["wib_offset"])
        for case in ("epoch_seconds", "slash_local", "unparseable"):
            with self.subTest(case=case):
                self.assertIsNone(actual[case])

    def test_aggregates_probe_means_equally_in_both_window_sizes(self) -> None:
        from pyspark.sql.types import (
            DoubleType,
            IntegerType,
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType(
            [
                StructField("device_id", StringType(), nullable=False),
                StructField("zone_id", StringType(), nullable=False),
                StructField("event_timestamp", TimestampType(), nullable=False),
                StructField("depth_cm", IntegerType(), nullable=False),
                StructField("moisture_pct", DoubleType(), nullable=True),
                StructField("soil_temp_c", DoubleType(), nullable=True),
            ]
        )
        readings = self.spark.createDataFrame(
            [
                ("probe-a", "BLK-01", datetime(2026, 1, 1, 9, 0), 10, 20.0, 20.0),
                ("probe-a", "BLK-01", datetime(2026, 1, 1, 9, 1), 10, 40.0, 22.0),
                ("probe-b", "BLK-01", datetime(2026, 1, 1, 9, 1), 10, 100.0, 70.0),
                ("probe-a", "BLK-01", datetime(2026, 1, 1, 9, 6), 10, 60.0, 24.0),
            ],
            schema,
        )

        summaries_5m = {
            row["window_start"]: row
            for row in summarize_soil_readings(readings, "5m").collect()
        }
        summary_5m = summaries_5m[datetime(2026, 1, 1, 9, 0)]
        self.assertEqual(summary_5m["avg_moisture_pct"], 65.0)
        self.assertEqual(summary_5m["probe_count"], 2)
        self.assertEqual(summary_5m["completeness"], "complete")
        self.assertEqual(summary_5m["avg_soil_temp_c"], 21.0)
        self.assertEqual(
            summaries_5m[datetime(2026, 1, 1, 9, 5)]["completeness"],
            "incomplete",
        )

        summary_30m = summarize_soil_readings(readings, "30m").first()
        self.assertEqual(summary_30m["avg_moisture_pct"], 70.0)
        self.assertEqual(summary_30m["probe_count"], 2)
        self.assertEqual(summary_30m["completeness"], "complete")

    def test_unavailable_moisture_does_not_discard_valid_temperature(self) -> None:
        from pyspark.sql.types import (
            DoubleType,
            IntegerType,
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType(
            [
                StructField("device_id", StringType(), nullable=False),
                StructField("zone_id", StringType(), nullable=False),
                StructField("event_timestamp", TimestampType(), nullable=False),
                StructField("depth_cm", IntegerType(), nullable=False),
                StructField("moisture_pct", DoubleType(), nullable=True),
                StructField("soil_temp_c", DoubleType(), nullable=True),
            ]
        )
        readings = self.spark.createDataFrame(
            [
                ("probe-a", "BLK-01", datetime(2026, 1, 1, 9, 0), 10, None, 70.0),
                ("probe-b", "BLK-01", datetime(2026, 1, 1, 9, 0), 10, 101.0, 25.0),
            ],
            schema,
        )

        summary = summarize_soil_readings(readings, "5m").first()

        self.assertIsNone(summary["avg_moisture_pct"])
        self.assertEqual(summary["probe_count"], 0)
        self.assertEqual(summary["completeness"], "unavailable")
        self.assertEqual(summary["avg_soil_temp_c"], 25.0)

    def test_empty_input_does_not_create_a_summary(self) -> None:
        from pyspark.sql.types import (
            DoubleType,
            IntegerType,
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType(
            [
                StructField("device_id", StringType(), nullable=False),
                StructField("zone_id", StringType(), nullable=False),
                StructField("event_timestamp", TimestampType(), nullable=False),
                StructField("depth_cm", IntegerType(), nullable=False),
                StructField("moisture_pct", DoubleType(), nullable=True),
                StructField("soil_temp_c", DoubleType(), nullable=True),
            ]
        )
        readings = self.spark.createDataFrame([], schema)

        self.assertEqual(summarize_soil_readings(readings, "5m").count(), 0)


if __name__ == "__main__":
    unittest.main()
