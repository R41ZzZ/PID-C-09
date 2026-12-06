from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from math import acos, cos, isfinite, pi, sin, sqrt, tan
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


FARM_LATITUDE_DEG = -6.2
EFFECTIVE_RAINFALL_FRACTION = 0.95
WATER_BALANCE_WATERMARK = "10 minutes"


@dataclass(frozen=True)
class BlockWaterConfig:
    block_id: str
    weather_station_id: str
    area_m2: float
    irrigation_efficiency: float
    deficit_threshold_mm: float


DEFAULT_BLOCKS = (
    BlockWaterConfig("BLK-01", "WEATHER-01", 100.0, 0.80, 10.0),
    BlockWaterConfig("BLK-02", "WEATHER-01", 100.0, 0.80, 10.0),
    BlockWaterConfig("BLK-03", "WEATHER-01", 100.0, 0.80, 10.0),
    BlockWaterConfig("BLK-04", "WEATHER-02", 100.0, 0.80, 10.0),
    BlockWaterConfig("BLK-05", "WEATHER-02", 100.0, 0.80, 10.0),
    BlockWaterConfig("BLK-06", "WEATHER-02", 100.0, 0.80, 10.0),
)


@dataclass(frozen=True)
class DailyWaterObservation:
    block_id: str
    day: str
    air_temp_min_c: float
    air_temp_max_c: float
    air_temp_mean_c: float
    rainfall_mm: float
    irrigation_volume_l: float


@dataclass(frozen=True)
class DailyWaterBalance:
    block_id: str
    day: str
    et0_mm: float
    effective_rainfall_mm: float
    effective_irrigation_mm: float
    deficit_mm: float
    recommendation_status: str
    recommended_volume_l: float | None


def hargreaves_samani_et0_mm(
    air_temp_min_c: float,
    air_temp_max_c: float,
    air_temp_mean_c: float,
    latitude_deg: float,
    day_of_year: int,
) -> float:
    """Calculate daily reference ET (mm/day) using Hargreaves-Samani."""
    temperatures = (air_temp_min_c, air_temp_max_c, air_temp_mean_c)
    if any(not isfinite(value) for value in temperatures):
        raise ValueError("Air temperatures must be finite")
    if air_temp_max_c < air_temp_min_c:
        raise ValueError("Maximum air temperature must not be below minimum")
    if not isfinite(latitude_deg) or not -90.0 <= latitude_deg <= 90.0:
        raise ValueError("Latitude must be finite and between -90 and 90 degrees")
    if isinstance(day_of_year, bool) or not 1 <= day_of_year <= 366:
        raise ValueError("day_of_year must be between 1 and 366")

    latitude_rad = latitude_deg * pi / 180.0
    inverse_distance = 1.0 + 0.033 * cos(2.0 * pi * day_of_year / 365.0)
    solar_declination = 0.409 * sin(2.0 * pi * day_of_year / 365.0 - 1.39)
    sunset_hour_angle = acos(
        min(1.0, max(-1.0, -tan(latitude_rad) * tan(solar_declination)))
    )
    extraterrestrial_radiation = (
        (24.0 * 60.0 / pi)
        * 0.0820
        * inverse_distance
        * (
            sunset_hour_angle * sin(latitude_rad) * sin(solar_declination)
            + cos(latitude_rad)
            * cos(solar_declination)
            * sin(sunset_hour_angle)
        )
    )
    temperature_range = max(0.0, air_temp_max_c - air_temp_min_c)
    return max(
        0.0,
        0.0023
        * (air_temp_mean_c + 17.8)
        * sqrt(temperature_range)
        * (0.408 * extraterrestrial_radiation),
    )


def calculate_daily_water_balances(
    observations: Iterable[DailyWaterObservation],
    blocks: Iterable[BlockWaterConfig] = DEFAULT_BLOCKS,
    latitude_deg: float = FARM_LATITUDE_DEG,
) -> list[DailyWaterBalance]:
    block_by_id = {block.block_id: block for block in blocks}
    previous_deficit: dict[str, float] = {}
    seen_days: set[tuple[str, str]] = set()
    balances: list[DailyWaterBalance] = []

    for observation in sorted(
        observations,
        key=lambda item: (item.block_id, item.day),
    ):
        key = (observation.block_id, observation.day)
        if key in seen_days:
            raise ValueError("Only one daily observation is allowed per block and day")
        seen_days.add(key)

        try:
            block = block_by_id[observation.block_id]
        except KeyError as error:
            raise ValueError(
                f"No water-balance configuration for {observation.block_id}"
            ) from error
        if block.area_m2 <= 0.0:
            raise ValueError("Block area must be greater than zero")
        if not 0.0 < block.irrigation_efficiency <= 1.0:
            raise ValueError("Irrigation efficiency must be greater than 0 and at most 1")
        if block.deficit_threshold_mm < 0.0:
            raise ValueError("Deficit threshold must not be negative")

        rainfall_mm = _finite_nonnegative(observation.rainfall_mm, "rainfall_mm")
        irrigation_volume_l = _finite_nonnegative(
            observation.irrigation_volume_l,
            "irrigation_volume_l",
        )
        day_of_year = _parse_day_of_year(observation.day)
        et0_mm = hargreaves_samani_et0_mm(
            observation.air_temp_min_c,
            observation.air_temp_max_c,
            observation.air_temp_mean_c,
            latitude_deg,
            day_of_year,
        )
        effective_rainfall_mm = rainfall_mm * EFFECTIVE_RAINFALL_FRACTION
        effective_irrigation_mm = (
            irrigation_volume_l / block.area_m2 * block.irrigation_efficiency
        )
        deficit_mm = max(
            0.0,
            previous_deficit.get(observation.block_id, 0.0)
            + et0_mm
            - effective_rainfall_mm
            - effective_irrigation_mm,
        )
        previous_deficit[observation.block_id] = deficit_mm

        recommended_volume_l: float | None = None
        recommendation_status = "not_needed"
        if deficit_mm > block.deficit_threshold_mm:
            if rainfall_mm > 0.0:
                recommendation_status = "deferred_rain"
            else:
                recommendation_status = "recommended"
                recommended_volume_l = (
                    (deficit_mm - block.deficit_threshold_mm)
                    * block.area_m2
                    / block.irrigation_efficiency
                )

        balances.append(
            DailyWaterBalance(
                block_id=observation.block_id,
                day=observation.day,
                et0_mm=et0_mm,
                effective_rainfall_mm=effective_rainfall_mm,
                effective_irrigation_mm=effective_irrigation_mm,
                deficit_mm=deficit_mm,
                recommendation_status=recommendation_status,
                recommended_volume_l=recommended_volume_l,
            )
        )
    return balances


class WaterBalanceRow(Protocol):
    def asDict(self, recursive: bool = False) -> dict[str, object]: ...


class WaterBalanceBatch(Protocol):
    def toLocalIterator(self) -> Iterable[WaterBalanceRow]: ...


class WaterBalanceCollection(Protocol):
    def create_index(
        self,
        keys: list[tuple[str, int]],
        unique: bool = False,
    ) -> object: ...

    def find(self, filter: Mapping[str, object]) -> Iterable[Mapping[str, object]]: ...

    def replace_one(
        self,
        filter: Mapping[str, object],
        replacement: Mapping[str, object],
        upsert: bool = False,
    ) -> object: ...

    def delete_one(self, filter: Mapping[str, object]) -> object: ...


class MongoWaterBalanceStore:
    def __init__(
        self,
        daily_collection: WaterBalanceCollection,
        recommendations_collection: WaterBalanceCollection,
        blocks: Iterable[BlockWaterConfig] = DEFAULT_BLOCKS,
        latitude_deg: float = FARM_LATITUDE_DEG,
    ) -> None:
        self._daily = daily_collection
        self._recommendations = recommendations_collection
        self._blocks = tuple(blocks)
        self._latitude_deg = latitude_deg
        self._daily.create_index(
            [("block_id", 1), ("day", 1)],
            unique=True,
        )
        self._recommendations.create_index(
            [("block_id", 1), ("day", 1)],
            unique=True,
        )

    def store_batch(self, batch: WaterBalanceBatch) -> None:
        affected_blocks: set[str] = set()
        for row in batch.toLocalIterator():
            document = row.asDict(recursive=True)
            block_id = _required_string(document, "block_id")
            day = _required_string(document, "day")
            key = {"block_id": block_id, "day": day}
            self._daily.replace_one(
                key,
                {
                    **key,
                    "air_temp_min_c": document["air_temp_min_c"],
                    "air_temp_max_c": document["air_temp_max_c"],
                    "air_temp_mean_c": document["air_temp_mean_c"],
                    "rainfall_mm": document["rainfall_mm"],
                    "irrigation_volume_l": document["irrigation_volume_l"],
                },
                upsert=True,
            )
            affected_blocks.add(block_id)

        for block_id in sorted(affected_blocks):
            stored = [
                _observation_from_document(document)
                for document in self._daily.find({"block_id": block_id})
            ]
            balances = calculate_daily_water_balances(
                stored,
                self._blocks,
                self._latitude_deg,
            )
            observations_by_day = {item.day: item for item in stored}
            for balance in balances:
                observation = observations_by_day[balance.day]
                key = {"block_id": balance.block_id, "day": balance.day}
                self._daily.replace_one(
                    key,
                    {
                        **key,
                        "air_temp_min_c": observation.air_temp_min_c,
                        "air_temp_max_c": observation.air_temp_max_c,
                        "air_temp_mean_c": observation.air_temp_mean_c,
                        "rainfall_mm": observation.rainfall_mm,
                        "irrigation_volume_l": observation.irrigation_volume_l,
                        "et0_mm": balance.et0_mm,
                        "effective_rainfall_mm": balance.effective_rainfall_mm,
                        "effective_irrigation_mm": balance.effective_irrigation_mm,
                        "deficit_mm": balance.deficit_mm,
                        "recommendation_status": balance.recommendation_status,
                    },
                    upsert=True,
                )
                if balance.recommended_volume_l is None:
                    self._recommendations.delete_one(key)
                else:
                    self._recommendations.replace_one(
                        key,
                        {
                            **key,
                            "deficit_mm": balance.deficit_mm,
                            "deficit_threshold_mm": _block_config(
                                self._blocks,
                                block_id,
                            ).deficit_threshold_mm,
                            "recommended_volume_l": balance.recommended_volume_l,
                            "status": balance.recommendation_status,
                        },
                        upsert=True,
                    )


def read_water_balance_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    irrigation_sample_seconds: float = 1.0,
    *,
    blocks: Iterable[BlockWaterConfig] = DEFAULT_BLOCKS,
) -> DataFrame:
    from pyspark.sql import functions
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    if not isfinite(irrigation_sample_seconds) or irrigation_sample_seconds <= 0.0:
        raise ValueError("irrigation_sample_seconds must be finite and greater than 0")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    event_schema = StructType(
        [
            StructField("device_id", StringType()),
            StructField("device_type", StringType()),
            StructField("timestamp", StringType()),
            StructField(
                "data",
                StructType(
                    [
                        StructField("air_temp_c", DoubleType()),
                        StructField("rain_mm", DoubleType()),
                        StructField("valve_open", BooleanType()),
                        StructField("flow_lpm", DoubleType()),
                    ]
                ),
            ),
        ]
    )
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            functions.from_json(
                functions.col("value").cast("string"),
                event_schema,
            ).alias("event")
        )
        .select("event.*")
        .withColumn(
            "event_timestamp",
            functions.try_to_timestamp(functions.col("timestamp")),
        )
        .filter(functions.col("event_timestamp").isNotNull())
        .withWatermark("event_timestamp", WATER_BALANCE_WATERMARK)
    )

    configured_blocks = tuple(blocks)
    if not configured_blocks:
        raise ValueError("At least one block is required for water-balance streaming")

    blocks_by_station: dict[str, list[str]] = {}
    for block in configured_blocks:
        blocks_by_station.setdefault(block.weather_station_id, []).append(block.block_id)
    station_map = functions.create_map(*[
        column
        for station, blocks in blocks_by_station.items()
        for column in (functions.lit(station), functions.array(*map(functions.lit, blocks)))
    ])
    temperature = functions.col("data.air_temp_c")
    rain = functions.col("data.rain_mm")
    flow = functions.col("data.flow_lpm")
    weather_rows = events.filter(
        functions.col("device_type") == "weather_station"
    ).select(
        "event_timestamp",
        functions.explode(functions.element_at(station_map, functions.col("device_id"))).alias("block_id"),
        functions.when(temperature.between(-40.0, 60.0), temperature).alias("air_temp_c"),
        functions.when((rain >= 0.0) & (rain < float("inf")), rain).alias("rainfall_mm"),
        functions.lit(0.0).alias("irrigation_volume_l"),
    )
    valve_rows = events.filter(
        functions.col("device_type") == "irrigation_valve"
    ).select(
        "event_timestamp",
        functions.regexp_extract(
            "device_id",
            r"^VALVE-(.+)$",
            1,
        ).alias("block_id"),
        functions.lit(None).cast("double").alias("air_temp_c"),
        functions.lit(None).cast("double").alias("rainfall_mm"),
        functions.when(
            functions.col("data.valve_open") & (flow >= 0.0) & (flow < float("inf")),
            flow * (irrigation_sample_seconds / 60.0),
        )
        .otherwise(functions.lit(0.0))
        .alias("irrigation_volume_l"),
    ).filter(
        functions.col("block_id").isin(
            [block.block_id for block in configured_blocks]
        )
    )

    daily = weather_rows.unionByName(valve_rows).groupBy(
        # Midnight in Jakarta is 17:00 UTC on the preceding day.
        functions.window("event_timestamp", "1 day", startTime="17 hours").alias("window"),
        "block_id",
    ).agg(
        functions.min("air_temp_c").alias("air_temp_min_c"),
        functions.max("air_temp_c").alias("air_temp_max_c"),
        functions.avg("air_temp_c").alias("air_temp_mean_c"),
        functions.sum("rainfall_mm").alias("rainfall_mm"),
        functions.sum("irrigation_volume_l").alias("irrigation_volume_l"),
    )
    return daily.select(
        "block_id",
        functions.date_format(
            functions.from_utc_timestamp("window.start", "Asia/Jakarta"),
            "yyyy-MM-dd",
        ).alias("day"),
        "air_temp_min_c",
        "air_temp_max_c",
        "air_temp_mean_c",
        "rainfall_mm",
        "irrigation_volume_l",
    ).filter(
        functions.col("air_temp_min_c").isNotNull()
        & functions.col("air_temp_max_c").isNotNull()
        & functions.col("air_temp_mean_c").isNotNull()
        & functions.col("rainfall_mm").isNotNull()
    )


def _parse_day_of_year(day: str) -> int:
    try:
        return datetime.strptime(day, "%Y-%m-%d").timetuple().tm_yday
    except ValueError as error:
        raise ValueError("day must use YYYY-MM-DD format") from error


def _finite_nonnegative(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a non-negative number")
    result = float(value)
    if not isfinite(result) or result < 0.0:
        raise ValueError(f"{field} must be a finite non-negative number")
    return result


def _required_string(document: Mapping[str, object], field: str) -> str:
    value = document.get(field)
    if not isinstance(value, str) or not value:
        raise ValueError(f"Daily water-balance row must contain {field}")
    return value


def _observation_from_document(
    document: Mapping[str, object],
) -> DailyWaterObservation:
    return DailyWaterObservation(
        block_id=_required_string(document, "block_id"),
        day=_required_string(document, "day"),
        air_temp_min_c=_finite_number(document.get("air_temp_min_c"), "air_temp_min_c"),
        air_temp_max_c=_finite_number(document.get("air_temp_max_c"), "air_temp_max_c"),
        air_temp_mean_c=_finite_number(
            document.get("air_temp_mean_c"),
            "air_temp_mean_c",
        ),
        rainfall_mm=_finite_nonnegative(document.get("rainfall_mm"), "rainfall_mm"),
        irrigation_volume_l=_finite_nonnegative(
            document.get("irrigation_volume_l"),
            "irrigation_volume_l",
        ),
    )


def _finite_number(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a finite number")
    result = float(value)
    if not isfinite(result):
        raise ValueError(f"{field} must be a finite number")
    return result


def _block_config(
    blocks: Iterable[BlockWaterConfig],
    block_id: str,
) -> BlockWaterConfig:
    for block in blocks:
        if block.block_id == block_id:
            return block
    raise ValueError(f"No water-balance configuration for {block_id}")
