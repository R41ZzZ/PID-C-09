from __future__ import annotations

import argparse
import json
import math
import os
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import TextIO
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pandas as pd

from quality.data_quality import FAULT_TYPES, process_quality_run
from streaming.water_balance import (
    BlockWaterConfig,
    DailyWaterObservation,
    calculate_daily_water_balances,
)


SOIL_DEPTHS_CM = (10, 30, 60)
DEFAULT_SAMPLE_INTERVAL_SECONDS = 60.0
DEFAULT_CHUNK_SIZE = 5_000
SCHEMA_FILE = Path(__file__).resolve().parents[2] / "sql" / "postgres" / "01_warehouse.sql"


@dataclass(frozen=True)
class BlockMasterData:
    block_id: str
    block_name: str
    area_m2: float
    irrigation_efficiency: float
    deficit_threshold_mm: float
    soil_moisture_min_pct: float
    soil_moisture_max_pct: float
    weather_station_id: str


@dataclass(frozen=True)
class DeviceMasterData:
    device_id: str
    device_type: str
    zone_id: str
    block_id: str | None
    probe_slot: str | None
    is_active: bool


@dataclass(frozen=True)
class MasterData:
    latitude_deg: float
    timezone_name: str
    blocks: tuple[BlockMasterData, ...]
    devices: tuple[DeviceMasterData, ...]


@dataclass(frozen=True)
class HistoricalBatch:
    run_id: str
    time_dimensions: tuple[dict[str, object], ...]
    blocks: tuple[BlockMasterData, ...]
    devices: tuple[DeviceMasterData, ...]
    depths_cm: tuple[int, ...]
    block_hourly_facts: tuple[dict[str, object], ...]
    irrigation_hourly_facts: tuple[dict[str, object], ...]
    recommendation_facts: tuple[dict[str, object], ...]
    quality_facts: tuple[dict[str, object], ...]
    report: dict[str, object]


def build_historical_batch(
    events_path: Path,
    manifest: Mapping[str, object],
    master_data: MasterData,
    sample_interval_seconds: float = DEFAULT_SAMPLE_INTERVAL_SECONDS,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> HistoricalBatch:
    run_id = _required_string(manifest, "run_id")
    manifest_total = _nonnegative_integer(manifest.get("total_events"), "total_events")
    manifest_counts = _manifest_counts(manifest)
    if not math.isfinite(sample_interval_seconds) or sample_interval_seconds <= 0.0:
        raise ValueError("sample_interval_seconds must be finite and greater than 0")
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least 1")
    if not master_data.blocks:
        raise ValueError("MySQL master data must contain at least one block")
    if not master_data.devices:
        raise ValueError("MySQL master data must contain at least one device")

    try:
        local_timezone = ZoneInfo(master_data.timezone_name)
    except ZoneInfoNotFoundError as error:
        raise ValueError(
            f"Unknown farm timezone: {master_data.timezone_name}"
        ) from error

    blocks_by_id = {block.block_id: block for block in master_data.blocks}
    devices_by_id = {device.device_id: device for device in master_data.devices}
    blocks_by_station: dict[str, list[str]] = {}
    for block in master_data.blocks:
        blocks_by_station.setdefault(block.weather_station_id, []).append(block.block_id)

    soil_rows: list[tuple[str, str, int, datetime, object, object]] = []
    weather_rows: list[tuple[str, date, object, object]] = []
    valve_rows: list[tuple[str, str, datetime, date, object, float, int]] = []
    detected_counts = dict.fromkeys(FAULT_TYPES, 0)
    quarantined_count = 0
    input_event_count = 0

    for raw_chunk in _iter_event_chunks(events_path, run_id, chunk_size):
        input_event_count += len(raw_chunk)
        chunk_result = process_quality_run(
            raw_chunk,
            {
                "run_id": run_id,
                "total_events": len(raw_chunk),
                "counts_by_fault_type": dict.fromkeys(FAULT_TYPES, 0),
            },
        )
        quarantined_count += len(chunk_result.quarantined_events)
        for fault_type in FAULT_TYPES:
            detected_counts[fault_type] += int(
                chunk_result.report["errors"][fault_type]["detected_count"]
            )
        for clean_document in chunk_result.clean_events:
            event = clean_document["event"]
            _append_event_rows(
                event,
                devices_by_id,
                blocks_by_id,
                blocks_by_station,
                local_timezone,
                sample_interval_seconds,
                soil_rows,
                weather_rows,
                valve_rows,
            )

    if input_event_count == 0:
        raise ValueError("Backfill JSONL contains no telemetry events")

    block_hourly_facts, soil_hours = _build_block_hourly_facts(
        run_id,
        soil_rows,
        blocks_by_id,
    )
    irrigation_hourly_facts, irrigation_hours, actual_daily = (
        _build_irrigation_hourly_facts(
            run_id,
            valve_rows,
        )
    )
    recommendation_facts, recommendation_days = _build_recommendation_facts(
        run_id,
        weather_rows,
        actual_daily,
        master_data,
        local_timezone,
    )

    time_dimensions = _build_time_dimensions(
        (*soil_hours, *irrigation_hours, *recommendation_days),
    )
    quality_facts = _build_quality_facts(
        run_id,
        manifest_counts,
        detected_counts,
        manifest_total,
        input_event_count,
    )
    error_report = {
        fault_type: {
            "manifest_count": manifest_counts[fault_type],
            "detected_count": detected_counts[fault_type],
            "missed_count": max(
                0,
                manifest_counts[fault_type] - detected_counts[fault_type],
            ),
            "over_detected_count": max(
                0,
                detected_counts[fault_type] - manifest_counts[fault_type],
            ),
        }
        for fault_type in FAULT_TYPES
    }
    report: dict[str, object] = {
        "run_id": run_id,
        "manifest_total_events": manifest_total,
        "raw_document_count": input_event_count,
        "raw_document_count_difference": manifest_total - input_event_count,
        "quarantined_event_count": quarantined_count,
        "quality": error_report,
        "block_hourly_fact_count": len(block_hourly_facts),
        "irrigation_hourly_fact_count": len(irrigation_hourly_facts),
        "recommendation_fact_count": len(recommendation_facts),
    }

    return HistoricalBatch(
        run_id=run_id,
        time_dimensions=tuple(time_dimensions),
        blocks=master_data.blocks,
        devices=master_data.devices,
        depths_cm=SOIL_DEPTHS_CM,
        block_hourly_facts=tuple(block_hourly_facts),
        irrigation_hourly_facts=tuple(irrigation_hourly_facts),
        recommendation_facts=tuple(recommendation_facts),
        quality_facts=tuple(quality_facts),
        report=report,
    )


def read_manifest(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Cannot read manifest {path}: {error}") from error
    if not isinstance(value, dict):
        raise ValueError("Manifest must contain a JSON object")
    return value


def load_master_data_from_mysql(connection: object) -> MasterData:
    from pymysql.cursors import DictCursor

    with connection.cursor(DictCursor) as cursor:
        cursor.execute(
            "SELECT latitude_deg, timezone_name "
            "FROM farm_config ORDER BY farm_id LIMIT 2"
        )
        farms = cursor.fetchall()
        if len(farms) != 1:
            raise ValueError(
                f"Expected exactly one farm_config row, found {len(farms)}"
            )
        cursor.execute(
            """
            SELECT block_id, block_name, area_m2, irrigation_efficiency,
                   deficit_threshold_mm, soil_moisture_min_pct,
                   soil_moisture_max_pct, weather_station_id
            FROM blocks
            ORDER BY block_id
            """
        )
        block_rows = cursor.fetchall()
        cursor.execute(
            """
            SELECT device_id, device_type, zone_id, block_id, probe_slot, is_active
            FROM devices
            ORDER BY device_id
            """
        )
        device_rows = cursor.fetchall()

    return MasterData(
        latitude_deg=float(farms[0]["latitude_deg"]),
        timezone_name=str(farms[0]["timezone_name"]),
        blocks=tuple(
            BlockMasterData(
                block_id=str(row["block_id"]),
                block_name=str(row["block_name"]),
                area_m2=float(row["area_m2"]),
                irrigation_efficiency=float(row["irrigation_efficiency"]),
                deficit_threshold_mm=float(row["deficit_threshold_mm"]),
                soil_moisture_min_pct=float(row["soil_moisture_min_pct"]),
                soil_moisture_max_pct=float(row["soil_moisture_max_pct"]),
                weather_station_id=str(row["weather_station_id"]),
            )
            for row in block_rows
        ),
        devices=tuple(
            DeviceMasterData(
                device_id=str(row["device_id"]),
                device_type=str(row["device_type"]),
                zone_id=str(row["zone_id"]),
                block_id=(
                    str(row["block_id"])
                    if row["block_id"] is not None
                    else None
                ),
                probe_slot=(
                    str(row["probe_slot"])
                    if row["probe_slot"] is not None
                    else None
                ),
                is_active=bool(row["is_active"]),
            )
            for row in device_rows
        ),
    )


def run_historical_etl(
    events_path: Path,
    manifest_path: Path,
) -> dict[str, object]:
    import psycopg2
    import pymysql

    manifest = read_manifest(manifest_path)
    mysql_connection = pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "pid_user"),
        password=os.environ.get("MYSQL_PASSWORD", "replace-with-local-password"),
        database=os.environ.get("MYSQL_DATABASE", "pid_c_3b"),
        charset="utf8mb4",
    )
    try:
        master_data = load_master_data_from_mysql(mysql_connection)
    finally:
        mysql_connection.close()

    batch = build_historical_batch(events_path, manifest, master_data)
    postgres_connection = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ.get("POSTGRES_USER", "pid_user"),
        password=os.environ.get(
            "POSTGRES_PASSWORD",
            "replace-with-local-password",
        ),
        dbname=os.environ.get("POSTGRES_DB", "pid_c_3b_dw"),
    )
    try:
        from etl.warehouse import write_historical_batch

        write_historical_batch(postgres_connection, batch, SCHEMA_FILE)
    finally:
        postgres_connection.close()
    return batch.report


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Load a simulator backfill into the PID-C-3B PostgreSQL warehouse."
    )
    parser.add_argument("--events", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    arguments = parser.parse_args()
    report = run_historical_etl(arguments.events, arguments.manifest)
    print(json.dumps(report, indent=2))
    return 0


def _iter_event_chunks(
    path: Path,
    run_id: str,
    chunk_size: int,
) -> Iterator[list[dict[str, object]]]:
    chunk: list[dict[str, object]] = []
    try:
        stream: TextIO = path.open("r", encoding="utf-8")
    except OSError as error:
        raise ValueError(f"Cannot open backfill JSONL {path}: {error}") from error

    with stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                raise ValueError(f"Backfill JSONL has an empty line at {line_number}")
            try:
                event = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid JSON at backfill line {line_number}: {error}"
                ) from error
            if not isinstance(event, dict):
                raise ValueError(
                    f"Backfill line {line_number} must contain a JSON object"
                )
            chunk.append({**event, "_id": f"{run_id}:{line_number}"})
            if len(chunk) == chunk_size:
                yield chunk
                chunk = []
    if chunk:
        yield chunk


def _append_event_rows(
    event: Mapping[str, object],
    devices_by_id: Mapping[str, DeviceMasterData],
    blocks_by_id: Mapping[str, BlockMasterData],
    blocks_by_station: Mapping[str, list[str]],
    local_timezone: ZoneInfo,
    sample_interval_seconds: float,
    soil_rows: list[tuple[str, str, int, datetime, object, object]],
    weather_rows: list[tuple[str, date, object, object]],
    valve_rows: list[tuple[str, str, datetime, date, object, float, int]],
) -> None:
    device_id = _required_string(event, "device_id")
    device_type = _required_string(event, "device_type")
    device = devices_by_id.get(device_id)
    if device is None or device.device_type != device_type:
        raise ValueError(f"Event device {device_id} is missing from MySQL master data")
    timestamp = event.get("timestamp")
    if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
        raise ValueError("Clean event timestamp must be timezone-aware")
    local_timestamp = timestamp.astimezone(local_timezone)
    local_hour = local_timestamp.replace(minute=0, second=0, microsecond=0)
    local_minute = local_timestamp.replace(second=0, microsecond=0)
    local_date = local_timestamp.date()
    data = event.get("data")
    if not isinstance(data, dict):
        raise ValueError(f"Event from {device_id} must have an object data field")

    if device_type == "soil_sensor":
        if device.block_id not in blocks_by_id:
            raise ValueError(f"Soil sensor {device_id} has no known block")
        readings = data.get("depth_readings")
        if not isinstance(readings, list):
            raise ValueError(f"Soil sensor {device_id} has no depth_readings list")
        for reading in readings:
            if not isinstance(reading, dict):
                raise ValueError(f"Soil sensor {device_id} has an invalid depth reading")
            depth_cm = reading.get("depth_cm")
            if (
                isinstance(depth_cm, bool)
                or not isinstance(depth_cm, int)
                or depth_cm not in SOIL_DEPTHS_CM
            ):
                raise ValueError(f"Soil sensor {device_id} has an unsupported depth")
            soil_rows.append(
                (
                    device.block_id,
                    device_id,
                    depth_cm,
                    local_minute,
                    _finite_number_or_none(reading.get("moisture_pct")),
                    _finite_number_or_none(reading.get("soil_temp_c")),
                )
            )
    elif device_type == "weather_station":
        served_blocks = blocks_by_station.get(device_id)
        if not served_blocks:
            raise ValueError(f"Weather station {device_id} serves no MySQL blocks")
        for block_id in served_blocks:
            weather_rows.append(
                (
                    block_id,
                    local_date,
                    _finite_number_or_none(data.get("air_temp_c")),
                    _finite_number_or_none(data.get("rain_mm")),
                )
            )
    elif device_type == "irrigation_valve":
        if device.block_id not in blocks_by_id:
            raise ValueError(f"Irrigation valve {device_id} has no known block")
        valve_open = data.get("valve_open")
        if not isinstance(valve_open, bool):
            raise ValueError(f"Irrigation valve {device_id} has invalid valve_open")
        flow_lpm = _finite_number_or_none(data.get("flow_lpm"))
        actual_volume_l = (
            flow_lpm * sample_interval_seconds / 60.0
            if valve_open and flow_lpm is not None
            else (0.0 if not valve_open else None)
        )
        open_minutes = (
            sample_interval_seconds / 60.0 if valve_open else 0.0
        )
        valve_rows.append(
            (
                device.block_id,
                device_id,
                local_hour,
                local_date,
                actual_volume_l,
                open_minutes,
                int(flow_lpm is not None),
            )
        )
    else:
        raise ValueError(f"Unsupported device_type {device_type}")


def _build_block_hourly_facts(
    run_id: str,
    rows: list[tuple[str, str, int, datetime, object, object]],
    blocks_by_id: Mapping[str, BlockMasterData],
) -> tuple[list[dict[str, object]], list[datetime]]:
    if not rows:
        raise ValueError("Backfill has no clean soil measurements")
    columns = (
        "block_id",
        "device_id",
        "depth_cm",
        "sample_minute",
        "moisture_pct",
        "soil_temp_c",
    )
    measurements = pd.DataFrame.from_records(rows, columns=columns)
    for field in ("moisture_pct", "soil_temp_c"):
        measurements[field] = pd.to_numeric(measurements[field], errors="coerce")
    probe_minute = (
        measurements.groupby(
            ["block_id", "device_id", "depth_cm", "sample_minute"],
            as_index=False,
            sort=True,
        )
        .agg(
            moisture_pct=("moisture_pct", "mean"),
            soil_temp_c=("soil_temp_c", "mean"),
        )
    )
    block_minute = (
        probe_minute.groupby(
            ["block_id", "depth_cm", "sample_minute"],
            as_index=False,
            sort=True,
        )
        .agg(
            moisture_pct=("moisture_pct", "mean"),
            soil_temp_c=("soil_temp_c", "mean"),
        )
    )
    out_of_range: list[int] = []
    for row in block_minute.itertuples(index=False):
        moisture = row.moisture_pct
        block = blocks_by_id[row.block_id]
        out_of_range.append(
            int(
                not pd.isna(moisture)
                and (
                    moisture < block.soil_moisture_min_pct
                    or moisture > block.soil_moisture_max_pct
                )
            )
        )
    block_minute["out_of_range"] = out_of_range
    block_minute["hour_start_local"] = block_minute["sample_minute"].map(
        lambda value: value.replace(minute=0),
    )
    hourly = (
        block_minute.groupby(
            ["block_id", "depth_cm", "hour_start_local"],
            as_index=False,
            sort=True,
        )
        .agg(
            avg_moisture_pct=("moisture_pct", "mean"),
            avg_soil_temp_c=("soil_temp_c", "mean"),
            sample_count=("moisture_pct", "count"),
            minutes_out_of_range=("out_of_range", "sum"),
        )
    )
    facts: list[dict[str, object]] = []
    hour_starts: list[datetime] = []
    for row in hourly.itertuples(index=False):
        hour_start = _as_datetime(row.hour_start_local)
        hour_starts.append(hour_start)
        facts.append(
            {
                "run_id": run_id,
                "time_key": _time_key(hour_start),
                "block_id": str(row.block_id),
                "depth_cm": int(row.depth_cm),
                "avg_moisture_pct": _optional_float(row.avg_moisture_pct),
                "avg_soil_temp_c": _optional_float(row.avg_soil_temp_c),
                "sample_count": int(row.sample_count),
                "minutes_out_of_range": int(row.minutes_out_of_range),
            }
        )
    return facts, hour_starts


def _build_irrigation_hourly_facts(
    run_id: str,
    rows: list[tuple[str, str, datetime, date, object, float, int]],
) -> tuple[list[dict[str, object]], list[datetime], pd.DataFrame]:
    if not rows:
        raise ValueError("Backfill has no valve telemetry")
    columns = (
        "block_id",
        "device_id",
        "hour_start_local",
        "local_date",
        "actual_volume_l",
        "open_minutes",
        "valid_flow_sample",
    )
    valve_events = pd.DataFrame.from_records(rows, columns=columns)
    valve_events["actual_volume_l"] = pd.to_numeric(
        valve_events["actual_volume_l"],
        errors="coerce",
    )
    hourly = (
        valve_events.groupby(
            ["block_id", "device_id", "hour_start_local", "local_date"],
            as_index=False,
            sort=True,
        )
        .agg(
            actual_volume_l=(
                "actual_volume_l",
                lambda values: values.sum(min_count=1),
            ),
            open_minutes=("open_minutes", "sum"),
            flow_sample_count=("valid_flow_sample", "size"),
            valid_flow_sample_count=("valid_flow_sample", "sum"),
        )
    )
    facts: list[dict[str, object]] = []
    hour_starts: list[datetime] = []
    for row in hourly.itertuples(index=False):
        hour_start = _as_datetime(row.hour_start_local)
        hour_starts.append(hour_start)
        facts.append(
            {
                "run_id": run_id,
                "time_key": _time_key(hour_start),
                "block_id": str(row.block_id),
                "valve_device_id": str(row.device_id),
                "actual_volume_l": _optional_float(row.actual_volume_l),
                "open_minutes": float(row.open_minutes),
                "flow_sample_count": int(row.flow_sample_count),
                "valid_flow_sample_count": int(row.valid_flow_sample_count),
            }
        )
    daily = (
        valve_events.groupby(
            ["block_id", "local_date"],
            as_index=False,
            sort=True,
        )
        .agg(
            actual_volume_l=(
                "actual_volume_l",
                lambda values: values.sum(min_count=1),
            ),
            valid_flow_sample_count=("valid_flow_sample", "sum"),
        )
    )
    return facts, hour_starts, daily


def _build_recommendation_facts(
    run_id: str,
    weather_rows: list[tuple[str, date, object, object]],
    actual_daily: pd.DataFrame,
    master_data: MasterData,
    local_timezone: ZoneInfo,
) -> tuple[list[dict[str, object]], list[datetime]]:
    if not weather_rows:
        raise ValueError("Backfill has no clean weather telemetry")
    weather = pd.DataFrame.from_records(
        weather_rows,
        columns=("block_id", "local_date", "air_temp_c", "rainfall_mm"),
    )
    for field in ("air_temp_c", "rainfall_mm"):
        weather[field] = pd.to_numeric(weather[field], errors="coerce")
    daily_weather = (
        weather.groupby(
            ["block_id", "local_date"],
            as_index=False,
            sort=True,
        )
        .agg(
            air_temp_min_c=("air_temp_c", "min"),
            air_temp_max_c=("air_temp_c", "max"),
            air_temp_mean_c=("air_temp_c", "mean"),
            rainfall_mm=(
                "rainfall_mm",
                lambda values: values.sum(min_count=1),
            ),
        )
    )
    daily = daily_weather.merge(
        actual_daily,
        on=["block_id", "local_date"],
        how="left",
        validate="one_to_one",
    )
    if daily["actual_volume_l"].isna().any():
        missing = daily.loc[
            daily["actual_volume_l"].isna(),
            ["block_id", "local_date"],
        ].to_dict("records")
        raise ValueError(f"Missing valve volume for block-days: {missing[:5]}")
    required_fields = (
        "air_temp_min_c",
        "air_temp_max_c",
        "air_temp_mean_c",
        "rainfall_mm",
    )
    if daily[list(required_fields)].isna().any().any():
        missing = daily.loc[
            daily[list(required_fields)].isna().any(axis=1),
            ["block_id", "local_date"],
        ].to_dict("records")
        raise ValueError(f"Missing weather measurements for block-days: {missing[:5]}")

    block_configs = tuple(
        BlockWaterConfig(
            block_id=block.block_id,
            weather_station_id=block.weather_station_id,
            area_m2=block.area_m2,
            irrigation_efficiency=block.irrigation_efficiency,
            deficit_threshold_mm=block.deficit_threshold_mm,
        )
        for block in master_data.blocks
    )
    observations = [
        DailyWaterObservation(
            block_id=str(row.block_id),
            day=row.local_date.isoformat(),
            air_temp_min_c=float(row.air_temp_min_c),
            air_temp_max_c=float(row.air_temp_max_c),
            air_temp_mean_c=float(row.air_temp_mean_c),
            rainfall_mm=float(row.rainfall_mm),
            irrigation_volume_l=float(row.actual_volume_l),
        )
        for row in daily.itertuples(index=False)
    ]
    balances = calculate_daily_water_balances(
        observations,
        blocks=block_configs,
        latitude_deg=master_data.latitude_deg,
    )
    config_by_block = {block.block_id: block for block in master_data.blocks}
    daily_by_key = {
        (str(row.block_id), row.local_date): row
        for row in daily.itertuples(index=False)
    }
    facts: list[dict[str, object]] = []
    day_starts: list[datetime] = []
    for balance in balances:
        local_day_start = datetime.combine(
            date.fromisoformat(balance.day),
            time.min,
            tzinfo=local_timezone,
        )
        day_starts.append(local_day_start)
        source = daily_by_key[(balance.block_id, local_day_start.date())]
        block = config_by_block[balance.block_id]
        facts.append(
            {
                "run_id": run_id,
                "time_key": _time_key(local_day_start),
                "block_id": balance.block_id,
                "status": balance.recommendation_status,
                "rainfall_mm": float(source.rainfall_mm),
                "et0_mm": balance.et0_mm,
                "deficit_mm": balance.deficit_mm,
                "deficit_threshold_mm": block.deficit_threshold_mm,
                "recommended_volume_l": balance.recommended_volume_l,
            }
        )
    return facts, day_starts


def _build_time_dimensions(
    local_datetimes: tuple[datetime, ...] | list[datetime],
) -> list[dict[str, object]]:
    rows_by_key: dict[int, dict[str, object]] = {}
    for value in local_datetimes:
        local_value = _as_datetime(value)
        rows_by_key[_time_key(local_value)] = {
            "time_key": _time_key(local_value),
            "hour_start_utc": local_value.astimezone(timezone.utc),
            "local_date": local_value.date(),
            "local_hour": local_value.hour,
        }
    return [rows_by_key[key] for key in sorted(rows_by_key)]


def _build_quality_facts(
    run_id: str,
    manifest_counts: Mapping[str, int],
    detected_counts: Mapping[str, int],
    manifest_total: int,
    input_event_count: int,
) -> list[dict[str, object]]:
    return [
        {
            "run_id": run_id,
            "error_type": fault_type,
            "manifest_count": manifest_counts[fault_type],
            "detected_count": detected_counts[fault_type],
            "missed_count": max(
                0,
                manifest_counts[fault_type] - detected_counts[fault_type],
            ),
            "over_detected_count": max(
                0,
                detected_counts[fault_type] - manifest_counts[fault_type],
            ),
            "manifest_total_events": manifest_total,
            "raw_document_count": input_event_count,
            "raw_document_count_difference": manifest_total - input_event_count,
        }
        for fault_type in FAULT_TYPES
    ]


def _manifest_counts(manifest: Mapping[str, object]) -> dict[str, int]:
    raw_counts = manifest.get("counts_by_fault_type")
    if not isinstance(raw_counts, Mapping):
        raise ValueError("Manifest must contain counts_by_fault_type")
    counts: dict[str, int] = {}
    for fault_type in FAULT_TYPES:
        counts[fault_type] = _nonnegative_integer(
            raw_counts.get(fault_type),
            f"counts_by_fault_type.{fault_type}",
        )
    return counts


def _required_string(document: Mapping[str, object], field: str) -> str:
    value = document.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Expected non-empty {field}")
    return value


def _nonnegative_integer(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def _finite_number_or_none(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _optional_float(value: object) -> float | None:
    return None if pd.isna(value) else float(value)


def _as_datetime(value: object) -> datetime:
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Warehouse timestamps must be timezone-aware datetimes")
    return value


def _time_key(value: datetime) -> int:
    return int(_as_datetime(value).strftime("%Y%m%d%H"))


if __name__ == "__main__":
    raise SystemExit(main())
