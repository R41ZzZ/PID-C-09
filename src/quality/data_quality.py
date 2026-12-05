from __future__ import annotations

import argparse
import json
import math
import os
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Protocol


FAULT_TYPES = (
    "null_measurement",
    "impossible_value",
    "inconsistent_timestamp",
)
WIB_TIMEZONE = timezone(timedelta(hours=7))
MEASUREMENT_RANGES: dict[str, dict[str, tuple[float, float]]] = {
    "soil_sensor": {
        "moisture_pct": (0.0, 100.0),
        "soil_temp_c": (-10.0, 60.0),
    },
    "weather_station": {
        "air_temp_c": (-40.0, 60.0),
        "humidity_pct": (0.0, 100.0),
        "wind_ms": (0.0, 75.0),
        "rain_mm": (0.0, 500.0),
        "solar_wm2": (0.0, 1400.0),
    },
    "irrigation_valve": {"flow_lpm": (0.0, 1000.0)},
}
_CANONICAL_UTC_TIMESTAMP = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$"
)
_EPOCH_TIMESTAMP = re.compile(r"^\d{10}(?:\.\d+)?$")
_LOCAL_WIB_TIMESTAMP = "%d/%m/%Y %H:%M:%S WIB"
WEATHER_STATION_BLOCKS = {
    "WEATHER-01": ("BLK-01", "BLK-02", "BLK-03"),
    "WEATHER-02": ("BLK-04", "BLK-05", "BLK-06"),
}


class QualityCollection(Protocol):
    def delete_many(self, filter: Mapping[str, object]) -> object: ...

    def insert_many(self, documents: list[dict[str, object]]) -> object: ...

    def replace_one(
        self,
        filter: Mapping[str, object],
        replacement: Mapping[str, object],
        upsert: bool = False,
    ) -> object: ...


class QualityDatabase(Protocol):
    def __getitem__(self, name: str) -> QualityCollection: ...


@dataclass(frozen=True)
class ProcessedQualityRun:
    run_id: str
    clean_events: list[dict[str, object]]
    quarantined_events: list[dict[str, object]]
    findings: list[dict[str, object]]
    report: dict[str, object]


def process_quality_run(
    raw_documents: Iterable[Mapping[str, object]],
    manifest: Mapping[str, object],
) -> ProcessedQualityRun:
    run_id = manifest.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("Manifest must contain a non-empty run_id")

    manifest_counts = _manifest_counts(manifest)
    manifest_total_events = _manifest_total_events(manifest)
    clean_events: list[dict[str, object]] = []
    quarantined_events: list[dict[str, object]] = []
    findings: list[dict[str, object]] = []
    detected_documents: dict[str, set[str]] = defaultdict(set)
    document_count = 0

    for raw_document in raw_documents:
        document_count += 1
        raw_document_id = raw_document.get("_id")
        if raw_document_id is None:
            raise ValueError("Every raw MongoDB document must contain _id")

        event = {
            key: value
            for key, value in raw_document.items()
            if key != "_id"
        }
        device_id = event.get("device_id")
        if not isinstance(device_id, str) or not device_id:
            raise ValueError(f"Raw document {raw_document_id!s} has no device_id")

        raw_id_text = str(raw_document_id)
        block_ids = _block_ids(event, device_id)
        normalized_event = deepcopy(event)
        timestamp, timestamp_is_canonical = _parse_timestamp(event.get("timestamp"))
        if timestamp is None:
            findings.extend(
                _finding(
                    run_id,
                    raw_id_text,
                    device_id,
                    block_id,
                    "timestamp",
                    "inconsistent_timestamp",
                    event.get("timestamp"),
                    "quarantine_event",
                )
                for block_id in block_ids
            )
            detected_documents["inconsistent_timestamp"].add(raw_id_text)
            quarantined_events.append(
                {
                    "run_id": run_id,
                    "raw_document_id": raw_id_text,
                    "raw_event": deepcopy(event),
                }
            )
        else:
            normalized_event["timestamp"] = timestamp
            if not timestamp_is_canonical:
                findings.extend(
                    _finding(
                        run_id,
                        raw_id_text,
                        device_id,
                        block_id,
                        "timestamp",
                        "inconsistent_timestamp",
                        event.get("timestamp"),
                        "normalize_to_utc",
                    )
                    for block_id in block_ids
                )
                detected_documents["inconsistent_timestamp"].add(raw_id_text)

        for field_path, value, set_value in _measurement_fields(normalized_event):
            if value is None:
                findings.extend(
                    _finding(
                        run_id,
                        raw_id_text,
                        device_id,
                        block_id,
                        field_path,
                        "null_measurement",
                        None,
                        "exclude_from_aggregation",
                    )
                    for block_id in block_ids
                )
                detected_documents["null_measurement"].add(raw_id_text)
                continue

            bounds = _measurement_bounds(normalized_event, field_path)
            if bounds is not None and not _is_valid_measurement(value, bounds):
                findings.extend(
                    _finding(
                        run_id,
                        raw_id_text,
                        device_id,
                        block_id,
                        field_path,
                        "impossible_value",
                        value,
                        "exclude_from_aggregation",
                    )
                    for block_id in block_ids
                )
                detected_documents["impossible_value"].add(raw_id_text)
                set_value(None)

        if timestamp is not None:
            clean_events.append(
                {
                    "run_id": run_id,
                    "raw_document_id": raw_id_text,
                    "event": normalized_event,
                }
            )

    error_report = {
        fault_type: {
            "manifest_count": manifest_counts[fault_type],
            "detected_count": len(detected_documents[fault_type]),
            "missed_count": max(
                0,
                manifest_counts[fault_type] - len(detected_documents[fault_type]),
            ),
            "over_detected_count": max(
                0,
                len(detected_documents[fault_type]) - manifest_counts[fault_type],
            ),
        }
        for fault_type in FAULT_TYPES
    }
    report: dict[str, object] = {
        "run_id": run_id,
        "manifest_total_events": manifest_total_events,
        "raw_document_count": document_count,
        "raw_document_count_difference": manifest_total_events - document_count,
        "errors": error_report,
    }
    return ProcessedQualityRun(
        run_id,
        clean_events,
        quarantined_events,
        findings,
        report,
    )


def persist_quality_run(
    database: QualityDatabase,
    result: ProcessedQualityRun,
) -> None:
    run_filter = {"run_id": result.run_id}
    collections = {
        "quality_findings": result.findings,
        "telemetry_clean": result.clean_events,
        "telemetry_quarantine": result.quarantined_events,
    }
    for name, documents in collections.items():
        collection = database[name]
        collection.delete_many(run_filter)
        if documents:
            collection.insert_many(documents)
    database["quality_reports"].replace_one(
        run_filter,
        result.report,
        upsert=True,
    )


def _manifest_counts(manifest: Mapping[str, object]) -> dict[str, int]:
    raw_counts = manifest.get("counts_by_fault_type")
    if not isinstance(raw_counts, Mapping):
        raise ValueError("Manifest must contain counts_by_fault_type")

    counts: dict[str, int] = {}
    for fault_type in FAULT_TYPES:
        count = raw_counts.get(fault_type)
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(
                f"Manifest count for {fault_type} must be a non-negative integer"
            )
        counts[fault_type] = count
    return counts


def _manifest_total_events(manifest: Mapping[str, object]) -> int:
    total = manifest.get("total_events")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        raise ValueError("Manifest total_events must be a non-negative integer")
    return total


def _block_ids(
    event: Mapping[str, object],
    device_id: str,
) -> tuple[str | None, ...]:
    block_id = event.get("block_id")
    if isinstance(block_id, str) and block_id:
        return (block_id,)
    zone_id = event.get("zone_id")
    if isinstance(zone_id, str) and zone_id and zone_id != "FARM":
        return (zone_id,)
    if event.get("device_type") == "weather_station":
        blocks = WEATHER_STATION_BLOCKS.get(device_id)
        if blocks is not None:
            return blocks
    match = re.match(r"^(?:SOIL|VALVE)-(BLK-\d{2})(?:-|$)", device_id)
    return (match.group(1) if match else None,)


def _parse_timestamp(value: object) -> tuple[datetime | None, bool]:
    if isinstance(value, datetime):
        timestamp = (
            value.replace(tzinfo=timezone.utc)
            if value.utcoffset() is None
            else value.astimezone(timezone.utc)
        )
        return timestamp, False
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            if not math.isfinite(float(value)):
                return None, False
            return datetime.fromtimestamp(float(value), timezone.utc), False
        except (OverflowError, OSError, ValueError):
            return None, False
    if not isinstance(value, str):
        return None, False

    if _CANONICAL_UTC_TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value[:-1] + "+00:00"), True
        except ValueError:
            return None, False
    if _EPOCH_TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromtimestamp(float(value), timezone.utc), False
        except (OverflowError, OSError, ValueError):
            return None, False
    if value.endswith(" WIB"):
        try:
            local = datetime.strptime(value, _LOCAL_WIB_TIMESTAMP)
            return local.replace(tzinfo=WIB_TIMEZONE).astimezone(timezone.utc), False
        except ValueError:
            return None, False

    iso_value = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(iso_value)
    except ValueError:
        return None, False
    if parsed.utcoffset() is None:
        return None, False
    return parsed.astimezone(timezone.utc), False


def _measurement_fields(
    event: dict[str, object],
) -> Iterable[tuple[str, object, Callable[[object], None]]]:
    device_type = event.get("device_type")
    data = event.get("data")
    if not isinstance(data, dict):
        return

    if device_type == "soil_sensor":
        readings = data.get("depth_readings")
        if not isinstance(readings, list):
            return
        for index, reading in enumerate(readings):
            if not isinstance(reading, dict):
                continue
            for field in ("moisture_pct", "soil_temp_c"):
                if field in reading:
                    yield (
                        f"data.depth_readings[{index}].{field}",
                        reading[field],
                        lambda value, row=reading, key=field: row.__setitem__(key, value),
                    )
        return

    fields = MEASUREMENT_RANGES.get(str(device_type), {})
    for field in fields:
        if field in data:
            yield (
                f"data.{field}",
                data[field],
                lambda value, payload=data, key=field: payload.__setitem__(key, value),
            )


def _measurement_bounds(
    event: Mapping[str, object],
    field_path: str,
) -> tuple[float, float] | None:
    device_type = str(event.get("device_type"))
    field = field_path.rsplit(".", 1)[-1]
    return MEASUREMENT_RANGES.get(device_type, {}).get(field)


def _is_valid_measurement(
    value: object,
    bounds: tuple[float, float],
) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return bounds[0] <= value <= bounds[1]


def _finding(
    run_id: str,
    raw_document_id: str,
    device_id: str,
    block_id: str | None,
    field: str,
    error_type: str,
    value: object,
    action: str,
) -> dict[str, object]:
    return {
        "run_id": run_id,
        "raw_document_id": raw_document_id,
        "device_id": device_id,
        "block_id": block_id,
        "field": field,
        "error_type": error_type,
        "value": value,
        "action": action,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Detect telemetry quality issues for one manifest run without "
            "modifying raw MongoDB documents."
        )
    )
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument(
        "--raw-query",
        required=True,
        help="MongoDB Extended JSON query selecting this run's raw documents.",
    )
    parser.add_argument(
        "--mongo-uri",
        default=os.environ.get("MONGO_URI"),
        help="MongoDB connection URI; defaults to the MONGO_URI environment variable.",
    )
    parser.add_argument("--mongo-database", default="pidc3b")
    parser.add_argument("--raw-collection", default="telemetry_raw")
    parser.add_argument("--report-output", type=Path)
    arguments = parser.parse_args()

    if not arguments.mongo_uri:
        parser.error("--mongo-uri or MONGO_URI environment variable is required")
    try:
        manifest_value = json.loads(arguments.manifest.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        parser.error(f"Cannot read manifest: {error}")
    if not isinstance(manifest_value, dict):
        parser.error("Manifest must contain a JSON object")
    try:
        from bson import json_util

        raw_query = json_util.loads(arguments.raw_query)
    except (ValueError, TypeError) as error:
        parser.error(f"--raw-query must be valid MongoDB Extended JSON: {error}")
    if not isinstance(raw_query, dict):
        parser.error("--raw-query must be a JSON object")

    from pymongo import MongoClient

    client = MongoClient(arguments.mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
        database = client[arguments.mongo_database]
        raw_documents = database[arguments.raw_collection].find(raw_query)
        result = process_quality_run(raw_documents, manifest_value)
        persist_quality_run(database, result)
    finally:
        client.close()

    report_json = json.dumps(result.report, indent=2) + "\n"
    if arguments.report_output is not None:
        arguments.report_output.parent.mkdir(parents=True, exist_ok=True)
        arguments.report_output.write_text(report_json, encoding="utf-8")
    print(report_json, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
