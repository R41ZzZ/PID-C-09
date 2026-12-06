from __future__ import annotations

import argparse
import json
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Protocol
from urllib.parse import parse_qs, urlparse

from pymongo import MongoClient

from streaming.job import (
    DEFAULT_ALERTS_COLLECTION,
    DEFAULT_SUMMARY_COLLECTION,
    DEFAULT_SUMMARY_COLLECTION_30M,
)


class SummaryReadCollection(Protocol):
    def find(
        self,
        filter_query: dict[str, object] | None = None,
    ) -> Iterable[Mapping[str, object]]: ...


class AlertReadCollection(Protocol):
    def find(
        self,
        filter_query: dict[str, object] | None = None,
    ) -> Iterable[Mapping[str, object]]: ...


class WaterBalanceReadCollection(Protocol):
    def find(
        self,
        filter_query: dict[str, object] | None = None,
    ) -> Iterable[Mapping[str, object]]: ...


def _format_utc_timestamp(value: object) -> str:
    if isinstance(value, datetime):
        utc_dt = (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, str):
        return value
    raise ValueError(f"Unsupported window timestamp value: {value!r}")


def serialize_soil_summaries(
    collection: SummaryReadCollection,
    zone_id: str | None = None,
    depth_cm: int | None = None,
    window_duration: str = "5m",
) -> list[dict[str, object]]:
    filter_query: dict[str, object] = {}
    if zone_id:
        filter_query["zone_id"] = zone_id
    if depth_cm is not None:
        filter_query["depth_cm"] = depth_cm

    records: list[dict[str, object]] = []
    for document in collection.find(filter_query):
        records.append(
            {
                "zone_id": str(document["zone_id"]),
                "depth_cm": int(document["depth_cm"]),  # type: ignore[arg-type]
                "window_start": _format_utc_timestamp(document["window_start"]),
                "window_end": _format_utc_timestamp(document["window_end"]),
                "avg_moisture_pct": document.get("avg_moisture_pct"),
                "avg_soil_temp_c": document.get("avg_soil_temp_c"),
                "window_duration": document.get(
                    "window_duration",
                    window_duration,
                ),
                "probe_count": document.get("probe_count"),
                "expected_probe_count": document.get(
                    "expected_probe_count",
                    2,
                ),
                "completeness": document.get("completeness", "unknown"),
            }
        )

    records.sort(
        key=lambda item: (
            str(item["window_start"]),
            str(item["zone_id"]),
            int(item["depth_cm"]),  # type: ignore[arg-type]
        )
    )
    return records


def serialize_soil_alerts(
    collection: AlertReadCollection,
    zone_id: str | None = None,
    depth_cm: int | None = None,
) -> list[dict[str, object]]:
    filter_query: dict[str, object] = {}
    if zone_id:
        filter_query["zone_id"] = zone_id
    if depth_cm is not None:
        filter_query["depth_cm"] = depth_cm

    records: list[dict[str, object]] = []
    for document in collection.find(filter_query):
        if document.get("alert_type") not in {
            "low_moisture",
            "high_moisture",
        }:
            continue
        records.append(
            {
                "zone_id": str(document["zone_id"]),
                "depth_cm": int(document["depth_cm"]),  # type: ignore[arg-type]
                "window_duration": document["window_duration"],
                "window_start": _format_utc_timestamp(document["window_start"]),
                "window_end": _format_utc_timestamp(document["window_end"]),
                "avg_moisture_pct": document["avg_moisture_pct"],
                "alert_type": document["alert_type"],
                "threshold_pct": document["threshold_pct"],
                "completeness": document["completeness"],
                "probe_count": document["probe_count"],
                "expected_probe_count": document["expected_probe_count"],
            }
        )
    records.sort(
        key=lambda item: (
            str(item["window_start"]),
            str(item["zone_id"]),
            int(item["depth_cm"]),  # type: ignore[arg-type]
            str(item["window_duration"]),
        )
    )
    return records


def serialize_irrigation_recommendations(
    balances_collection: WaterBalanceReadCollection,
    recommendations_collection: WaterBalanceReadCollection,
    block_id: str | None = None,
) -> list[dict[str, object]]:
    filter_query: dict[str, object] = {}
    if block_id:
        filter_query["block_id"] = block_id

    recommendations = {
        (str(document["block_id"]), str(document["day"])): document.get(
            "recommended_volume_l"
        )
        for document in recommendations_collection.find(filter_query)
    }
    records: list[dict[str, object]] = []
    for document in balances_collection.find(filter_query):
        record_block_id = str(document["block_id"])
        day = str(document["day"])
        records.append(
            {
                "block_id": record_block_id,
                "day": day,
                "recommendation_status": document["recommendation_status"],
                "deficit_mm": document.get("deficit_mm"),
                "rainfall_mm": document.get("rainfall_mm"),
                "et0_mm": document.get("et0_mm"),
                "recommended_volume_l": recommendations.get(
                    (record_block_id, day)
                ),
            }
        )
    records.sort(key=lambda item: (str(item["day"]), str(item["block_id"])))
    return records


def create_realtime_api_server(
    collection: SummaryReadCollection,
    host: str = "127.0.0.1",
    port: int = 8000,
    summary_30m_collection: SummaryReadCollection | None = None,
    alerts_collection: AlertReadCollection | None = None,
    water_balances_collection: WaterBalanceReadCollection | None = None,
    recommendations_collection: WaterBalanceReadCollection | None = None,
) -> ThreadingHTTPServer:
    class RealtimeRequestHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._write_json(HTTPStatus.OK, {"status": "ok"})
                return

            if parsed.path not in {
                "/api/soil-summaries",
                "/api/soil-alerts",
                "/api/irrigation-recommendations",
            }:
                self._write_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": "Endpoint not found"},
                )
                return

            params = parse_qs(parsed.query, keep_blank_values=True)
            zone_id = params.get("zone_id", [None])[0]
            depth_param = params.get("depth_cm", [None])[0]
            depth_cm: int | None = None
            if depth_param is not None:
                try:
                    depth_cm = int(depth_param)
                except ValueError:
                    self._write_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "depth_cm must be an integer"},
                    )
                    return

            if parsed.path == "/api/soil-alerts":
                if alerts_collection is None:
                    self._write_json(
                        HTTPStatus.SERVICE_UNAVAILABLE,
                        {"error": "Soil alerts are not configured"},
                    )
                    return
                payload = serialize_soil_alerts(
                    alerts_collection,
                    zone_id=zone_id,
                    depth_cm=depth_cm,
                )
                self._write_json(HTTPStatus.OK, payload)
                return

            if parsed.path == "/api/irrigation-recommendations":
                if (
                    water_balances_collection is None
                    or recommendations_collection is None
                ):
                    self._write_json(
                        HTTPStatus.SERVICE_UNAVAILABLE,
                        {"error": "Irrigation recommendations are not configured"},
                    )
                    return
                payload = serialize_irrigation_recommendations(
                    water_balances_collection,
                    recommendations_collection,
                    block_id=params.get("block_id", [None])[0],
                )
                self._write_json(HTTPStatus.OK, payload)
                return

            window_duration = params.get("window_duration", ["5m"])[0]
            if window_duration not in {"5m", "30m"}:
                self._write_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "window_duration must be '5m' or '30m'"},
                )
                return
            selected_collection = (
                collection
                if window_duration == "5m"
                else summary_30m_collection
            )
            if selected_collection is None:
                self._write_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "30-minute soil summaries are not configured"},
                )
                return
            payload = serialize_soil_summaries(
                selected_collection,
                zone_id=zone_id,
                depth_cm=depth_cm,
                window_duration=window_duration,
            )
            self._write_json(HTTPStatus.OK, payload)

        def _write_json(self, status: HTTPStatus, body: object) -> None:
            encoded = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), RealtimeRequestHandler)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Serve live soil summaries and active alerts from MongoDB for Grafana."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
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
        "--mongo-water-balances-collection",
        default="water_balances_daily",
    )
    parser.add_argument(
        "--mongo-recommendations-collection",
        default="irrigation_recommendations",
    )
    arguments = parser.parse_args()

    if not 1 <= arguments.port <= 65535:
        parser.error("--port must be between 1 and 65535")

    mongo_client = MongoClient(
        arguments.mongo_uri,
        serverSelectionTimeoutMS=5000,
    )
    try:
        mongo_client.admin.command("ping")
        collection = mongo_client[arguments.mongo_database][
            arguments.mongo_collection
        ]
        summary_30m_collection = mongo_client[arguments.mongo_database][
            arguments.mongo_collection_30m
        ]
        alerts_collection = mongo_client[arguments.mongo_database][
            arguments.mongo_alerts_collection
        ]
        water_balances_collection = mongo_client[arguments.mongo_database][
            arguments.mongo_water_balances_collection
        ]
        recommendations_collection = mongo_client[arguments.mongo_database][
            arguments.mongo_recommendations_collection
        ]
        server = create_realtime_api_server(
            collection,
            host=arguments.host,
            port=arguments.port,
            summary_30m_collection=summary_30m_collection,
            alerts_collection=alerts_collection,
            water_balances_collection=water_balances_collection,
            recommendations_collection=recommendations_collection,
        )
        try:
            server.serve_forever()
        finally:
            server.server_close()
    finally:
        mongo_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
