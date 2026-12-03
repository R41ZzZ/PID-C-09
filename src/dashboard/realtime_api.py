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

from streaming.job import DEFAULT_SUMMARY_COLLECTION


class SummaryReadCollection(Protocol):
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


def create_realtime_api_server(
    collection: SummaryReadCollection,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> ThreadingHTTPServer:
    class RealtimeRequestHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._write_json(HTTPStatus.OK, {"status": "ok"})
                return

            if parsed.path != "/api/soil-summaries":
                self._write_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": "Endpoint not found"},
                )
                return

            params = parse_qs(parsed.query)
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

            payload = serialize_soil_summaries(
                collection,
                zone_id=zone_id,
                depth_cm=depth_cm,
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
        description="Serve 5-minute soil summary records from MongoDB as JSON for Grafana."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    parser.add_argument("--mongo-database", default="pidc3b")
    parser.add_argument(
        "--mongo-collection",
        default=DEFAULT_SUMMARY_COLLECTION,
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
        server = create_realtime_api_server(
            collection,
            host=arguments.host,
            port=arguments.port,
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
