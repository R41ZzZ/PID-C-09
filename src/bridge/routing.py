from __future__ import annotations

import json


KAFKA_TOPIC = "pidc3b.telemetry.v1"


def route_event_to_kafka(payload: bytes) -> tuple[str, bytes, bytes]:
    try:
        event = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ValueError("MQTT payload must be valid JSON") from error

    if not isinstance(event, dict):
        raise ValueError("MQTT payload must contain a JSON object")

    device_id = event.get("device_id")
    if not isinstance(device_id, str) or not device_id.strip():
        raise ValueError("MQTT event must contain a non-empty device_id")

    return KAFKA_TOPIC, device_id.encode("utf-8"), payload
