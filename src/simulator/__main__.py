from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from simulator.demo_scenarios import build_demo_signature_events
from simulator.events import create_soil_sensor_event
from simulator.faults import FaultConfig
from simulator.publish import MqttBatchPublisher, publish_event
from simulator.runner import (
    DEFAULT_BACKFILL_START,
    DEFAULT_LIVE_START,
    run_backfill_to_files,
    run_live_simulation,
)


def _parse_utc_timestamp(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(normalized)
    return (
        parsed.replace(tzinfo=timezone.utc)
        if parsed.tzinfo is None
        else parsed.astimezone(timezone.utc)
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Simulate PID-C-3B open-field irrigation telemetry."
    )
    parser.add_argument(
        "--mode",
        choices=("single", "live", "backfill", "demo-signature"),
        default="single",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--mqtt-host")
    parser.add_argument("--mqtt-port", type=int)
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    parser.add_argument("--iterations", type=int, default=None)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--start-time", default=None)
    parser.add_argument("--use-wall-clock", action="store_true")
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--manifest", type=Path, default=None)
    parser.add_argument("--null-rate", type=float, default=0.01)
    parser.add_argument("--impossible-rate", type=float, default=0.01)
    parser.add_argument("--timestamp-rate", type=float, default=0.01)
    parser.add_argument("--quiet", action="store_true")
    arguments = parser.parse_args()

    if arguments.mqtt_port is not None and arguments.mqtt_host is None:
        parser.error("--mqtt-port requires --mqtt-host")
    if arguments.mqtt_port is not None and not 1 <= arguments.mqtt_port <= 65535:
        parser.error("--mqtt-port must be between 1 and 65535")

    broker_port = (
        arguments.mqtt_port if arguments.mqtt_port is not None else 1883
    )

    if arguments.mode == "single":
        event = create_soil_sensor_event(arguments.seed)
        if arguments.mqtt_host is not None:
            publish_event(event, arguments.mqtt_host, broker_port)
        json.dump(event, sys.stdout)
        sys.stdout.write("\n")
        return 0

    if arguments.mode == "demo-signature":
        alert_ts = (
            _parse_utc_timestamp(arguments.start_time).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            if arguments.start_time is not None
            else None
        )
        demo_events = build_demo_signature_events(alert_timestamp=alert_ts)
        if arguments.mqtt_host is not None:
            with MqttBatchPublisher(arguments.mqtt_host, broker_port) as publisher:
                publisher.publish_many(demo_events)
        if not arguments.quiet:
            for demo_event in demo_events:
                sys.stdout.write(json.dumps(demo_event) + "\n")
        return 0

    try:
        fault_config = FaultConfig(
            null_rate=arguments.null_rate,
            impossible_rate=arguments.impossible_rate,
            timestamp_rate=arguments.timestamp_rate,
        )
    except ValueError as error:
        parser.error(str(error))

    if arguments.mode == "backfill":
        run_id = arguments.run_id or f"backfill-{arguments.days}d-seed{arguments.seed}"
        output_path = arguments.output or (
            Path("data") / "generated" / f"{run_id}.jsonl"
        )
        manifest_path = arguments.manifest or (
            Path("data") / "generated" / f"{run_id}.manifest.json"
        )
        start_time = (
            _parse_utc_timestamp(arguments.start_time)
            if arguments.start_time is not None
            else DEFAULT_BACKFILL_START
        )
        manifest = run_backfill_to_files(
            output_path=output_path,
            manifest_path=manifest_path,
            seed=arguments.seed,
            run_id=run_id,
            start_time=start_time,
            days=arguments.days,
            fault_config=fault_config,
            mqtt_host=arguments.mqtt_host,
            mqtt_port=broker_port,
        )
        if not arguments.quiet:
            json.dump(manifest, sys.stdout)
            sys.stdout.write("\n")
        return 0

    run_id = arguments.run_id or f"live-20dev-seed{arguments.seed}"
    if arguments.use_wall_clock:
        live_start = None
    elif arguments.start_time is not None:
        live_start = _parse_utc_timestamp(arguments.start_time)
    else:
        live_start = DEFAULT_LIVE_START

    manifest_path = arguments.manifest
    output_handle = (
        arguments.output.open("w", encoding="utf-8")
        if arguments.output is not None
        else (None if arguments.quiet else sys.stdout)
    )
    if arguments.output is not None:
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        run_live_simulation(
            stream=output_handle,
            seed=arguments.seed,
            run_id=run_id,
            start_time=live_start,
            interval_seconds=arguments.interval_seconds,
            iterations=arguments.iterations,
            fault_config=fault_config,
            manifest_path=manifest_path,
            mqtt_host=arguments.mqtt_host,
            mqtt_port=broker_port,
        )
    finally:
        if arguments.output is not None and output_handle is not None:
            output_handle.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
