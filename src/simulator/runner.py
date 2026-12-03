from __future__ import annotations

import json
import signal
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TextIO

from simulator.faults import FaultConfig, FaultInjector
from simulator.fleet import FarmSimulation
from simulator.publish import MqttBatchPublisher


DEFAULT_BACKFILL_START = datetime(2026, 11, 24, 0, 0, 0, tzinfo=timezone.utc)
DEFAULT_LIVE_START = datetime(2026, 12, 1, 9, 15, 0, tzinfo=timezone.utc)


def build_backfill_timestamps(
    start_time: datetime = DEFAULT_BACKFILL_START,
    days: int = 7,
) -> list[datetime]:
    if days < 1:
        raise ValueError("days must be at least 1")
    utc_start = (
        start_time.replace(tzinfo=timezone.utc)
        if start_time.tzinfo is None
        else start_time.astimezone(timezone.utc)
    )
    total_minutes = days * 24 * 60
    return [
        utc_start + timedelta(minutes=offset)
        for offset in range(total_minutes)
    ]


def write_manifest_file(
    manifest_path: Path,
    manifest: dict[str, object],
) -> None:
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = manifest_path.with_suffix(manifest_path.suffix + ".tmp")
    temp_path.write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    temp_path.replace(manifest_path)


def run_backfill_to_files(
    output_path: Path,
    manifest_path: Path,
    seed: int = 42,
    run_id: str = "backfill-7d",
    start_time: datetime = DEFAULT_BACKFILL_START,
    days: int = 7,
    fault_config: FaultConfig | None = None,
    mqtt_host: str | None = None,
    mqtt_port: int = 1883,
) -> dict[str, object]:
    simulation = FarmSimulation(seed=seed)
    injector = FaultInjector(seed=seed, run_id=run_id, config=fault_config)
    timestamps = build_backfill_timestamps(start_time=start_time, days=days)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    publisher_ctx = (
        MqttBatchPublisher(mqtt_host, mqtt_port)
        if mqtt_host is not None
        else None
    )

    if publisher_ctx is not None:
        with publisher_ctx as publisher, output_path.open(
            "w", encoding="utf-8"
        ) as out_stream:
            _emit_schedule(simulation, injector, timestamps, out_stream, publisher.publish)
    else:
        with output_path.open("w", encoding="utf-8") as out_stream:
            _emit_schedule(simulation, injector, timestamps, out_stream, None)

    manifest = injector.build_manifest(mode="backfill")
    write_manifest_file(manifest_path, manifest)
    return manifest


def run_live_simulation(
    stream: TextIO | None,
    seed: int = 42,
    run_id: str = "live-20dev",
    start_time: datetime | None = DEFAULT_LIVE_START,
    interval_seconds: float = 1.0,
    iterations: int | None = None,
    fault_config: FaultConfig | None = None,
    manifest_path: Path | None = None,
    mqtt_host: str | None = None,
    mqtt_port: int = 1883,
) -> dict[str, object]:
    if interval_seconds < 0:
        raise ValueError("interval_seconds must not be negative")
    if iterations is not None and iterations < 1:
        raise ValueError("iterations must be at least 1")

    simulation = FarmSimulation(seed=seed)
    injector = FaultInjector(seed=seed, run_id=run_id, config=fault_config)
    publisher_ctx = (
        MqttBatchPublisher(mqtt_host, mqtt_port)
        if mqtt_host is not None
        else None
    )

    stop_requested = False

    def _handle_stop(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    previous_sigterm = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, _handle_stop)

    def _run_loop(publish_fn: Callable[[dict[str, object]], None] | None) -> None:
        tick = 0
        try:
            while not stop_requested and (iterations is None or tick < iterations):
                tick_started = time.monotonic()
                current_ts = (
                    start_time + timedelta(seconds=tick)
                    if start_time is not None
                    else datetime.now(timezone.utc)
                )
                for clean_event in simulation.step(current_ts):
                    event = injector.apply(clean_event)
                    if publish_fn is not None:
                        publish_fn(event)
                    if stream is not None:
                        stream.write(json.dumps(event) + "\n")
                if stream is not None:
                    stream.flush()
                if manifest_path is not None:
                    write_manifest_file(
                        manifest_path,
                        injector.build_manifest(mode="live"),
                    )

                tick += 1
                if (
                    not stop_requested
                    and (iterations is None or tick < iterations)
                    and interval_seconds > 0
                ):
                    remaining = interval_seconds - (
                        time.monotonic() - tick_started
                    )
                    if remaining > 0:
                        time.sleep(remaining)
        except KeyboardInterrupt:
            pass

    try:
        if publisher_ctx is not None:
            with publisher_ctx as publisher:
                _run_loop(publisher.publish)
        else:
            _run_loop(None)
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)

    manifest = injector.build_manifest(mode="live")
    if manifest_path is not None:
        write_manifest_file(manifest_path, manifest)
    return manifest


def _emit_schedule(
    simulation: FarmSimulation,
    injector: FaultInjector,
    timestamps: list[datetime],
    out_stream: TextIO,
    publish_fn: Callable[[dict[str, object]], None] | None,
) -> None:
    for ts in timestamps:
        for clean_event in simulation.step(ts):
            event = injector.apply(clean_event)
            if publish_fn is not None:
                publish_fn(event)
            out_stream.write(json.dumps(event) + "\n")
