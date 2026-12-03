import argparse
from collections.abc import Callable
from pathlib import Path

import paho.mqtt.client as mqtt
from pymongo import MongoClient

from bridge.kafka import KafkaRecordPublisher
from bridge.mongo import MongoRawEventStore
from bridge.routing import KAFKA_TOPIC


def create_bridge_client(
    publish_payload: Callable[[bytes], None],
    store_raw_payload: Callable[[bytes], None],
    ready_file: Path | None = None,
) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            raise ConnectionError(f"MQTT connection failed: {reason_code}")

        result, _ = client.subscribe(KAFKA_TOPIC, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(
                f"MQTT subscription failed: {mqtt.error_string(result)}"
            )

    def on_subscribe(
        client,
        userdata,
        mid,
        reason_code_list,
        properties,
    ) -> None:
        failures = [str(code) for code in reason_code_list if code.is_failure]
        if failures:
            raise RuntimeError(
                f"MQTT subscription rejected: {', '.join(failures)}"
            )
        if ready_file is not None:
            ready_file.parent.mkdir(parents=True, exist_ok=True)
            ready_file.write_text("ready\n", encoding="utf-8")

    def on_message(client, userdata, message) -> None:
        store_raw_payload(message.payload)
        publish_payload(message.payload)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    return client


def run_bridge(
    publish_payload: Callable[[bytes], None],
    store_raw_payload: Callable[[bytes], None],
    mqtt_host: str,
    mqtt_port: int = 1883,
    ready_file: Path | None = None,
) -> None:
    if ready_file is not None:
        ready_file.unlink(missing_ok=True)
    client = create_bridge_client(
        publish_payload,
        store_raw_payload,
        ready_file=ready_file,
    )
    try:
        client.connect(mqtt_host, mqtt_port, keepalive=30)
        result = client.loop_forever()
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT bridge stopped: {mqtt.error_string(result)}")
    finally:
        client.disconnect()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Store raw MQTT telemetry in MongoDB and forward it to Kafka."
    )
    parser.add_argument("--mqtt-host", default="127.0.0.1")
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument(
        "--kafka-bootstrap-servers",
        default="127.0.0.1:9092",
    )
    parser.add_argument(
        "--mongo-uri",
        default="mongodb://127.0.0.1:27017",
    )
    parser.add_argument("--mongo-database", default="pidc3b")
    parser.add_argument("--mongo-collection", default="telemetry_raw")
    parser.add_argument(
        "--ready-file",
        type=Path,
        default=None,
    )
    arguments = parser.parse_args()

    if not 1 <= arguments.mqtt_port <= 65535:
        parser.error("--mqtt-port must be between 1 and 65535")

    mongo_client = MongoClient(
        arguments.mongo_uri,
        serverSelectionTimeoutMS=5000,
    )
    try:
        mongo_client.admin.command("ping")
        raw_store = MongoRawEventStore(
            mongo_client[arguments.mongo_database][arguments.mongo_collection]
        )
        publisher = KafkaRecordPublisher(arguments.kafka_bootstrap_servers)
        try:
            run_bridge(
                publisher.publish,
                raw_store.store,
                arguments.mqtt_host,
                arguments.mqtt_port,
                ready_file=arguments.ready_file,
            )
        finally:
            publisher.close()
    finally:
        mongo_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
