import argparse
from collections.abc import Callable

import paho.mqtt.client as mqtt

from bridge.kafka import KafkaRecordPublisher
from bridge.routing import KAFKA_TOPIC


def create_bridge_client(
    publish_payload: Callable[[bytes], None],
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

    def on_message(client, userdata, message) -> None:
        publish_payload(message.payload)

    client.on_connect = on_connect
    client.on_message = on_message
    return client


def run_bridge(
    publish_payload: Callable[[bytes], None],
    mqtt_host: str,
    mqtt_port: int = 1883,
) -> None:
    client = create_bridge_client(publish_payload)
    try:
        client.connect(mqtt_host, mqtt_port, keepalive=30)
        result = client.loop_forever()
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT bridge stopped: {mqtt.error_string(result)}")
    finally:
        client.disconnect()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Forward MQTT telemetry events to Kafka."
    )
    parser.add_argument("--mqtt-host", default="127.0.0.1")
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument(
        "--kafka-bootstrap-servers",
        default="127.0.0.1:9092",
    )
    arguments = parser.parse_args()

    if not 1 <= arguments.mqtt_port <= 65535:
        parser.error("--mqtt-port must be between 1 and 65535")

    publisher = KafkaRecordPublisher(arguments.kafka_bootstrap_servers)
    try:
        run_bridge(publisher.publish, arguments.mqtt_host, arguments.mqtt_port)
    finally:
        publisher.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
