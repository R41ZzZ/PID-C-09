import json
import subprocess
import unittest
from pathlib import Path
from threading import Event
from uuid import uuid4

import paho.mqtt.client as mqtt

from bridge.mongo import MongoRawEventStore
from bridge.mqtt import create_bridge_client
from bridge.routing import KAFKA_TOPIC


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MOSQUITTO_IMAGE = "eclipse-mosquitto:2.0"


class RecordingCollection:
    def __init__(self) -> None:
        self.documents: list[dict[str, object]] = []

    def insert_one(self, document: dict[str, object]) -> None:
        self.documents.append(document.copy())


class MqttKafkaBridgeTests(unittest.TestCase):
    def setUp(self) -> None:
        container_name = f"pidc3b-bridge-mqtt-test-{uuid4().hex[:8]}"
        result = subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--detach",
                "--name",
                container_name,
                "--publish",
                "127.0.0.1::1883",
                "--volume",
                f"{REPOSITORY_ROOT / 'config' / 'mosquitto.conf'}:/mosquitto/config/mosquitto.conf:ro",
                MOSQUITTO_IMAGE,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        self.container_id = result.stdout.strip()
        self.addCleanup(self.stop_broker)

        published_port = subprocess.run(
            ["docker", "port", self.container_id, "1883/tcp"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        self.broker_port = int(published_port.rsplit(":", 1)[1])

        self.received_payloads: list[bytes] = []
        self.message_received = Event()
        self.raw_collection = RecordingCollection()
        self.raw_store = MongoRawEventStore(self.raw_collection)
        self.bridge_client = create_bridge_client(
            self.receive_payload,
            self.raw_store.store,
        )
        self.bridge_client.connect("127.0.0.1", self.broker_port, keepalive=10)
        self.bridge_client.loop_start()
        self.addCleanup(self.stop_bridge_client)

    def receive_payload(self, payload: bytes) -> None:
        self.received_payloads.append(payload)
        self.message_received.set()

    def stop_bridge_client(self) -> None:
        self.bridge_client.disconnect()
        self.bridge_client.loop_stop()

    def stop_broker(self) -> None:
        subprocess.run(
            ["docker", "stop", "--timeout=1", self.container_id],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_forwards_mqtt_telemetry_payload_to_the_kafka_publisher(self) -> None:
        payload = b'{"device_id":"SOIL-BLK-01-A","data":{"moisture_pct":32.0}}'
        publisher = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        publisher.connect("127.0.0.1", self.broker_port, keepalive=10)
        publisher.loop_start()
        try:
            message = publisher.publish(KAFKA_TOPIC, payload, qos=1, retain=True)
            message.wait_for_publish(timeout=5)
        finally:
            publisher.disconnect()
            publisher.loop_stop()

        self.assertTrue(self.message_received.wait(timeout=5))
        self.assertEqual(self.received_payloads, [payload])
        self.assertEqual(self.raw_collection.documents, [json.loads(payload)])


if __name__ == "__main__":
    unittest.main()
