import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
from threading import Event
from uuid import uuid4

import paho.mqtt.client as mqtt


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MQTT_TOPIC = "pidc3b.telemetry.v1"
MOSQUITTO_IMAGE = "eclipse-mosquitto:2.0"


class SimulatorMqttTests(unittest.TestCase):
    def setUp(self) -> None:
        container_name = f"pidc3b-mqtt-test-{uuid4().hex[:8]}"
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

        self.subscription_ready = Event()
        self.message_received = Event()
        self.received_message: dict[str, str] = {}
        self.connection_error = ""
        self.subscriber = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.subscriber.on_connect = self.on_connect
        self.subscriber.on_subscribe = self.on_subscribe
        self.subscriber.on_message = self.on_message
        self.connect_subscriber()
        self.subscriber.loop_start()
        self.addCleanup(self.stop_subscriber)

        if not self.subscription_ready.wait(timeout=5):
            logs = subprocess.run(
                ["docker", "logs", self.container_id],
                check=True,
                capture_output=True,
                text=True,
            )
            self.fail(
                "MQTT subscription did not become ready. "
                f"Connection error: {self.connection_error}\n{logs.stderr}"
            )
        if self.connection_error:
            self.fail(f"MQTT subscription failed: {self.connection_error}")

    def connect_subscriber(self) -> None:
        for _ in range(50):
            try:
                self.subscriber.connect("127.0.0.1", self.broker_port, keepalive=10)
                return
            except OSError:
                time.sleep(0.1)
        self.fail("Mosquitto did not accept a local connection within five seconds")

    def on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            self.connection_error = str(reason_code)
            self.subscription_ready.set()
            return
        client.subscribe(MQTT_TOPIC, qos=1)

    def on_subscribe(self, client, userdata, mid, reason_code_list, properties) -> None:
        failures = [str(code) for code in reason_code_list if code.is_failure]
        self.connection_error = ", ".join(failures)
        self.subscription_ready.set()

    def on_message(self, client, userdata, message) -> None:
        self.received_message["topic"] = message.topic
        self.received_message["payload"] = message.payload.decode("utf-8")
        self.message_received.set()

    def stop_subscriber(self) -> None:
        self.subscriber.disconnect()
        self.subscriber.loop_stop()

    def stop_broker(self) -> None:
        subprocess.run(
            ["docker", "stop", self.container_id],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_simulator_publishes_the_event_to_the_shared_telemetry_topic(self) -> None:
        environment = os.environ.copy()
        source_path = str(REPOSITORY_ROOT / "src")
        environment["PYTHONPATH"] = os.pathsep.join(
            filter(None, (source_path, environment.get("PYTHONPATH")))
        )
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "simulator",
                "--seed",
                "42",
                "--mqtt-host",
                "127.0.0.1",
                "--mqtt-port",
                str(self.broker_port),
            ],
            cwd=REPOSITORY_ROOT,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            self.fail(result.stderr)

        event = json.loads(result.stdout)
        self.assertTrue(self.message_received.wait(timeout=5))
        self.assertEqual(self.received_message["topic"], MQTT_TOPIC)
        self.assertEqual(json.loads(self.received_message["payload"]), event)


if __name__ == "__main__":
    unittest.main()
