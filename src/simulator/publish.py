from __future__ import annotations

import json
from collections.abc import Iterable, Mapping

import paho.mqtt.client as mqtt


MQTT_TOPIC = "pidc3b.telemetry.v1"


class MqttBatchPublisher:
    def __init__(self, broker_host: str, broker_port: int = 1883) -> None:
        self._broker_host = broker_host
        self._broker_port = broker_port
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def __enter__(self) -> MqttBatchPublisher:
        self._client.connect(
            self._broker_host,
            self._broker_port,
            keepalive=30,
        )
        self._client.loop_start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._client.disconnect()
        self._client.loop_stop()

    def publish(self, event: Mapping[str, object]) -> None:
        message = self._client.publish(
            MQTT_TOPIC,
            json.dumps(event),
            qos=1,
        )
        if message.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(
                f"MQTT publish failed: {mqtt.error_string(message.rc)}"
            )
        message.wait_for_publish(timeout=5)
        if not message.is_published():
            raise TimeoutError(
                "MQTT broker did not acknowledge the event in time"
            )

    def publish_many(self, events: Iterable[Mapping[str, object]]) -> None:
        for event in events:
            self.publish(event)


def publish_event(
    event: Mapping[str, object],
    broker_host: str,
    broker_port: int = 1883,
) -> None:
    with MqttBatchPublisher(broker_host, broker_port) as publisher:
        publisher.publish(event)
