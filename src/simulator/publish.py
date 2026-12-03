import json
from collections.abc import Mapping

import paho.mqtt.client as mqtt


MQTT_TOPIC = "pidc3b.telemetry.v1"


def publish_event(
    event: Mapping[str, object],
    broker_host: str,
    broker_port: int = 1883,
) -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(broker_host, broker_port, keepalive=10)
    client.loop_start()
    try:
        message = client.publish(
            MQTT_TOPIC,
            json.dumps(event),
            qos=1,
        )
        if message.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed: {mqtt.error_string(message.rc)}")
        message.wait_for_publish(timeout=5)
        if not message.is_published():
            raise TimeoutError("MQTT broker did not acknowledge the event in time")
    finally:
        client.disconnect()
        client.loop_stop()
