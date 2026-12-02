import json
import logging
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

from simulator.events import create_soil_event


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    mqtt_host = os.getenv("MQTT_HOST", "localhost")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    topic = os.getenv("MQTT_TOPIC", "pidc3b/telemetry/v1/SOIL-B01-01")
    interval_seconds = float(os.getenv("PUBLISH_INTERVAL_SECONDS", "1"))

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="pidc3b-soil-simulator",
    )
    client.connect_async(mqtt_host, mqtt_port, keepalive=60)
    client.loop_start()

    try:
        deadline = time.monotonic() + 60
        while not client.is_connected():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Could not connect to MQTT broker at {mqtt_host}:{mqtt_port}")
            time.sleep(0.2)

        sequence = 0
        while True:
            event = create_soil_event(datetime.now(timezone.utc), sequence)
            info = client.publish(topic, json.dumps(event), qos=1)
            info.wait_for_publish(timeout=10)
            if not info.is_published():
                raise TimeoutError(f"MQTT publish timed out for sequence {sequence}")
            logger.info("Published %s sequence=%s", event["device_id"], sequence)
            sequence += 1
            time.sleep(interval_seconds)
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
