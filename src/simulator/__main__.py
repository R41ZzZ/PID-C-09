import argparse
import json
import sys

from simulator.events import create_soil_sensor_event
from simulator.publish import publish_event


def main() -> int:
    parser = argparse.ArgumentParser(description="Emit one soil sensor event.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--mqtt-host")
    parser.add_argument("--mqtt-port", type=int)
    arguments = parser.parse_args()

    if arguments.mqtt_port is not None and arguments.mqtt_host is None:
        parser.error("--mqtt-port requires --mqtt-host")
    if arguments.mqtt_port is not None and not 1 <= arguments.mqtt_port <= 65535:
        parser.error("--mqtt-port must be between 1 and 65535")

    event = create_soil_sensor_event(arguments.seed)
    if arguments.mqtt_host is not None:
        broker_port = (
            arguments.mqtt_port if arguments.mqtt_port is not None else 1883
        )
        publish_event(event, arguments.mqtt_host, broker_port)

    json.dump(event, sys.stdout)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
