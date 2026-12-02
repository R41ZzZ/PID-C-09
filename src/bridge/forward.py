import json
import logging
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import KafkaError
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

from bridge.routing import forward_event


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

REQUIRED_FIELDS = {
    "schema_version",
    "device_id",
    "device_type",
    "zone_id",
    "timestamp",
    "data",
}


def wait_for_mongo(uri: str) -> MongoClient:
    client = MongoClient(uri, serverSelectionTimeoutMS=2000)
    while True:
        try:
            client.admin.command("ping")
            return client
        except (ConnectionFailure, ServerSelectionTimeoutError) as error:
            logger.warning("Waiting for MongoDB: %s", error)
            time.sleep(2)


def wait_for_kafka(bootstrap_servers: str, topic: str) -> KafkaProducer:
    while True:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all",
            retries=5,
        )
        try:
            if producer.partitions_for(topic):
                return producer
        except KafkaError as error:
            logger.warning("Waiting for Kafka: %s", error)
        producer.close()
        time.sleep(2)


def main() -> None:
    mqtt_host = os.getenv("MQTT_HOST", "localhost")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic = os.getenv("MQTT_SUBSCRIBE_TOPIC", "pidc3b/telemetry/v1/#")
    kafka_topic = os.getenv("KAFKA_TOPIC", "pidc3b.telemetry.v1")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_database = os.getenv("MONGO_DATABASE", "pidc3b")

    mongo_client = wait_for_mongo(mongo_uri)
    raw_collection = mongo_client[mongo_database]["telemetry_raw"]
    producer = wait_for_kafka(
        os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        kafka_topic,
    )

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            logger.error("MQTT connection failed: %s", reason_code)
            return
        client.subscribe(mqtt_topic, qos=1)
        logger.info("Subscribed to MQTT topic %s", mqtt_topic)

    def on_message(client, userdata, message):
        try:
            event = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            logger.error("Ignoring invalid JSON from %s: %s", message.topic, error)
            return

        missing_fields = REQUIRED_FIELDS.difference(event)
        if missing_fields:
            logger.error("Ignoring event missing required fields: %s", sorted(missing_fields))
            return

        raw_collection.insert_one(
            {
                "raw_event": event,
                "received_at": datetime.now(timezone.utc),
            }
        )
        forward_event(producer, kafka_topic, event)
        logger.info(
            "Stored raw event and forwarded device=%s topic=%s",
            event["device_id"],
            kafka_topic,
        )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="pidc3b-mqtt-kafka-bridge",
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(mqtt_host, mqtt_port, keepalive=60)
    client.loop_forever()


if __name__ == "__main__":
    main()
