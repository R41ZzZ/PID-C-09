from kafka import KafkaProducer

from bridge.routing import route_event_to_kafka


class KafkaRecordPublisher:
    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            retries=3,
        )

    def publish(self, payload: bytes) -> None:
        topic, key, value = route_event_to_kafka(payload)
        self._producer.send(topic, key=key, value=value).get(timeout=10)

    def close(self) -> None:
        self._producer.close(timeout=10)


def publish_kafka_record(payload: bytes, bootstrap_servers: str) -> None:
    publisher = KafkaRecordPublisher(bootstrap_servers)
    try:
        publisher.publish(payload)
    finally:
        publisher.close()
