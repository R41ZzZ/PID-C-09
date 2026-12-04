import socket
import subprocess
import time
import unittest
from uuid import uuid4

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import NoBrokersAvailable


KAFKA_TOPIC = "pidc3b.telemetry.v1"
KAFKA_IMAGE = "apache/kafka:3.9.1"
KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"


class KafkaBridgeTests(unittest.TestCase):
    def setUp(self) -> None:
        container_name = f"pidc3b-kafka-test-{uuid4().hex[:8]}"
        result = subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--detach",
                "--name",
                container_name,
                "--memory=512m",
                "--memory-swap=512m",
                "--publish",
                "127.0.0.1:9092:9092",
                "--env",
                "JAVA_TOOL_OPTIONS=-Xms128m -Xmx256m",
                KAFKA_IMAGE,
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.container_id = result.stdout.strip()
        self.addCleanup(self.stop_broker)
        self.wait_for_broker()

    def wait_for_broker(self) -> None:
        last_error = ""
        for _ in range(40):
            try:
                with socket.create_connection(
                    ("127.0.0.1", 9092),
                    timeout=1,
                ):
                    break
            except OSError as error:
                last_error = str(error)
                time.sleep(1)
        else:
            logs = subprocess.run(
                ["docker", "logs", self.container_id],
                check=True,
                capture_output=True,
                text=True,
            )
            self.fail(
                "Kafka did not listen within 40 seconds. "
                f"Last connection error: {last_error}\n{logs.stdout}\n{logs.stderr}"
            )

        for _ in range(20):
            consumer = None
            try:
                consumer = KafkaConsumer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    api_version_auto_timeout_ms=2000,
                    request_timeout_ms=3000,
                )
                consumer.topics()
            except NoBrokersAvailable as error:
                last_error = str(error)
                time.sleep(1)
            else:
                return
            finally:
                if consumer is not None:
                    consumer.close()

        logs = subprocess.run(
            ["docker", "logs", self.container_id],
            check=True,
            capture_output=True,
            text=True,
        )
        self.fail(
            "Kafka did not complete protocol negotiation. "
            f"Last connection error: {last_error}\n{logs.stdout}\n{logs.stderr}"
        )

    def stop_broker(self) -> None:
        subprocess.run(
            ["docker", "stop", "--timeout=1", self.container_id],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_publishes_kafka_record_using_device_id_key(self) -> None:
        from bridge.kafka import publish_kafka_record

        payload = (
            b'{"schema_version":"1.0","device_id":"SOIL-BLK-01-A",'
            b'"device_type":"soil_sensor","zone_id":"BLK-01",'
            b'"timestamp":"2026-12-01T09:15:02Z","data":{"depth_readings":['
            b'{"depth_cm":10,"moisture_pct":32.0,"soil_temp_c":24.1},'
            b'{"depth_cm":30,"moisture_pct":35.5,"soil_temp_c":23.4},'
            b'{"depth_cm":60,"moisture_pct":38.2,"soil_temp_c":22.8}]}}'
        )
        publish_kafka_record(payload, KAFKA_BOOTSTRAP_SERVERS)

        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            enable_auto_commit=False,
            api_version_auto_timeout_ms=3000,
            request_timeout_ms=5000,
        )
        try:
            self.assertIn(KAFKA_TOPIC, consumer.topics())
            partition = TopicPartition(KAFKA_TOPIC, 0)
            self.assertIn(0, consumer.partitions_for_topic(KAFKA_TOPIC) or set())
            consumer.assign([partition])
            consumer.seek_to_beginning(partition)
            deadline = time.monotonic() + 20
            records = []
            while not records and time.monotonic() < deadline:
                records = consumer.poll(timeout_ms=1000).get(partition, [])
            self.assertEqual(len(records), 1)
            record = records[0]
        finally:
            consumer.close()

        self.assertEqual(record.key, b"SOIL-BLK-01-A")
        self.assertEqual(record.value, payload)


if __name__ == "__main__":
    unittest.main()
