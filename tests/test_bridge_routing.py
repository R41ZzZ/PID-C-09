import unittest

from bridge.routing import forward_event


class FakeFuture:
    def __init__(self):
        self.timeout = None

    def get(self, timeout):
        self.timeout = timeout
        return "sent"


class FakeProducer:
    def __init__(self):
        self.arguments = None
        self.future = FakeFuture()

    def send(self, topic, key, value):
        self.arguments = (topic, key, value)
        return self.future


class BridgeRoutingTests(unittest.TestCase):
    def test_kafka_record_is_keyed_by_device_id(self):
        producer = FakeProducer()
        event = {"device_id": "SOIL-B01-01", "zone_id": "BLOK-01"}

        result = forward_event(producer, "pidc3b.telemetry.v1", event)

        self.assertEqual(result, "sent")
        self.assertEqual(
            producer.arguments,
            ("pidc3b.telemetry.v1", "SOIL-B01-01", event),
        )
        self.assertEqual(producer.future.timeout, 10)


if __name__ == "__main__":
    unittest.main()
