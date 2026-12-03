import unittest

from bridge.routing import route_event_to_kafka


class BridgeRoutingTests(unittest.TestCase):
    def test_routes_event_to_shared_topic_keyed_by_device_id(self) -> None:
        payload = (
            b'{"schema_version":"1.0","device_id":"SOIL-BLK-01-A",'
            b'"device_type":"soil_sensor","zone_id":"BLK-01",'
            b'"timestamp":"2026-12-01T09:15:02Z","data":{"depth_readings":['
            b'{"depth_cm":10,"moisture_pct":32.0,"soil_temp_c":24.1},'
            b'{"depth_cm":30,"moisture_pct":35.5,"soil_temp_c":23.4},'
            b'{"depth_cm":60,"moisture_pct":38.2,"soil_temp_c":22.8}]}}'
        )

        topic, key, value = route_event_to_kafka(payload)

        self.assertEqual(topic, "pidc3b.telemetry.v1")
        self.assertEqual(key, b"SOIL-BLK-01-A")
        self.assertEqual(value, payload)


if __name__ == "__main__":
    unittest.main()
