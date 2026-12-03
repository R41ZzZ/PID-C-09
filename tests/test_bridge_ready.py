import tempfile
import unittest
from pathlib import Path

from bridge.mqtt import create_bridge_client


class FakeReasonCode:
    def __init__(self, is_failure: bool = False) -> None:
        self.is_failure = is_failure


class BridgeReadinessTests(unittest.TestCase):
    def test_marks_ready_file_once_mqtt_subscription_succeeds(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            ready_file = Path(temp_dir) / "bridge.ready"
            client = create_bridge_client(
                publish_payload=lambda _payload: None,
                store_raw_payload=lambda _payload: None,
                ready_file=ready_file,
            )

            self.assertFalse(ready_file.exists())
            client.on_subscribe(
                client,
                None,
                1,
                [FakeReasonCode(is_failure=False)],
                None,
            )
            self.assertTrue(ready_file.exists())


if __name__ == "__main__":
    unittest.main()
