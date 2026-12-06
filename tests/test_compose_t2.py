import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from bridge.mongo import MongoRawEventStore
from bridge.routing import route_event_to_kafka
from simulator.faults import FaultConfig, FaultInjector
from simulator.fleet import FarmSimulation


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPOSITORY_ROOT / "docker-compose.yml"


class RecordingRawCollection:
    def __init__(self) -> None:
        self.documents: list[dict[str, object]] = []

    def insert_one(self, document: dict[str, object]) -> None:
        self.documents.append(document.copy())


class ComposeAndPipelineT2Tests(unittest.TestCase):
    def test_persists_and_routes_all_three_device_types_into_t1_pipeline(
        self,
    ) -> None:
        simulation = FarmSimulation(seed=42)
        injector = FaultInjector(
            seed=42,
            run_id="t2-pipeline-check",
            config=FaultConfig(
                null_rate=0.10,
                impossible_rate=0.10,
                timestamp_rate=0.10,
            ),
        )
        raw_collection = RecordingRawCollection()
        raw_store = MongoRawEventStore(raw_collection)
        routed_keys: list[bytes] = []

        for clean_event in simulation.step(
            datetime(2026, 12, 1, 9, 15, 0, tzinfo=timezone.utc)
        ):
            dirty_or_clean = injector.apply(clean_event)
            payload = json.dumps(dirty_or_clean).encode("utf-8")
            raw_store.store(payload)
            topic, key, _value = route_event_to_kafka(payload)
            self.assertEqual(topic, "pidc3b.telemetry.v1")
            routed_keys.append(key)

        self.assertEqual(len(raw_collection.documents), 20)
        self.assertEqual(len(routed_keys), 20)
        stored_types = {
            str(doc["device_type"]) for doc in raw_collection.documents
        }
        self.assertEqual(
            stored_types,
            {"soil_sensor", "weather_station", "irrigation_valve"},
        )

    def test_compose_configures_mysql_seeds_and_live_twenty_device_simulator(
        self,
    ) -> None:
        compose_text = COMPOSE_FILE.read_text(encoding="utf-8")

        self.assertIn("mysql:", compose_text)
        self.assertIn("./sql/mysql:/docker-entrypoint-initdb.d:ro", compose_text)
        self.assertIn("MYSQL_DATABASE", compose_text)
        self.assertIn("SIMULATOR_MODE:-live", compose_text)
        self.assertIn("./data/generated:/app/data/generated", compose_text)
        self.assertIn("live_manifest.json", compose_text)
        self.assertIn("MYSQL_HOST: mysql", compose_text)
        self.assertIn("condition: service_healthy", compose_text)
        self.assertIn("pgrep -f", compose_text)
        self.assertIn("/api/health", compose_text)
        self.assertGreaterEqual(compose_text.count("mem_limit:"), 9)


if __name__ == "__main__":
    unittest.main()
