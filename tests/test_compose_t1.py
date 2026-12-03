import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPOSITORY_ROOT / "docker-compose.yml"
PYTHON_DOCKERFILE = REPOSITORY_ROOT / "Dockerfile"
SPARK_DOCKERFILE = REPOSITORY_ROOT / "Dockerfile.spark"
DOCKERIGNORE_FILE = REPOSITORY_ROOT / ".dockerignore"


class ComposeT1Tests(unittest.TestCase):
    def test_defines_memory_bounded_t1_pipeline_services(self) -> None:
        compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
        dockerfile_text = PYTHON_DOCKERFILE.read_text(encoding="utf-8")
        spark_dockerfile_text = SPARK_DOCKERFILE.read_text(encoding="utf-8")
        dockerignore_text = DOCKERIGNORE_FILE.read_text(encoding="utf-8")

        for required_service in (
            "mosquitto:",
            "kafka:",
            "mongodb:",
            "bridge:",
            "simulator:",
            "spark-summary:",
            "realtime-api:",
            "grafana:",
        ):
            self.assertIn(required_service, compose_text)

        self.assertGreaterEqual(compose_text.count("mem_limit:"), 8)
        self.assertIn("pidc3b.telemetry.v1", compose_text)
        self.assertIn("--seed", compose_text)
        self.assertIn("soil_summaries_5m", compose_text)
        self.assertIn("127.0.0.1:3000:3000", compose_text)
        self.assertIn("127.0.0.1:8000:8000", compose_text)

        self.assertIn("requirements.txt", dockerfile_text)
        self.assertIn("pymongo", spark_dockerfile_text)
        self.assertIn(".venv", dockerignore_text)
        self.assertIn(".env", dockerignore_text)


if __name__ == "__main__":
    unittest.main()
