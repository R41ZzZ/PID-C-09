import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPOSITORY_ROOT / "docker-compose.yml"
PYTHON_DOCKERFILE = REPOSITORY_ROOT / "Dockerfile"
SPARK_DOCKERFILE = REPOSITORY_ROOT / "Dockerfile.spark"
DOCKERIGNORE_FILE = REPOSITORY_ROOT / ".dockerignore"


class ComposeT1Tests(unittest.TestCase):
    def test_spark_python_docker_and_kafka_connector_versions_match(self) -> None:
        spark_requirements_text = (
            REPOSITORY_ROOT / "requirements-spark.txt"
        ).read_text(encoding="utf-8")
        spark_dockerfile_text = SPARK_DOCKERFILE.read_text(encoding="utf-8")
        compose_text = COMPOSE_FILE.read_text(encoding="utf-8")

        self.assertIn("pyspark==4.3.0", spark_requirements_text)
        self.assertIn(
            "FROM python:3.14.7-slim-bookworm",
            spark_dockerfile_text,
        )
        self.assertIn(
            "COPY requirements.txt requirements-spark.txt /tmp/",
            spark_dockerfile_text,
        )
        self.assertIn(
            "pip install --no-cache-dir -r /tmp/requirements-spark.txt",
            spark_dockerfile_text,
        )
        self.assertIn(
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
            compose_text,
        )

    def test_defines_memory_bounded_t1_pipeline_services(self) -> None:
        compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
        dockerfile_text = PYTHON_DOCKERFILE.read_text(encoding="utf-8")
        spark_dockerfile_text = SPARK_DOCKERFILE.read_text(encoding="utf-8")
        requirements_text = (
            REPOSITORY_ROOT / "requirements.txt"
        ).read_text(encoding="utf-8")
        dockerignore_text = DOCKERIGNORE_FILE.read_text(encoding="utf-8")
        spark_service = compose_text.split("  spark-summary:", 1)[1].split(
            "  realtime-api:",
            1,
        )[0]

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
        self.assertIn(
            "spark-checkpoints:/var/lib/pidc3b/checkpoints",
            spark_service,
        )
        self.assertIn(
            "/var/lib/pidc3b/checkpoints/soil-summaries-5m",
            spark_service,
        )
        self.assertNotIn("/tmp/pidc3b-checkpoints", spark_service)
        self.assertIn("name: pidc3b-spark-checkpoints", compose_text)
        self.assertIn(
            "/var/lib/pidc3b/checkpoints",
            spark_dockerfile_text,
        )
        self.assertIn("chown 185:0", spark_dockerfile_text)
        self.assertIn("python:3.14.7-slim-bookworm", spark_dockerfile_text)
        self.assertIn("openjdk-17-jre-headless", spark_dockerfile_text)
        self.assertIn("127.0.0.1:3000:3000", compose_text)
        self.assertIn("127.0.0.1:8000:8000", compose_text)

        self.assertIn("requirements.txt", dockerfile_text)
        self.assertIn("pymongo==4.10.1", requirements_text)
        self.assertIn(".venv", dockerignore_text)
        self.assertIn(".env", dockerignore_text)


if __name__ == "__main__":
    unittest.main()
