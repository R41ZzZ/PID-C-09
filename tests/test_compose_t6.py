import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPOSITORY_ROOT / "docker-compose.yml"
AIRFLOW_DOCKERFILE = REPOSITORY_ROOT / "Dockerfile.airflow"


class ComposeAndPipelineT6Tests(unittest.TestCase):
    def test_airflow_image_uses_airflow_constraints_and_only_dag_dependencies(
        self,
    ) -> None:
        dockerfile_text = AIRFLOW_DOCKERFILE.read_text(encoding="utf-8")

        self.assertIn("constraints-${AIRFLOW_VERSION}", dockerfile_text)
        self.assertIn("-r /tmp/requirements-airflow.txt", dockerfile_text)
        self.assertNotIn("-r /tmp/requirements.txt", dockerfile_text)
        self.assertIn("--no-deps paho-mqtt==2.1.0", dockerfile_text)

    def test_compose_runs_postgres_and_airflow_without_touching_live_services(
        self,
    ) -> None:
        compose_text = COMPOSE_FILE.read_text(encoding="utf-8")

        self.assertIn("  postgres:", compose_text)
        self.assertIn("  airflow:", compose_text)
        self.assertIn("dockerfile: Dockerfile.airflow", compose_text)
        self.assertIn("./dags:/opt/airflow/dags:ro", compose_text)
        self.assertIn("./src:/opt/airflow/src:ro", compose_text)
        self.assertIn("postgres-data:/var/lib/postgresql/data", compose_text)
        self.assertIn("airflow-data:/opt/airflow/data/generated", compose_text)
        self.assertIn("AIRFLOW__CORE__EXECUTOR: LocalExecutor", compose_text)
        self.assertIn("SIMULATOR_MODE:-live", compose_text)
        self.assertIn("  simulator:", compose_text)


if __name__ == "__main__":
    unittest.main()
