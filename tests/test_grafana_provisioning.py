import json
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
DATASOURCE_CONFIG = (
    REPOSITORY_ROOT
    / "config"
    / "grafana"
    / "provisioning"
    / "datasources"
    / "realtime.yml"
)
DASHBOARD_PROVIDER_CONFIG = (
    REPOSITORY_ROOT
    / "config"
    / "grafana"
    / "provisioning"
    / "dashboards"
    / "dashboards.yml"
)
DASHBOARD_JSON = (
    REPOSITORY_ROOT
    / "config"
    / "grafana"
    / "dashboards"
    / "soil_realtime_t1.json"
)


class GrafanaProvisioningTests(unittest.TestCase):
    def test_provisions_realtime_soil_summary_dashboard_without_secrets(
        self,
    ) -> None:
        datasource_text = DATASOURCE_CONFIG.read_text(encoding="utf-8")
        provider_text = DASHBOARD_PROVIDER_CONFIG.read_text(encoding="utf-8")
        dashboard = json.loads(DASHBOARD_JSON.read_text(encoding="utf-8"))

        self.assertIn("yesoreyeram-infinity-datasource", datasource_text)
        self.assertIn("uid: pidc3b-realtime-infinity", datasource_text)
        self.assertNotIn("password", datasource_text.lower())
        self.assertIn("/var/lib/grafana/dashboards", provider_text)

        self.assertEqual(dashboard["uid"], "pidc3b-soil-realtime-t1")
        panels = dashboard["panels"]
        self.assertGreaterEqual(len(panels), 4)

        table_panel = next(
            panel for panel in panels if panel["type"] == "table"
        )
        target = table_panel["targets"][0]
        self.assertEqual(
            target["datasource"]["uid"],
            "pidc3b-realtime-infinity",
        )
        self.assertIn("/api/soil-summaries", target["url"])
        column_selectors = {col["selector"] for col in target["columns"]}
        self.assertEqual(
            column_selectors,
            {
                "zone_id",
                "depth_cm",
                "window_start",
                "window_end",
                "avg_moisture_pct",
                "avg_soil_temp_c",
                "probe_count",
                "expected_probe_count",
                "completeness",
            },
        )
        panel_urls = {
            panel["targets"][0]["url"]
            for panel in panels
            if panel.get("targets")
        }
        self.assertIn(
            "http://realtime-api:8000/api/soil-summaries?window_duration=30m",
            panel_urls,
        )
        self.assertIn(
            "http://realtime-api:8000/api/soil-alerts",
            panel_urls,
        )


if __name__ == "__main__":
    unittest.main()
