import sqlite3
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MYSQL_SCHEMA_FILE = REPOSITORY_ROOT / "sql" / "mysql" / "01_schema.sql"
MYSQL_SEED_FILE = REPOSITORY_ROOT / "sql" / "mysql" / "02_seed.sql"


class MySqlSeedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.connection = sqlite3.connect(":memory:")
        self.addCleanup(self.connection.close)
        self.connection.execute("PRAGMA foreign_keys = ON;")
        self.connection.executescript(
            MYSQL_SCHEMA_FILE.read_text(encoding="utf-8")
        )
        self.connection.executescript(
            MYSQL_SEED_FILE.read_text(encoding="utf-8")
        )

    def test_seeds_farm_parameters_six_blocks_and_station_mappings(
        self,
    ) -> None:
        farm_row = self.connection.execute(
            "SELECT farm_id, latitude_deg, timezone_name FROM farm_config"
        ).fetchone()
        self.assertEqual(farm_row, ("FARM", -6.2, "Asia/Jakarta"))

        blocks = self.connection.execute(
            """
            SELECT block_id, area_m2, irrigation_efficiency,
                   deficit_threshold_mm, soil_moisture_min_pct,
                   soil_moisture_max_pct, weather_station_id
            FROM blocks
            ORDER BY block_id
            """
        ).fetchall()
        self.assertEqual(len(blocks), 6)
        self.assertEqual(
            [row[0] for row in blocks],
            ["BLK-01", "BLK-02", "BLK-03", "BLK-04", "BLK-05", "BLK-06"],
        )
        for (
            _block_id,
            area_m2,
            efficiency,
            threshold_mm,
            min_pct,
            max_pct,
            _station_id,
        ) in blocks:
            self.assertAlmostEqual(area_m2, 100.0)
            self.assertAlmostEqual(efficiency, 0.80)
            self.assertAlmostEqual(threshold_mm, 10.0)
            self.assertAlmostEqual(min_pct, 15.0)
            self.assertAlmostEqual(max_pct, 45.0)

        station_counts = dict(
            self.connection.execute(
                """
                SELECT weather_station_id, COUNT(*)
                FROM blocks
                GROUP BY weather_station_id
                """
            ).fetchall()
        )
        self.assertEqual(
            station_counts,
            {"WEATHER-01": 3, "WEATHER-02": 3},
        )

    def test_seeds_twenty_devices_across_soil_weather_and_valves(self) -> None:
        type_counts = dict(
            self.connection.execute(
                """
                SELECT device_type, COUNT(*)
                FROM devices
                GROUP BY device_type
                """
            ).fetchall()
        )
        self.assertEqual(
            type_counts,
            {
                "soil_sensor": 12,
                "weather_station": 2,
                "irrigation_valve": 6,
            },
        )

        soil_per_block = dict(
            self.connection.execute(
                """
                SELECT zone_id, COUNT(*)
                FROM devices
                WHERE device_type = 'soil_sensor'
                GROUP BY zone_id
                """
            ).fetchall()
        )
        self.assertEqual(
            soil_per_block,
            {f"BLK-0{index}": 2 for index in range(1, 7)},
        )

        valves_per_block = dict(
            self.connection.execute(
                """
                SELECT zone_id, COUNT(*)
                FROM devices
                WHERE device_type = 'irrigation_valve'
                GROUP BY zone_id
                """
            ).fetchall()
        )
        self.assertEqual(
            valves_per_block,
            {f"BLK-0{index}": 1 for index in range(1, 7)},
        )

        weather_zones = self.connection.execute(
            """
            SELECT DISTINCT zone_id
            FROM devices
            WHERE device_type = 'weather_station'
            """
        ).fetchall()
        self.assertEqual(weather_zones, [("FARM",)])


if __name__ == "__main__":
    unittest.main()
