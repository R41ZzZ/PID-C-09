import unittest

from streaming.water_balance import (
    BlockWaterConfig,
    DailyWaterObservation,
    calculate_daily_water_balances,
    hargreaves_samani_et0_mm,
)


class WaterBalanceTests(unittest.TestCase):
    def test_hargreaves_converts_radiation_to_evaporation_depth(self):
        # FAO-56 example radiation: 32.2 MJ/m²/day at 20°S on 3 September.
        et0 = hargreaves_samani_et0_mm(20, 30, 25, -20, 246)
        expected = 0.0023 * 42.8 * (10 ** 0.5) * 0.408 * 32.2
        self.assertAlmostEqual(et0, expected, places=2)

    def test_accumulates_deficit_and_defers_recommendation_on_rain(self):
        blocks = [BlockWaterConfig("BLK-01", "WEATHER-01", 100, 0.8, 5)]
        first = DailyWaterObservation("BLK-01", "2026-12-01", 20, 35, 27, 0, 0)
        rainy = DailyWaterObservation("BLK-01", "2026-12-02", 20, 35, 27, 1, 50)
        dry = DailyWaterObservation("BLK-01", "2026-12-03", 20, 35, 27, 0, 0)

        start, deferred, recommended = calculate_daily_water_balances(
            [dry, first, rainy], blocks
        )

        self.assertAlmostEqual(deferred.effective_rainfall_mm, 0.95)
        self.assertAlmostEqual(deferred.effective_irrigation_mm, 0.4)
        self.assertAlmostEqual(deferred.deficit_mm, start.deficit_mm + deferred.et0_mm - 1.35)
        self.assertEqual(deferred.recommendation_status, "deferred_rain")
        self.assertIsNone(deferred.recommended_volume_l)
        self.assertEqual(recommended.recommendation_status, "recommended")
        self.assertAlmostEqual(
            recommended.recommended_volume_l, (recommended.deficit_mm - 5) * 100 / 0.8
        )

    def test_duplicate_block_day_is_rejected(self):
        row = DailyWaterObservation("BLK-01", "2026-12-01", 20, 35, 27, 0, 0)
        with self.assertRaisesRegex(ValueError, "Only one daily observation"):
            calculate_daily_water_balances([row, row])
