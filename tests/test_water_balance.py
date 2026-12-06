import unittest
from unittest.mock import patch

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

    def test_signature_five_mm_is_not_needed(self):
        blocks = [BlockWaterConfig("BLK-01", "WEATHER-01", 100, 0.8, 10)]
        observation = DailyWaterObservation("BLK-01", "2026-12-01", 20, 35, 27, 0, 0)

        with patch(
            "streaming.water_balance.hargreaves_samani_et0_mm",
            return_value=5.0,
        ):
            (balance,) = calculate_daily_water_balances([observation], blocks)

        self.assertEqual(balance.deficit_mm, 5.0)
        self.assertEqual(balance.recommendation_status, "not_needed")
        self.assertIsNone(balance.recommended_volume_l)

    def test_signature_twenty_mm_recommends_1250_liters(self):
        blocks = [BlockWaterConfig("BLK-01", "WEATHER-01", 100, 0.8, 10)]
        previous_day = DailyWaterObservation(
            "BLK-01", "2026-12-01", 20, 35, 27, 0, 0
        )
        current_day = DailyWaterObservation(
            "BLK-01", "2026-12-02", 20, 35, 27, 0, 0
        )

        with patch(
            "streaming.water_balance.hargreaves_samani_et0_mm",
            side_effect=(15.0, 5.0),
        ):
            _, balance = calculate_daily_water_balances(
                [previous_day, current_day],
                blocks,
            )

        self.assertEqual(balance.deficit_mm, 20.0)
        self.assertEqual(balance.recommendation_status, "recommended")
        self.assertEqual(balance.recommended_volume_l, 1250.0)

    def test_signature_one_mm_rain_defers_recommendation(self):
        blocks = [BlockWaterConfig("BLK-01", "WEATHER-01", 100, 0.8, 10)]
        previous_day = DailyWaterObservation(
            "BLK-01", "2026-12-01", 20, 35, 27, 0, 0
        )
        rainy_day = DailyWaterObservation(
            "BLK-01", "2026-12-02", 20, 35, 27, 1, 0
        )

        with patch(
            "streaming.water_balance.hargreaves_samani_et0_mm",
            side_effect=(15.0, 5.0),
        ):
            _, balance = calculate_daily_water_balances(
                [previous_day, rainy_day],
                blocks,
            )

        self.assertAlmostEqual(balance.deficit_mm, 19.05)
        self.assertEqual(balance.recommendation_status, "deferred_rain")
        self.assertIsNone(balance.recommended_volume_l)

    def test_duplicate_block_day_is_rejected(self):
        row = DailyWaterObservation("BLK-01", "2026-12-01", 20, 35, 27, 0, 0)
        with self.assertRaisesRegex(ValueError, "Only one daily observation"):
            calculate_daily_water_balances([row, row])
