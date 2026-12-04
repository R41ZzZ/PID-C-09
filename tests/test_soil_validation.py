import unittest

from quality.soil_validation import (
    SOIL_MOISTURE_MAX_PCT,
    SOIL_MOISTURE_MIN_PCT,
    SOIL_TEMP_MAX_C,
    SOIL_TEMP_MIN_C,
    is_valid_moisture_pct,
    is_valid_soil_temp_c,
)


class SoilValidationTests(unittest.TestCase):
    def test_accepts_inclusive_physical_boundaries(self) -> None:
        self.assertTrue(is_valid_moisture_pct(SOIL_MOISTURE_MIN_PCT))
        self.assertTrue(is_valid_moisture_pct(SOIL_MOISTURE_MAX_PCT))
        self.assertTrue(is_valid_soil_temp_c(SOIL_TEMP_MIN_C))
        self.assertTrue(is_valid_soil_temp_c(SOIL_TEMP_MAX_C))

    def test_accepts_values_inside_physical_ranges(self) -> None:
        self.assertTrue(is_valid_moisture_pct(32.5))
        self.assertTrue(is_valid_soil_temp_c(24.1))

    def test_rejects_values_outside_physical_ranges(self) -> None:
        for value in (SOIL_MOISTURE_MIN_PCT - 0.1, SOIL_MOISTURE_MAX_PCT + 0.1):
            with self.subTest(field="moisture_pct", value=value):
                self.assertFalse(is_valid_moisture_pct(value))

        for value in (SOIL_TEMP_MIN_C - 0.1, SOIL_TEMP_MAX_C + 0.1):
            with self.subTest(field="soil_temp_c", value=value):
                self.assertFalse(is_valid_soil_temp_c(value))

    def test_rejects_null_and_non_finite_values(self) -> None:
        invalid_values = (None, float("nan"), float("inf"), float("-inf"))
        for value in invalid_values:
            with self.subTest(field="moisture_pct", value=value):
                self.assertFalse(is_valid_moisture_pct(value))
            with self.subTest(field="soil_temp_c", value=value):
                self.assertFalse(is_valid_soil_temp_c(value))

    def test_rejects_booleans_and_non_numeric_values(self) -> None:
        invalid_values = (True, False, "32", object())
        for value in invalid_values:
            with self.subTest(field="moisture_pct", value=value):
                self.assertFalse(is_valid_moisture_pct(value))
            with self.subTest(field="soil_temp_c", value=value):
                self.assertFalse(is_valid_soil_temp_c(value))

    def test_validates_moisture_and_temperature_independently(self) -> None:
        self.assertTrue(is_valid_moisture_pct(32.0))
        self.assertFalse(is_valid_soil_temp_c(float("nan")))
        self.assertFalse(is_valid_moisture_pct(float("inf")))
        self.assertTrue(is_valid_soil_temp_c(24.0))

    def test_ten_percent_moisture_is_physically_valid(self) -> None:
        self.assertTrue(is_valid_moisture_pct(10.0))


if __name__ == "__main__":
    unittest.main()
