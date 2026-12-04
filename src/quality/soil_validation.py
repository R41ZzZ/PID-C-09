from __future__ import annotations

from math import isfinite


SOIL_MOISTURE_MIN_PCT = 0.0
SOIL_MOISTURE_MAX_PCT = 100.0
SOIL_TEMP_MIN_C = -10.0
SOIL_TEMP_MAX_C = 60.0


def is_valid_moisture_pct(value: object) -> bool:
    return _is_finite_number_in_range(
        value,
        SOIL_MOISTURE_MIN_PCT,
        SOIL_MOISTURE_MAX_PCT,
    )


def is_valid_soil_temp_c(value: object) -> bool:
    return _is_finite_number_in_range(
        value,
        SOIL_TEMP_MIN_C,
        SOIL_TEMP_MAX_C,
    )


def _is_finite_number_in_range(
    value: object,
    minimum: float,
    maximum: float,
) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if isinstance(value, float) and not isfinite(value):
        return False
    return minimum <= value <= maximum
