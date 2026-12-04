from __future__ import annotations

from quality.soil_validation import is_valid_moisture_pct


LOW_MOISTURE_THRESHOLD_PCT = 15.0
HIGH_MOISTURE_THRESHOLD_PCT = 45.0


def classify_moisture_alert(
    avg_moisture_pct: object,
) -> tuple[str, float] | None:
    if not is_valid_moisture_pct(avg_moisture_pct):
        return None

    if avg_moisture_pct < LOW_MOISTURE_THRESHOLD_PCT:
        return "low_moisture", LOW_MOISTURE_THRESHOLD_PCT
    if avg_moisture_pct > HIGH_MOISTURE_THRESHOLD_PCT:
        return "high_moisture", HIGH_MOISTURE_THRESHOLD_PCT
    return None
