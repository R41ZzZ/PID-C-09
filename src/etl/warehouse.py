from __future__ import annotations

from pathlib import Path
from typing import Protocol

from etl.historical import HistoricalBatch


class WarehouseCursor(Protocol):
    def execute(self, query: str, parameters: object | None = None) -> object: ...

    def executemany(self, query: str, parameters: object) -> object: ...

    def close(self) -> None: ...


class WarehouseConnection(Protocol):
    def cursor(self) -> WarehouseCursor: ...

    def commit(self) -> object: ...

    def rollback(self) -> object: ...


def write_historical_batch(
    connection: WarehouseConnection,
    batch: HistoricalBatch,
    schema_file: Path,
) -> None:
    cursor = connection.cursor()
    try:
        cursor.execute(schema_file.read_text(encoding="utf-8"))
        _upsert_dimensions(cursor, batch)
        _replace_run_facts(cursor, batch)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()


def _upsert_dimensions(
    cursor: WarehouseCursor,
    batch: HistoricalBatch,
) -> None:
    cursor.executemany(
        """
        INSERT INTO warehouse.dim_time (
            time_key, hour_start_utc, local_date, local_hour
        ) VALUES (%s, %s, %s, %s)
        ON CONFLICT (time_key) DO UPDATE SET
            hour_start_utc = EXCLUDED.hour_start_utc,
            local_date = EXCLUDED.local_date,
            local_hour = EXCLUDED.local_hour
        """,
        [
            (
                row["time_key"],
                row["hour_start_utc"],
                row["local_date"],
                row["local_hour"],
            )
            for row in batch.time_dimensions
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.dim_block (
            block_id, block_name, area_m2, irrigation_efficiency,
            deficit_threshold_mm, soil_moisture_min_pct,
            soil_moisture_max_pct, weather_station_id
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (block_id) DO UPDATE SET
            block_name = EXCLUDED.block_name,
            area_m2 = EXCLUDED.area_m2,
            irrigation_efficiency = EXCLUDED.irrigation_efficiency,
            deficit_threshold_mm = EXCLUDED.deficit_threshold_mm,
            soil_moisture_min_pct = EXCLUDED.soil_moisture_min_pct,
            soil_moisture_max_pct = EXCLUDED.soil_moisture_max_pct,
            weather_station_id = EXCLUDED.weather_station_id
        """,
        [
            (
                block.block_id,
                block.block_name,
                block.area_m2,
                block.irrigation_efficiency,
                block.deficit_threshold_mm,
                block.soil_moisture_min_pct,
                block.soil_moisture_max_pct,
                block.weather_station_id,
            )
            for block in batch.blocks
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.dim_device (
            device_id, device_type, zone_id, block_id, probe_slot, is_active
        ) VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (device_id) DO UPDATE SET
            device_type = EXCLUDED.device_type,
            zone_id = EXCLUDED.zone_id,
            block_id = EXCLUDED.block_id,
            probe_slot = EXCLUDED.probe_slot,
            is_active = EXCLUDED.is_active
        """,
        [
            (
                device.device_id,
                device.device_type,
                device.zone_id,
                device.block_id,
                device.probe_slot,
                device.is_active,
            )
            for device in batch.devices
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.dim_depth (depth_cm) VALUES (%s)
        ON CONFLICT (depth_cm) DO NOTHING
        """,
        [(depth_cm,) for depth_cm in batch.depths_cm],
    )


def _replace_run_facts(
    cursor: WarehouseCursor,
    batch: HistoricalBatch,
) -> None:
    for table in (
        "fact_block_hourly",
        "fact_irrigation_actual_hourly",
        "fact_irrigation_recommendation",
        "fact_data_quality_run",
    ):
        cursor.execute(
            f"DELETE FROM warehouse.{table} WHERE run_id = %s",
            (batch.run_id,),
        )

    cursor.executemany(
        """
        INSERT INTO warehouse.fact_block_hourly (
            run_id, time_key, block_id, depth_cm, avg_moisture_pct,
            avg_soil_temp_c, sample_count, minutes_out_of_range
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                row["run_id"],
                row["time_key"],
                row["block_id"],
                row["depth_cm"],
                row["avg_moisture_pct"],
                row["avg_soil_temp_c"],
                row["sample_count"],
                row["minutes_out_of_range"],
            )
            for row in batch.block_hourly_facts
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.fact_irrigation_actual_hourly (
            run_id, time_key, block_id, valve_device_id, actual_volume_l,
            open_minutes, flow_sample_count, valid_flow_sample_count
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                row["run_id"],
                row["time_key"],
                row["block_id"],
                row["valve_device_id"],
                row["actual_volume_l"],
                row["open_minutes"],
                row["flow_sample_count"],
                row["valid_flow_sample_count"],
            )
            for row in batch.irrigation_hourly_facts
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.fact_irrigation_recommendation (
            run_id, time_key, block_id, status, rainfall_mm, et0_mm,
            deficit_mm, deficit_threshold_mm, recommended_volume_l
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                row["run_id"],
                row["time_key"],
                row["block_id"],
                row["status"],
                row["rainfall_mm"],
                row["et0_mm"],
                row["deficit_mm"],
                row["deficit_threshold_mm"],
                row["recommended_volume_l"],
            )
            for row in batch.recommendation_facts
        ],
    )
    cursor.executemany(
        """
        INSERT INTO warehouse.fact_data_quality_run (
            run_id, error_type, manifest_count, detected_count, missed_count,
            over_detected_count, manifest_total_events, raw_document_count,
            raw_document_count_difference
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                row["run_id"],
                row["error_type"],
                row["manifest_count"],
                row["detected_count"],
                row["missed_count"],
                row["over_detected_count"],
                row["manifest_total_events"],
                row["raw_document_count"],
                row["raw_document_count_difference"],
            )
            for row in batch.quality_facts
        ],
    )
