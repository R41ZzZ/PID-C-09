SELECT
    run_id,
    error_type,
    manifest_count AS inserted_count,
    detected_count,
    missed_count,
    over_detected_count
FROM warehouse.fact_data_quality_run
WHERE run_id = 'backfill-7d-seed42'
ORDER BY error_type;
