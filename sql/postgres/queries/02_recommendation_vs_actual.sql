-- Replace the run_id below with the simulator manifest's run_id.
WITH actual_by_day AS (
    SELECT
        t.local_date,
        f.block_id,
        SUM(f.actual_volume_l) AS actual_volume_l
    FROM warehouse.fact_irrigation_actual_hourly AS f
    JOIN warehouse.dim_time AS t USING (time_key)
    WHERE f.run_id = 'backfill-7d-seed42'
    GROUP BY t.local_date, f.block_id
)
SELECT
    t.local_date,
    r.block_id,
    r.status,
    r.recommended_volume_l,
    COALESCE(a.actual_volume_l, 0) AS actual_volume_l
FROM warehouse.fact_irrigation_recommendation AS r
JOIN warehouse.dim_time AS t USING (time_key)
LEFT JOIN actual_by_day AS a
    ON a.local_date = t.local_date
    AND a.block_id = r.block_id
WHERE r.run_id = 'backfill-7d-seed42'
ORDER BY t.local_date, r.block_id;
