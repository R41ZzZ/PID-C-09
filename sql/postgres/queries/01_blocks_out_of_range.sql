-- Replace the run_id below with the simulator manifest's run_id.
SELECT
    t.local_date,
    f.block_id,
    f.depth_cm,
    SUM(f.minutes_out_of_range) AS minutes_out_of_range
FROM warehouse.fact_block_hourly AS f
JOIN warehouse.dim_time AS t USING (time_key)
WHERE f.run_id = 'backfill-7d-seed42'
GROUP BY t.local_date, f.block_id, f.depth_cm
ORDER BY t.local_date, minutes_out_of_range DESC, f.block_id, f.depth_cm;
