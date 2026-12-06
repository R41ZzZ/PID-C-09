-- Replace the run_id below with the simulator manifest's run_id.
-- Aggregates hourly block/depth facts to block/day level:
--   * block_minutes_lower_bound: minimum unique minutes out of range (MAX across depths per hour, <= 1440/day)
--   * block_minutes_upper_bound: bounded unique block-minutes (LEAST(60, SUM across depths) per hour, <= 1440/day)
--   * depth_minutes_total: sum across all 3 depths (10/30/60 cm, <= 4320 depth-minutes/day)
WITH hourly_block_bounds AS (
    SELECT
        f.run_id,
        t.local_date,
        f.block_id,
        MAX(f.minutes_out_of_range) AS hour_min_bound,
        LEAST(60, SUM(f.minutes_out_of_range)) AS hour_max_bound,
        SUM(f.minutes_out_of_range) AS hour_depth_minutes
    FROM warehouse.fact_block_hourly AS f
    JOIN warehouse.dim_time AS t USING (time_key)
    WHERE f.run_id = 'backfill-7d-seed42'
    GROUP BY f.run_id, t.local_date, f.time_key, f.block_id
)
SELECT
    local_date,
    block_id,
    SUM(hour_min_bound) AS block_minutes_lower_bound,
    SUM(hour_max_bound) AS block_minutes_upper_bound,
    SUM(hour_depth_minutes) AS depth_minutes_total
FROM hourly_block_bounds
GROUP BY local_date, block_id
ORDER BY local_date, block_minutes_lower_bound DESC, depth_minutes_total DESC, block_id;
