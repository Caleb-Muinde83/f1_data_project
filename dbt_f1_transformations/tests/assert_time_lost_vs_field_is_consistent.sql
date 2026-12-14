-- time_lost_vs_field_seconds must equal (in-lap + out-lap) - the two field medians, and must be NULL on lap 1 or when a field reference is missing.
SELECT session_key, driver_number, lap_number, time_lost_vs_field_seconds
FROM {{ ref('fct_pit_stops') }}
WHERE (lap_number = 1 AND time_lost_vs_field_seconds IS NOT NULL)
   OR (lap_number > 1 AND time_lost_vs_field_seconds IS NOT NULL
       AND ABS(time_lost_vs_field_seconds - (in_lap_time_seconds + out_lap_time_seconds - field_in_lap_median_seconds - field_out_lap_median_seconds)) > 1e-6)
   OR (lap_number > 1 AND time_lost_vs_field_seconds IS NULL AND in_lap_time_seconds IS NOT NULL AND out_lap_time_seconds IS NOT NULL
       AND field_in_lap_median_seconds IS NOT NULL AND field_out_lap_median_seconds IS NOT NULL)
