-- A restart lap is a lap that is not neutralised itself, is never representative, and comes within var restart_laps_excluded laps after one of the
-- same driver's neutralised laps. Fails for a restart lap with no neutralised lap before it, for one that is itself neutralised, and for one that
-- still counts as a representative (clean) lap.
WITH laps AS (
    SELECT
        session_key, driver_number, lap_number, is_restart_lap, is_representative_lap, neutralisation_status,
        MAX(CASE WHEN neutralisation_status IS NOT NULL THEN 1 ELSE 0 END) OVER (
            PARTITION BY session_key, driver_number ORDER BY lap_number
            ROWS BETWEEN {{ [var('restart_laps_excluded', 2) | int, 1] | max }} PRECEDING AND 1 PRECEDING) AS neutralised_just_before
    FROM {{ ref('int_lap_context') }}
)
SELECT session_key, driver_number, lap_number, is_representative_lap, neutralisation_status, neutralised_just_before
FROM laps
WHERE is_restart_lap
  AND (is_representative_lap OR neutralisation_status IS NOT NULL OR COALESCE(neutralised_just_before, 0) = 0)
