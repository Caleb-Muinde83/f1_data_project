{{ config(enabled = (target.name == 'ci')) }}
-- CI only: it relies on the synthetic race 9002, where driver 1 runs under the safety car on laps 7 and 8. With restart_laps_excluded = 2 (the default), laps 9 and
-- 10 are restart laps, and laps 6 and 11 are not. Fails when the flag lands on the wrong laps or the exclusion is switched off.
SELECT lap_number, is_restart_lap, is_representative_lap
FROM {{ ref('int_lap_context') }}
WHERE session_key = 9002 AND driver_number = 1
  AND (   (lap_number IN (9, 10) AND (NOT is_restart_lap OR is_representative_lap))
       OR (lap_number IN (6, 11) AND is_restart_lap))
  AND {{ var('restart_laps_excluded', 2) }} = 2
