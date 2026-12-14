{{ config(enabled = (target.name == 'ci')) }}
-- CI only: fixture race 9002 has a VSC that starts and ends before any lap has a start time (laps begin 120 s after the session start). It must appear in fct_safety_car_events as a
-- lap-1 event (start_lap 1, end_lap 1, duration_laps 1) instead of disappearing in the join to the laps. Fails when it is missing.
SELECT 1 AS missing
WHERE NOT EXISTS (
    SELECT 1 FROM {{ ref('fct_safety_car_events') }}
    WHERE session_key = 9002 AND track_status = 'VSC' AND start_lap = 1 AND end_lap = 1 AND duration_laps = 1
)
