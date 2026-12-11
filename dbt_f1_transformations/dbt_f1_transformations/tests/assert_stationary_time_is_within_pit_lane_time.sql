{{ config(severity='warn') }}
-- A car cannot stand in the box for longer than it is in the pit lane. Stationary time is optional (NULL before the 2024 US GP), so only
-- rows that have it are checked. A hit means one of the two OpenF1 fields is wrong for that stop: look at it, do not trust either blindly.
SELECT session_key, driver_number, lap_number, pit_lane_time_seconds, stationary_time_seconds
FROM {{ ref('fct_pit_stops') }}
WHERE stationary_time_seconds IS NOT NULL
  AND (stationary_time_seconds <= 0 OR stationary_time_seconds > pit_lane_time_seconds)
