{{ config(severity='warn') }}
-- Pit lane time outside 10-120 s that is NOT already explained: a red-flag stop (is_red_flag_stop) or a stop above var max_plausible_pit_lane_seconds
-- (is_implausible_pit_time) is kept in the table and left out of every median, so it no longer needs a review. What is left is a stop in the grey zone
-- (121 s up to the cap) or an implausibly SHORT stop: review, do not trust blindly.
SELECT session_key, driver_number, lap_number, pit_lane_time_seconds, is_red_flag_stop, is_implausible_pit_time
FROM {{ ref('fct_pit_stops') }}
WHERE (pit_lane_time_seconds < 10 OR pit_lane_time_seconds > 120)
  AND NOT is_red_flag_stop AND NOT is_implausible_pit_time
