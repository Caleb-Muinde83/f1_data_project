{# median_neutralised_time_lost_seconds is measured against the cars that stayed out on the same laps (fct_pit_stops.time_lost_vs_field_seconds), NOT against the stopper's own clean
   pace: under an SC or VSC every car is 25-30 s slower on those laps, which made a stop look 3x more expensive than a green one (a negative discount ratio).
   Typical cost of a stop at each circuit, split into green-flag and neutralised (SC/VSC) stops. Red-flag stops (the car waits in the pit lane for up to 40 minutes) and
   any stop longer than var max_plausible_pit_lane_seconds are counted (red_flag_stops, excluded_long_stops) but never enter a median: they made a 'neutralised' median of 1,900 s.
   neutralisation_discount_ratio = how much cheaper a stop is under SC/VSC (NULL until both kinds are observed), with BOTH medians measured against the cars running at the same time
   (median_green_time_lost_vs_field_seconds and median_neutralised_time_lost_seconds). A green stop is one whose laps were not under SC/VSC/red, that was not entered during a red-flag
   period and that is not implausibly long; is_implausible_pit_time and is_red_flag_stop are never NULL (fct_pit_stops filters lane_duration IS NOT NULL and tests both not_null). #}
WITH stops AS (
    SELECT p.*, s.circuit_key, s.year
    FROM {{ ref('fct_pit_stops') }} p
    JOIN {{ ref('dim_sessions') }} s ON p.session_key = s.session_key
),
medians AS (
    -- exact medians via window functions (BigQuery has no exact grouped median; APPROX_QUANTILES would only be approximate)
    SELECT
        *,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN pit_lane_time_seconds END', 'circuit_key') }} AS med_green_lane,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_seconds END', 'circuit_key') }} AS med_green_lost,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_vs_field_seconds END', 'circuit_key') }} AS med_green_lost_vs_field,
        {{ f1_median_over('CASE WHEN is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_vs_field_seconds END', 'circuit_key') }} AS med_neutralised_lost
    FROM stops
)
SELECT
    circuit_key,
    COUNT(*) AS stops_observed,
    COUNT(CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN 1 END) AS green_stops,
    COUNT(CASE WHEN is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN 1 END) AS neutralised_stops,
    COUNT(CASE WHEN is_red_flag_stop THEN 1 END) AS red_flag_stops,
    COUNT(CASE WHEN is_implausible_pit_time THEN 1 END) AS excluded_long_stops,
    MAX(med_green_lane) AS median_green_pit_lane_time_seconds,
    MAX(med_green_lost) AS median_green_time_lost_seconds,
    MAX(med_green_lost_vs_field) AS median_green_time_lost_vs_field_seconds,
    MAX(med_neutralised_lost) AS median_neutralised_time_lost_seconds,
    -- like for like: BOTH medians are measured against the cars running at the same time (time_lost_vs_field_seconds). median_green_time_lost_seconds stays on the stopper's own
    -- clean pace for its existing consumers; dividing a field-relative neutralised median by it mixed two baselines.
    1 - MAX(med_neutralised_lost) / NULLIF(MAX(med_green_lost_vs_field), 0) AS neutralisation_discount_ratio
FROM medians
GROUP BY circuit_key
