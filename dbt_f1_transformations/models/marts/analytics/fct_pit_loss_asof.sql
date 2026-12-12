{# LEAKAGE-SAFE twin of fct_pit_loss_by_circuit: one row per Race or Sprint session (as_of_session_key) with the typical cost of a stop at ITS circuit,
   from stops in sessions that started strictly BEFORE it. fct_pit_loss_by_circuit uses every stop at the circuit, including the race being
   analysed. Real data, Shanghai 2026: median green-flag time lost 24.741 s with all stops, 24.559 s as of the race (a small leak here; larger
   wherever a circuit has few stops). Same columns and rules as fct_pit_loss_by_circuit (green = neither the in-lap nor the out-lap under
   SC/VSC/red, not a red-flag stop, not an implausibly long stop). A session with no earlier stop at its circuit has no row: callers must fall back and say so. #}
WITH targets AS (
    SELECT session_key AS as_of_session_key, circuit_key, session_start_time AS as_of_time
    FROM {{ ref('dim_sessions') }}
    WHERE session_type IN ('Race', 'Sprint')
),
stops AS (
    SELECT p.is_under_neutralisation, p.is_red_flag_stop, p.is_implausible_pit_time, p.pit_lane_time_seconds, p.time_lost_seconds, p.time_lost_vs_field_seconds, s.circuit_key, s.session_start_time
    FROM {{ ref('fct_pit_stops') }} p
    JOIN {{ ref('dim_sessions') }} s ON p.session_key = s.session_key
),
visible AS (
    SELECT t.as_of_session_key, t.circuit_key, s.is_under_neutralisation, s.is_red_flag_stop, s.is_implausible_pit_time, s.pit_lane_time_seconds, s.time_lost_seconds, s.time_lost_vs_field_seconds
    FROM targets t
    JOIN stops s ON s.circuit_key = t.circuit_key AND s.session_start_time < t.as_of_time
),
medians AS (
    -- exact medians via window functions (BigQuery has no exact grouped median), exactly as in fct_pit_loss_by_circuit
    SELECT
        *,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN pit_lane_time_seconds END', 'as_of_session_key') }} AS med_green_lane,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_seconds END', 'as_of_session_key') }} AS med_green_lost,
        {{ f1_median_over('CASE WHEN NOT is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_vs_field_seconds END', 'as_of_session_key') }} AS med_green_lost_vs_field,
        {{ f1_median_over('CASE WHEN is_under_neutralisation AND NOT is_red_flag_stop AND NOT is_implausible_pit_time THEN time_lost_vs_field_seconds END', 'as_of_session_key') }} AS med_neutralised_lost
    FROM visible
)
SELECT
    as_of_session_key, circuit_key,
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
GROUP BY as_of_session_key, circuit_key
