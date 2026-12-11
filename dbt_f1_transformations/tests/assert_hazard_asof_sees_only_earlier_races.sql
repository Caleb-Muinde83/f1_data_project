-- The as-of hazard may only learn from Race sessions that started strictly before its target. Recount them independently of the model:
-- races_observed must equal the number of earlier races (with laps) at the target's circuit, for every target and status.
WITH races AS (
    SELECT s.session_key, s.circuit_key, s.session_start_time
    FROM {{ ref('dim_sessions') }} s
    WHERE s.session_type = 'Race' AND s.session_key IN (SELECT session_key FROM {{ ref('int_lap_context') }})
),
expected AS (
    SELECT t.session_key AS as_of_session_key, COUNT(r.session_key) AS expected_races
    FROM {{ ref('dim_sessions') }} t
    LEFT JOIN races r ON r.circuit_key = t.circuit_key AND r.session_start_time < t.session_start_time
    WHERE t.session_type IN ('Race', 'Sprint')
    GROUP BY t.session_key
)
SELECT h.as_of_session_key, h.track_status, h.races_observed, e.expected_races
FROM {{ ref('fct_safety_car_hazard_asof') }} h
JOIN expected e ON e.as_of_session_key = h.as_of_session_key
WHERE h.laps_remaining = 5 AND h.races_observed <> e.expected_races
