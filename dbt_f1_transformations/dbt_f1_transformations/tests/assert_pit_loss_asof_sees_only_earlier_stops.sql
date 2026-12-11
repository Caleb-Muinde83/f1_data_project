-- The as-of pit loss may only use stops from sessions that started strictly before its target, at the target's circuit.
-- Recount them independently of the model.
WITH expected AS (
    SELECT t.session_key AS as_of_session_key, COUNT(p.session_key) AS expected_stops
    FROM {{ ref('dim_sessions') }} t
    JOIN {{ ref('dim_sessions') }} s ON s.circuit_key = t.circuit_key AND s.session_start_time < t.session_start_time
    JOIN {{ ref('fct_pit_stops') }} p ON p.session_key = s.session_key
    WHERE t.session_type IN ('Race', 'Sprint')
    GROUP BY t.session_key
)
SELECT a.as_of_session_key, a.stops_observed, e.expected_stops
FROM {{ ref('fct_pit_loss_asof') }} a
LEFT JOIN expected e ON e.as_of_session_key = a.as_of_session_key
WHERE a.stops_observed <> COALESCE(e.expected_stops, 0)
