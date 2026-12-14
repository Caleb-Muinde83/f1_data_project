-- green_stops must be exactly the stops that are not under SC/VSC/red, not a red-flag stop and not implausibly long: a red-flag stop whose in/out laps were not labelled RED
-- (it was found by pit-entry time) must not leak into the green counts and medians.
WITH expected AS (
    SELECT s.circuit_key, COUNT(*) AS n
    FROM {{ ref('fct_pit_stops') }} p
    JOIN {{ ref('dim_sessions') }} s ON p.session_key = s.session_key
    WHERE NOT p.is_under_neutralisation AND NOT p.is_red_flag_stop AND NOT p.is_implausible_pit_time
    GROUP BY s.circuit_key
)
SELECT c.circuit_key, c.green_stops, COALESCE(e.n, 0) AS expected_green_stops
FROM {{ ref('fct_pit_loss_by_circuit') }} c
LEFT JOIN expected e ON c.circuit_key = e.circuit_key
WHERE c.green_stops <> COALESCE(e.n, 0)
