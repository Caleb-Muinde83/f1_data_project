-- Probabilities must be in [0, 1] and non-decreasing with the number of laps remaining. A NULL is allowed only for the first race in the warehouse
-- (nothing before it to learn from).
SELECT as_of_session_key, track_status, laps_remaining, p_at_least_one_start
FROM {{ ref('fct_safety_car_hazard_asof') }}
WHERE p_at_least_one_start < 0 OR p_at_least_one_start > 1
UNION ALL
SELECT a.as_of_session_key, a.track_status, a.laps_remaining, a.p_at_least_one_start
FROM {{ ref('fct_safety_car_hazard_asof') }} a
JOIN {{ ref('fct_safety_car_hazard_asof') }} b
  ON a.as_of_session_key = b.as_of_session_key AND a.track_status = b.track_status AND b.laps_remaining > a.laps_remaining
WHERE b.p_at_least_one_start < a.p_at_least_one_start
