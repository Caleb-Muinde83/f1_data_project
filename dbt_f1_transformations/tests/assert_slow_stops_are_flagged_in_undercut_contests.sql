-- A contest in which either car made a slow stop (fct_pit_stops.is_slow_stop) must carry any_slow_stop = TRUE, so the dashboard can hide it.
SELECT u.session_key, u.attacker_driver_number, u.attacker_stop_number, u.defender_driver_number, u.defender_stop_number, u.any_slow_stop
FROM {{ ref('fct_undercut_overcut') }} u
JOIN {{ ref('fct_pit_stops') }} a
  ON a.session_key = u.session_key AND a.driver_number = u.attacker_driver_number AND a.stop_number = u.attacker_stop_number
JOIN {{ ref('fct_pit_stops') }} d
  ON d.session_key = u.session_key AND d.driver_number = u.defender_driver_number AND d.stop_number = u.defender_stop_number
WHERE (COALESCE(a.is_slow_stop, FALSE) OR COALESCE(d.is_slow_stop, FALSE)) AND NOT u.any_slow_stop
