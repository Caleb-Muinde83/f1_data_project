{# LEAKAGE-SAFE twin of fct_safety_car_hazard: one set of rows per Race or Sprint session (as_of_session_key), built ONLY from Race sessions that
   started strictly BEFORE that session. fct_safety_car_hazard uses every race in the warehouse, so a March race was calibrated on its own safety car
   AND on every later round (the all-circuit prior pools them all). Real data, Shanghai 2026 (prior 300 laps): SC in the next 30 laps 33.8% with all
   races against 31.8% as of the race; VSC 15.9% against 20.7%.
   Same model and formula as fct_safety_car_hazard (constant per-lap hazard, shrunk toward the all-circuit rate with var sc_prior_laps), only the
   set of races differs. Circuits with no earlier race still get rows (races_observed = 0): the estimate then IS the all-circuit rate. The very
   first race in the warehouse has nothing before it, so its hazard is NULL. #}
WITH targets AS (
    SELECT session_key AS as_of_session_key, circuit_key, session_start_time AS as_of_time
    FROM {{ ref('dim_sessions') }}
    WHERE session_type IN ('Race', 'Sprint')
),
races AS (
    SELECT s.circuit_key, s.session_key, s.session_start_time, MAX(l.lap_number) AS race_laps
    FROM {{ ref('int_lap_context') }} l
    JOIN {{ ref('dim_sessions') }} s ON l.session_key = s.session_key
    WHERE s.session_type = 'Race'
    GROUP BY s.circuit_key, s.session_key, s.session_start_time
),
statuses AS (
    SELECT 'SC' AS track_status UNION ALL SELECT 'VSC'
),
events AS (
    SELECT session_key, track_status, COUNT(*) AS starts, SUM(duration_laps) AS total_duration_laps
    FROM {{ ref('fct_safety_car_events') }}
    WHERE track_status IN ('SC', 'VSC')
    GROUP BY session_key, track_status
),
race_status AS (
    SELECT r.circuit_key, r.session_key, r.session_start_time, r.race_laps, st.track_status,
           COALESCE(e.starts, 0) AS starts, COALESCE(e.total_duration_laps, 0) AS total_duration_laps
    FROM races r
    CROSS JOIN statuses st
    LEFT JOIN events e ON e.session_key = r.session_key AND e.track_status = st.track_status
),
visible AS (
    -- what each target is allowed to see: races that started strictly before it
    SELECT t.as_of_session_key, t.circuit_key AS target_circuit_key, rs.circuit_key, rs.session_key, rs.race_laps, rs.track_status,
           rs.starts, rs.total_duration_laps
    FROM targets t
    JOIN race_status rs ON rs.session_start_time < t.as_of_time
),
global_rate AS (
    SELECT as_of_session_key, track_status, SUM(starts) * 1.0 / NULLIF(SUM(race_laps), 0) AS global_hazard_per_lap
    FROM visible
    GROUP BY as_of_session_key, track_status
),
circuit_status AS (
    SELECT as_of_session_key, track_status,
           COUNT(*) AS races, SUM(race_laps) AS laps, SUM(starts) AS starts, SUM(total_duration_laps) AS total_duration_laps,
           COUNT(CASE WHEN starts > 0 THEN 1 END) AS races_affected
    FROM visible
    WHERE circuit_key = target_circuit_key
    GROUP BY as_of_session_key, track_status
),
horizons AS (
    SELECT 5 AS laps_remaining UNION ALL SELECT 10 UNION ALL SELECT 20 UNION ALL SELECT 30
    UNION ALL SELECT 40 UNION ALL SELECT 50 UNION ALL SELECT 60
),
rates AS (
    SELECT
        t.as_of_session_key, t.circuit_key, st.track_status,
        COALESCE(c.races, 0) AS races, COALESCE(c.laps, 0) AS laps, COALESCE(c.starts, 0) AS starts,
        COALESCE(c.races_affected, 0) AS races_affected,
        c.total_duration_laps * 1.0 / NULLIF(c.starts, 0) AS avg_duration_laps,
        g.global_hazard_per_lap,
        COALESCE(c.starts, 0) * 1.0 / NULLIF(c.laps, 0) AS raw_hazard_per_lap,
        (COALESCE(c.starts, 0) + {{ var('sc_prior_laps') }} * g.global_hazard_per_lap) / (COALESCE(c.laps, 0) + {{ var('sc_prior_laps') }}) AS shrunk_hazard_per_lap
    FROM targets t
    CROSS JOIN statuses st
    LEFT JOIN circuit_status c ON c.as_of_session_key = t.as_of_session_key AND c.track_status = st.track_status
    LEFT JOIN global_rate g ON g.as_of_session_key = t.as_of_session_key AND g.track_status = st.track_status
)
SELECT
    r.as_of_session_key, r.circuit_key, r.track_status, h.laps_remaining,
    r.races AS races_observed, r.laps AS race_laps_observed, r.starts AS starts_observed,
    r.races_affected, r.avg_duration_laps,
    r.raw_hazard_per_lap, r.global_hazard_per_lap, r.shrunk_hazard_per_lap,
    1 - POWER(1 - r.shrunk_hazard_per_lap, h.laps_remaining) AS p_at_least_one_start,
    (r.races < 3) AS low_sample
FROM rates r
CROSS JOIN horizons h
