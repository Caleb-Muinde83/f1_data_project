-- is_fresh_pace_extrapolated must be TRUE exactly when the first clean lap of the fit is older than the tolerance, and the unextrapolated pace must be
-- the line read at that first observed age (intercept + slope x min_tyre_age).
SELECT session_key, driver_number, tyre_compound, min_tyre_age, is_fresh_pace_extrapolated, pace_at_first_observed_age_seconds
FROM {{ ref('fct_compound_pace_model') }}
WHERE is_fresh_pace_extrapolated <> (min_tyre_age > {{ var('fresh_pace_extrapolation_tolerance_laps', 3) }})
   OR (degradation_seconds_per_lap IS NOT NULL
       AND ABS(pace_at_first_observed_age_seconds - (fresh_tyre_pace_seconds + degradation_seconds_per_lap * min_tyre_age)) > 1e-6)
