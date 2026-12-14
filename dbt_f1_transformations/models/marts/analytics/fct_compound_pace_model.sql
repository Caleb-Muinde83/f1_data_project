{# Per driver per compound: fuel-corrected lap time as a straight line in tyre age
   (intercept = pace at tyre age 0, slope = degradation s/lap, r2 = how well a line explains it).
   Feeds the race strategy simulator. Needs var min_stint_laps_for_degradation clean laps per compound.
   fresh_tyre_pace_seconds is the line's value at tyre age 0, which is an EXTRAPOLATION whenever the clean laps start later than that (a run on used
   tyres, or a stint whose first laps were under SC): is_fresh_pace_extrapolated says so (first observed age above var
   fresh_pace_extrapolation_tolerance_laps), and pace_at_first_observed_age_seconds is the same line read at the first lap that was actually seen.
   Compounds OpenF1 does not name (UNKNOWN, TEST_UNKNOWN) are left out: one fit over several different, unnamed tyres has no meaning. #}
WITH laps AS (
    SELECT
        session_key, meeting_key, driver_number, tyre_compound,
        CASE WHEN is_representative_lap AND tyre_age_this_lap IS NOT NULL AND COALESCE(fuel_corrected_lap_time_seconds, lap_time_seconds) IS NOT NULL
             THEN COALESCE(fuel_corrected_lap_time_seconds, lap_time_seconds) END AS y,
        CASE WHEN is_representative_lap AND tyre_age_this_lap IS NOT NULL AND COALESCE(fuel_corrected_lap_time_seconds, lap_time_seconds) IS NOT NULL
             THEN {{ f1_cast('tyre_age_this_lap', 'double') }} END AS x
    FROM {{ ref('int_lap_context') }}
    WHERE tyre_compound IS NOT NULL AND tyre_compound NOT IN ('UNKNOWN', 'TEST_UNKNOWN')
)
SELECT
    session_key, meeting_key, driver_number, tyre_compound,
    COUNT(y) AS clean_laps,
    {{ f1_regr_intercept('y', 'x') }} AS fresh_tyre_pace_seconds,
    {{ f1_regr_slope('y', 'x') }} AS degradation_seconds_per_lap,
    {{ f1_r2('y', 'x') }} AS r_squared,
    MIN(x) AS min_tyre_age,
    MAX(x) AS max_tyre_age,
    MIN(x) > {{ var('fresh_pace_extrapolation_tolerance_laps', 3) }} AS is_fresh_pace_extrapolated,
    {{ f1_regr_intercept('y', 'x') }} + {{ f1_regr_slope('y', 'x') }} * MIN(x) AS pace_at_first_observed_age_seconds
FROM laps
GROUP BY session_key, meeting_key, driver_number, tyre_compound
HAVING COUNT(y) >= {{ var('min_stint_laps_for_degradation') }}
