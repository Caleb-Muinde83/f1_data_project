{# One row per pit stop. pit_lane_time_seconds is what OpenF1 reports as lane_duration (pit entry to exit), NOT stationary time.
   stationary_time_seconds is OpenF1's stop_duration: the time the car stood in the box. It exists from the 2024 US GP onwards and is NULL
   before that (and for the odd stop the source did not time), so it is context for slow stops, not a column to filter on.
   time_lost_seconds = (in-lap + out-lap) - 2 x the driver's median clean lap: it is only meaningful under green
   flags (and not on lap 1), and is_under_neutralisation flags stops whose in-lap or out-lap ran under SC/VSC/red,
   where the real cost is much lower.
   time_lost_vs_field_seconds is the cost of the stop measured against the cars that did NOT stop at the same time (their median lap time over the laps that STARTED within
   var field_reference_window_seconds of the stopper's in-lap start, and of its out-lap start; matching on lap NUMBER compared a lapped car's lap with a lap from another moment, e.g.
   a green lap against a VSC lap): (in-lap + out-lap) - field median(in-lap number) - field median(out-lap number). Under a safety car or VSC every car is slow on those laps, so time_lost_seconds
   (against the stopper's own clean pace) says 60-80 s where the stop really cost 5-15 s; the field-relative figure is the one that is comparable with a green-flag stop. It needs at
   least var min_field_cars_for_reference reference laps for each of the two, otherwise it is NULL.
   position change across the stop includes any on-track passes made on the out-lap.
   ONLY Race and Sprint sessions are kept: in practice and qualifying OpenF1 reports every garage visit as a pit stop
   (real data: median pit-lane time 340 s in practice vs 23.5 s in races), which would swamp circuit pit-loss medians. #}
WITH pits AS (
    SELECT p.*
    FROM {{ ref('stg_pit') }} p
    JOIN {{ ref('stg_sessions') }} s ON p.session_key = s.session_key
    WHERE p.lane_duration IS NOT NULL AND s.session_type IN ('Race', 'Sprint')
),
ctx AS (
    SELECT * FROM {{ ref('int_lap_context') }}
),
ref_laps AS (
    -- the laps of OTHER cars that were neither in-lap, out-lap nor lap 1, with the time they started
    SELECT session_key, driver_number, lap_start_ts, lap_time_seconds
    FROM ctx
    WHERE lap_time_seconds IS NOT NULL AND lap_start_ts IS NOT NULL AND NOT is_in_lap AND NOT is_out_lap AND NOT is_first_lap
),
ref_pairs AS (
    SELECT p.session_key, p.driver_number, p.pit_timestamp, 'in' AS kind, r.lap_time_seconds
    FROM pits p
    JOIN ctx i ON p.session_key = i.session_key AND p.driver_number = i.driver_number AND p.lap_number = i.lap_number
    JOIN ref_laps r ON r.session_key = p.session_key AND r.driver_number <> p.driver_number
     AND ABS({{ f1_epoch_ms('r.lap_start_ts') }} - {{ f1_epoch_ms('i.lap_start_ts') }}) <= 1000 * {{ var('field_reference_window_seconds', 45) }}
    UNION ALL
    SELECT p.session_key, p.driver_number, p.pit_timestamp, 'out' AS kind, r.lap_time_seconds
    FROM pits p
    JOIN ctx o ON p.session_key = o.session_key AND p.driver_number = o.driver_number AND p.lap_number + 1 = o.lap_number
    JOIN ref_laps r ON r.session_key = p.session_key AND r.driver_number <> p.driver_number
     AND ABS({{ f1_epoch_ms('r.lap_start_ts') }} - {{ f1_epoch_ms('o.lap_start_ts') }}) <= 1000 * {{ var('field_reference_window_seconds', 45) }}
),
field_refs AS (
    SELECT DISTINCT session_key, driver_number, pit_timestamp, kind,
        {{ f1_median_over('lap_time_seconds', 'session_key, driver_number, pit_timestamp, kind') }} AS field_median_lap_seconds,
        COUNT(*) OVER (PARTITION BY session_key, driver_number, pit_timestamp, kind) AS field_laps
    FROM ref_pairs
),
red_periods AS (
    SELECT session_key, period_start, period_end FROM {{ ref('int_track_status_periods') }} WHERE track_status = 'RED'
),
-- a stop whose pit entry falls inside a red-flag period (60 s of slack before it starts: cars come in as the flag is shown). Lap-level status cannot tag these on lap 1-2
-- (a lap 1 often has no start time, so it never overlaps a period): Monaco and Suzuka 2024 were red-flagged on lap 1-2.
red_stop_keys AS (
    SELECT DISTINCT p.session_key, p.driver_number, p.pit_timestamp
    FROM pits p
    JOIN red_periods r ON r.session_key = p.session_key
     AND {{ f1_epoch_ms('p.pit_timestamp') }} >= {{ f1_epoch_ms('r.period_start') }} - 60000
     AND {{ f1_epoch_ms('p.pit_timestamp') }} <= {{ f1_epoch_ms('r.period_end') }}
),
stops AS (
    SELECT
        p.session_key, p.meeting_key, p.driver_number, p.lap_number, p.pit_timestamp,
        p.lane_duration AS pit_lane_time_seconds,
        p.stop_duration AS stationary_time_seconds,
        ROW_NUMBER() OVER (PARTITION BY p.session_key, p.driver_number ORDER BY p.lap_number, p.pit_timestamp) AS stop_number,
        i.tyre_compound AS compound_before, i.tyre_age_this_lap AS tyre_age_before,
        o.tyre_compound AS compound_after,
        i.position_start AS position_before_stop,
        o.position_end AS position_after_stop,
        i.track_status AS in_lap_track_status,
        o.track_status AS out_lap_track_status,
        i.lap_time_seconds AS in_lap_time_seconds,
        o.lap_time_seconds AS out_lap_time_seconds,
        i.driver_median_clean_lap_seconds AS reference_lap_seconds,
        CASE WHEN fi.field_laps >= {{ var('min_field_cars_for_reference', 3) }} THEN fi.field_median_lap_seconds END AS field_in_lap_median_seconds,
        CASE WHEN fo.field_laps >= {{ var('min_field_cars_for_reference', 3) }} THEN fo.field_median_lap_seconds END AS field_out_lap_median_seconds,
        (k.pit_timestamp IS NOT NULL) AS entered_during_red_period
    FROM pits p
    LEFT JOIN field_refs fi ON p.session_key = fi.session_key AND p.driver_number = fi.driver_number AND p.pit_timestamp = fi.pit_timestamp AND fi.kind = 'in'
    LEFT JOIN field_refs fo ON p.session_key = fo.session_key AND p.driver_number = fo.driver_number AND p.pit_timestamp = fo.pit_timestamp AND fo.kind = 'out'
    LEFT JOIN red_stop_keys k ON p.session_key = k.session_key AND p.driver_number = k.driver_number AND p.pit_timestamp = k.pit_timestamp
    LEFT JOIN ctx i ON p.session_key = i.session_key AND p.driver_number = i.driver_number AND p.lap_number = i.lap_number
    LEFT JOIN ctx o ON p.session_key = o.session_key AND p.driver_number = o.driver_number AND p.lap_number + 1 = o.lap_number
)
SELECT
    *,
    -- lap 1 is not comparable with a clean median lap (standing start), so a lap-1 stop has no time lost
    CASE WHEN lap_number = 1 THEN NULL ELSE in_lap_time_seconds + out_lap_time_seconds - 2 * reference_lap_seconds END AS time_lost_seconds,
    -- the stop's cost against the cars that stayed out on the same laps (see the header); NULL on lap 1 and where fewer than var min_field_cars_for_reference cars did
    CASE WHEN lap_number = 1 THEN NULL
         ELSE in_lap_time_seconds + out_lap_time_seconds - field_in_lap_median_seconds - field_out_lap_median_seconds END AS time_lost_vs_field_seconds,
    position_before_stop - position_after_stop AS net_positions_gained,
    -- a stop is neutralised when its in-lap OR its out-lap runs under SC/VSC/red: a lap-9 stop whose out-lap is the first safety-car lap is not a green stop
    (COALESCE(in_lap_track_status IN ('SC', 'VSC', 'RED'), FALSE) OR COALESCE(out_lap_track_status IN ('SC', 'VSC', 'RED'), FALSE)) AS is_under_neutralisation,
    -- a red-flag stop: the car sat in the pit lane while the race was suspended (pit-lane times of 1,200-2,500 s), so neither time_lost nor the lane time is a cost of stopping
    (COALESCE(in_lap_track_status = 'RED', FALSE) OR COALESCE(out_lap_track_status = 'RED', FALSE) OR entered_during_red_period) AS is_red_flag_stop,
    -- longer than var max_plausible_pit_lane_seconds: a red flag (also one the race control messages did not announce in a form we recognise), a car parked or retired in the
    -- pit lane, or bad data. Such a stop is kept in the table but never enters a median (fct_pit_loss_by_circuit, fct_pit_loss_asof).
    pit_lane_time_seconds > {{ var('max_plausible_pit_lane_seconds', 180) }} AS is_implausible_pit_time,
    {{ f1_median_over('pit_lane_time_seconds', 'session_key') }} AS session_median_pit_lane_time_seconds,
    pit_lane_time_seconds > {{ f1_median_over('pit_lane_time_seconds', 'session_key') }} + {{ var('slow_stop_margin_seconds') }} AS is_slow_stop,
    RANK() OVER (PARTITION BY session_key ORDER BY pit_lane_time_seconds) AS pit_lane_rank
FROM stops
